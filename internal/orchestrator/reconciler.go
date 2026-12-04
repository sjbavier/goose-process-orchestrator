package orchestrator

import (
	"context"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/local/goose-process-orchestrator/internal/artifacts"
	"github.com/local/goose-process-orchestrator/internal/logs"
	"github.com/local/goose-process-orchestrator/internal/supervisor"
	"github.com/local/goose-process-orchestrator/internal/tasks"
)

// reconcileCancelGrace bounds the TERM-then-KILL grace period Cancel uses for
// a re-adopted process, matching the default internal/goose.Runner.Cancel
// already uses for a freshly started one (there is no per-task Launcher
// configuration available for a process this orchestrator instance did not
// start itself).
const reconcileCancelGrace = 5 * time.Second

// Reconcile revisits every non-terminal task row against real OS process
// state — intended to run once at startup, before the scheduler begins
// claiming new work — so that a child process that survived an orchestrator
// crash/restart is re-adopted and remains cancellable/observable, a child
// that is verifiably gone is moved to a terminal state with an explicit
// reason, and a row whose process identity cannot be positively verified is
// never signaled and is marked Unknown with a reason instead. It never
// signals a pid supervisor.VerifiedIdentity has not confirmed.
//
// Reconcile returns once every row has been classified and, for a re-adopted
// row, registered into runner's processes map; a reconciled process's
// eventual exit/cancellation is awaited and reported in its own goroutine
// (mirroring how scheduler.worker already runs Runner.Run), so Reconcile
// itself does not block on any reconciled task's eventual outcome.
func Reconcile(ctx context.Context, store *tasks.Store, runner *Runner) error {
	rows, err := store.ListNonTerminal(ctx)
	if err != nil {
		return fmt.Errorf("reconcile: list non-terminal tasks: %w", err)
	}
	for _, row := range rows {
		reconcileOne(ctx, store, runner, row)
	}
	return nil
}

func reconcileOne(ctx context.Context, store *tasks.Store, runner *Runner, row tasks.Task) {
	if row.PID == nil || row.PGID == nil || row.ProcessStartTicks == nil {
		transitionReconciled(ctx, store, row.ID, tasks.Unknown,
			fmt.Sprintf("task %s: no persisted process identity recorded", row.ID))
		return
	}
	pid, pgid, startTicks := *row.PID, *row.PGID, *row.ProcessStartTicks

	if supervisor.VerifiedIdentity(pid, pgid, startTicks) {
		adopted, err := supervisor.Adopt(pid, pgid, startTicks)
		if err != nil {
			// Identity could have stopped verifying in the instant between the
			// check above and Adopt's own re-check; fail closed to Unknown
			// rather than guess, exactly as an ambiguous identity would.
			transitionReconciled(ctx, store, row.ID, tasks.Unknown,
				fmt.Sprintf("task %s: pid %d: adopt failed after verification: %v", row.ID, pid, err))
			return
		}
		cancel := func(cancelCtx context.Context) supervisor.Result {
			return adopted.Cancel(cancelCtx, reconcileCancelGrace)
		}
		runner.register(row.ID, adopted)
		var readopted expectation
		if row.StartedAt != nil {
			readopted.deadline = deadlineFor(*row.StartedAt, row.TimeoutSeconds)
		}
		go func() {
			defer runner.unregister(row.ID)
			// live is nil: a re-adopted process never had Start called again
			// in this process's lifetime, so it structurally has no live
			// parser attached — the new outcome-summary columns stay NULL
			// for it, per decision D.
			runner.awaitAndReport(ctx, row.ID, adopted, row.Result, nil, readopted, cancel)
		}()
		return
	}

	if !processExists(pid) {
		transitionReconciled(ctx, store, row.ID, tasks.Interrupted,
			fmt.Sprintf("task %s: process %d no longer exists after orchestrator restart", row.ID, pid))
		return
	}

	transitionReconciled(ctx, store, row.ID, tasks.Unknown,
		fmt.Sprintf("task %s: pid %d exists but its process identity does not match the persisted record", row.ID, pid))
}

// transitionReconciled records a reconciliation classification's outcome,
// logging rather than failing the whole pass if one row's transition is
// rejected (e.g. an already-visited Interrupted/Unknown row whose state
// machine does not permit a further transition) — one row's audit-trail
// oddity must not abandon reconciling every other row.
func transitionReconciled(ctx context.Context, store *tasks.Store, id string, status tasks.Status, reason string) {
	if _, err := store.Transition(ctx, id, status, reason, nil); err != nil {
		fmt.Fprintf(os.Stderr, "orchestrator: reconcile task %s: record %s status: %v\n", id, status, err)
	}
}

// processExists reports whether pid still refers to a live process, using
// the standard Unix convention of sending signal 0: this delivers no actual
// signal and changes nothing about the target process, only checking
// existence (and permission), so it does not violate "never signal an
// unverified pid." It is used only to choose between Interrupted
// ("verifiably gone") and Unknown ("ambiguous": pid exists but identity
// doesn't match) once VerifiedIdentity has already failed.
func processExists(pid int) bool {
	if pid <= 0 {
		return false
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return proc.Signal(syscall.Signal(0)) == nil
}

// Defaults for the orphan sweeper. orphanGrace is how long a Starting/Running
// row may have no live process before it is force-ended; cancelGrace is the
// shorter wait once cancellation was explicitly requested.
const (
	orphanGrace   = 30 * time.Second
	cancelGrace   = 2 * time.Second
	sweepInterval = 2 * time.Second
)

// StartSweeper runs SweepOrphans every sweepInterval until ctx ends.
func StartSweeper(ctx context.Context, store *tasks.Store, runner *Runner, runsRoot string) {
	go func() {
		t := time.NewTicker(sweepInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				SweepOrphans(ctx, store, runner, runsRoot, orphanGrace, cancelGrace, time.Now())
			}
		}
	}()
}

// SweepOrphans ends every Starting/Running task that no Run call or adopted
// process owns and whose recorded process (if any) is gone, once it has been
// quiet for grace (cancelGrace when cancellation was requested). Outcome:
// cancel requested -> cancelled; a stdout "complete" event -> succeeded with
// the summary recorded; otherwise failed with outcome process_failed. It
// never signals anything. Reconcile covers restarts; this covers a live
// daemon whose worker finished but whose terminal write was lost.
func SweepOrphans(ctx context.Context, store *tasks.Store, runner *Runner, runsRoot string, grace, cancelWait time.Duration, now time.Time) {
	rows, err := store.ListNonTerminal(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "orchestrator: sweep: list non-terminal tasks: %v\n", err)
		return
	}
	for _, row := range rows {
		if row.Status != tasks.Starting && row.Status != tasks.Running {
			continue
		}
		if runner.active(row.ID) {
			continue
		}
		if row.PID != nil && row.PGID != nil && row.ProcessStartTicks != nil &&
			supervisor.VerifiedIdentity(*row.PID, *row.PGID, *row.ProcessStartTicks) {
			continue // still alive; Reconcile/Run own it
		}
		quiet := row.UpdatedAt
		if row.StartedAt != nil && row.StartedAt.After(quiet) {
			quiet = *row.StartedAt
		}
		wait := grace
		if row.CancelRequestedAt != nil {
			wait = cancelWait
			if row.CancelRequestedAt.After(quiet) {
				quiet = *row.CancelRequestedAt
			}
		}
		if now.Sub(quiet) < wait {
			continue
		}
		endOrphan(ctx, store, runsRoot, row)
	}
}

func endOrphan(ctx context.Context, store *tasks.Store, runsRoot string, row tasks.Task) {
	id := row.ID
	// Starting cannot reach Succeeded; every end below goes through Running
	// except cancel/fail, which Starting allows directly.
	toRunning := func() bool {
		if row.Status != tasks.Starting {
			return true
		}
		_, err := store.Transition(ctx, id, tasks.Running, "", nil)
		return err == nil
	}
	if row.CancelRequestedAt != nil {
		transitionReconciled(ctx, store, id, tasks.Cancelled, row.Result)
		return
	}
	resultText, complete := row.Result, row.CompleteSeen != nil && *row.CompleteSeen
	if run, ferr := (artifacts.Manager{Root: runsRoot}).FindRun(id); ferr == nil {
		resultText = run.Dir
		if data, _, terr := logs.Tail(run.StdoutPath, logs.MaxProgressReadBytes); terr == nil {
			if p := logs.ParseProgress(data); p.Complete {
				complete = true
				summary := tasks.OutcomeSummary{
					FinalText: p.LastAssistantText, CompleteSeen: true,
					TotalTokens: p.TotalTokens, InputTokens: p.InputTokens, OutputTokens: p.OutputTokens,
					CacheReadTokens: p.CacheReadTokens, CacheWriteTokens: p.CacheWriteTokens, CostUSD: p.CostUSD,
					LastEventAt: time.Now().UTC(),
				}
				if row.FinalText != "" {
					summary.FinalText = row.FinalText
				}
				if _, rerr := store.RecordOutcomeSummary(ctx, id, summary); rerr != nil {
					fmt.Fprintf(os.Stderr, "orchestrator: sweep: task %s: record outcome summary: %v\n", id, rerr)
				}
			}
		}
	}
	if complete {
		if toRunning() {
			transitionReconciled(ctx, store, id, tasks.Succeeded, resultText)
		}
		return
	}
	if _, ferr := store.RecordFailure(ctx, id, "process_failed: worker process is gone and no complete event was recorded"); ferr != nil {
		fmt.Fprintf(os.Stderr, "orchestrator: sweep: task %s: record failure: %v\n", id, ferr)
	}
	transitionReconciled(ctx, store, id, tasks.Failed, resultText)
}
