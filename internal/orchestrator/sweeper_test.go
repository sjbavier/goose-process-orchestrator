//go:build linux

package orchestrator

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/local/goose-process-orchestrator/internal/tasks"
)

const completeLine = `{"type":"complete","total_tokens":7,"input_tokens":3,"output_tokens":4,"cost_usd":0.001}` + "\n"

// orphanFixture creates a Starting task (as left by a lost Running write)
// with a run dir under root whose stdout holds the given content.
func orphanFixture(t *testing.T, store *tasks.Store, root, id, stdout string) {
	t.Helper()
	ctx := context.Background()
	if _, _, err := store.Create(ctx, tasks.Task{ID: id, Recipe: "r.yaml", IdempotencyKey: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Transition(ctx, id, tasks.Starting, "", nil); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, id+"-run")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "stdout.raw"), []byte(stdout), 0o600); err != nil {
		t.Fatal(err)
	}
}

func sweepLater(store *tasks.Store, runner *Runner, root string) {
	SweepOrphans(context.Background(), store, runner, root, 30*time.Second, 2*time.Second, time.Now().Add(time.Minute))
}

func TestSweepOrphansDerivesOutcomeFromCompleteEvent(t *testing.T) {
	store, root, runner := openReconcileStore(t), t.TempDir(), New(shLauncher{}, nil)
	orphanFixture(t, store, root, "t-done", `{"type":"message","message":{"id":"m","role":"assistant","content":[{"type":"text","text":"hi"}]}}`+"\n"+completeLine)
	sweepLater(store, runner, root)
	got, _ := store.Get(context.Background(), "t-done")
	if got.Status != tasks.Succeeded || got.CompleteSeen == nil || !*got.CompleteSeen || got.FinalText != "hi" || got.EndedAt == nil {
		t.Fatalf("got status=%s complete=%v text=%q ended=%v", got.Status, got.CompleteSeen, got.FinalText, got.EndedAt)
	}
}

func TestSweepOrphansWithoutCompleteEventFails(t *testing.T) {
	store, root, runner := openReconcileStore(t), t.TempDir(), New(shLauncher{}, nil)
	orphanFixture(t, store, root, "t-gone", "garbage\n")
	sweepLater(store, runner, root)
	got, _ := store.Get(context.Background(), "t-gone")
	if got.Status != tasks.Failed || got.Failure == "" {
		t.Fatalf("status=%s failure=%q, want failed with a reason", got.Status, got.Failure)
	}
}

func TestSweepOrphansRespectsGraceAndActiveTasks(t *testing.T) {
	store, root, runner := openReconcileStore(t), t.TempDir(), New(shLauncher{}, nil)
	orphanFixture(t, store, root, "t-young", completeLine)
	orphanFixture(t, store, root, "t-owned", completeLine)
	runner.setDriving("t-owned", true)
	SweepOrphans(context.Background(), store, runner, root, 30*time.Second, 2*time.Second, time.Now()) // too young
	sweepLater(store, runner, root)                                                                    // owned one must survive
	young, _ := store.Get(context.Background(), "t-young")
	owned, _ := store.Get(context.Background(), "t-owned")
	if young.Status != tasks.Succeeded {
		t.Fatalf("young orphan = %s after grace, want succeeded", young.Status)
	}
	if owned.Status != tasks.Starting {
		t.Fatalf("task owned by a live Run = %s, want untouched starting", owned.Status)
	}
}

func TestCancelOnTaskWithNoLiveProcessEndsCancelled(t *testing.T) {
	store, root, runner := openReconcileStore(t), t.TempDir(), New(shLauncher{}, nil)
	orphanFixture(t, store, root, "t-cancel", completeLine) // even with a complete event, cancel wins
	if _, err := store.RequestCancel(context.Background(), "t-cancel"); err != nil {
		t.Fatal(err)
	}
	// Younger than the general grace but past the cancel grace.
	SweepOrphans(context.Background(), store, runner, root, time.Hour, 2*time.Second, time.Now().Add(5*time.Second))
	got, _ := store.Get(context.Background(), "t-cancel")
	if got.Status != tasks.Cancelled || got.EndedAt == nil {
		t.Fatalf("status = %s, want cancelled", got.Status)
	}
}

func TestRunHonorsCancelRequestedBeforeStart(t *testing.T) {
	store := newMemStore(startingTask("sleep 30"))
	store.requestCancel()
	New(shLauncher{}, store).Run(context.Background(), store.task)
	if got := store.status(); got != tasks.Cancelled {
		t.Fatalf("status = %s, want cancelled without starting a process", got)
	}
}

// flakyRunningStore loses the first three Running writes (Run's whole retry
// budget), as SQLITE_BUSY exhaustion did; report()'s bridge then succeeds.
type flakyRunningStore struct {
	*memStore
	failed *int
}

func (s flakyRunningStore) Transition(ctx context.Context, id string, next tasks.Status, text string, exit *int) (tasks.Task, error) {
	if next == tasks.Running && *s.failed < 3 {
		*s.failed++
		return tasks.Task{}, os.ErrDeadlineExceeded
	}
	return s.memStore.Transition(ctx, id, next, text, exit)
}

func TestReportBridgesStartingToTerminalWhenRunningWriteWasLost(t *testing.T) {
	mem := newMemStore(startingTask("exit 0"))
	failed := 0
	New(shLauncher{}, flakyRunningStore{mem, &failed}).Run(context.Background(), mem.task)
	if got := mem.status(); got != tasks.Succeeded {
		t.Fatalf("status = %s, want succeeded (stuck in starting is the defect)", got)
	}
}
