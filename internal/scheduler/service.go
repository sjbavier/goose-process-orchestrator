package scheduler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/local/goose-process-orchestrator/internal/artifacts"
	"github.com/local/goose-process-orchestrator/internal/logs"
	"github.com/local/goose-process-orchestrator/internal/tasks"
)

var ErrInvalidRequest = errors.New("recipe and idempotency key are required")

// ErrInvalidStatus means a caller-supplied status filter does not match any
// known task status.
var ErrInvalidStatus = errors.New("unknown task status")

// ErrInvalidStream means a caller-supplied Logs stream selector is not one
// of the recognized values.
var ErrInvalidStream = errors.New("stream must be \"stdout\", \"stderr\", or \"both\"")

// maxListLimit is the server-side maximum number of rows List ever
// returns, regardless of what a caller requests, to bound the cost of a
// single read-only call.
const maxListLimit = 500

type Store interface {
	Create(context.Context, tasks.Task) (tasks.Task, bool, error)
	Get(context.Context, string) (tasks.Task, error)
	RequestCancel(context.Context, string) (tasks.Task, error)
	List(context.Context, tasks.ListFilter) ([]tasks.Task, error)
	CountStatuses(context.Context, ...tasks.Status) (map[tasks.Status]int, error)
	Enqueue(ctx context.Context, taskID, sender, kind, body string) (tasks.Message, error)
}

type Service struct {
	store     Store
	scheduler *Scheduler
	newID     func() string
	// runsRoot is the same directory artifacts.Manager{Root: runsRoot} used
	// to create every task's run directory. Logs/Progress derive the run
	// directory from it on demand (internal/artifacts.Manager.FindRun);
	// nothing is stored in the tasks table for this.
	runsRoot string
	// validator is nil unless WithParameterValidator enabled recipe
	// parameters; a nil validator makes any parameterized request fail closed.
	validator  ParameterValidator
	serverInfo ServerInfo
}

// ParameterValidator rejects a request's recipe parameters at admission time,
// before any capacity reservation or task row exists. The launcher implements
// it, so the same contract governs admission and the eventual argv.
type ParameterValidator interface {
	ValidateRequestWithFiles(recipe string, params, fileParams map[string]string) error
}

// RecipeHasher is optionally implemented by the validator (the launcher
// config does). It resolves a recipe through the same allowlist as launch and
// returns the hex SHA-256 of its bytes; NormalizeSHA256 validates expectations.
type RecipeHasher interface {
	RecipeSHA256(recipe string) (string, error)
	NormalizeSHA256(s string) (string, error)
}

// ErrRecipeHashMismatch is returned at admission when expect_recipe_sha256
// does not match the resolved recipe; no capacity is reserved and no row exists.
var ErrRecipeHashMismatch = errors.New("recipe_sha256_mismatch")

// Option configures a Service at construction.
type Option func(*Service)

// WithParameterValidator enables recipe parameters on this service. Without
// it, a Service rejects any request carrying parameters rather than admitting
// one it cannot validate.
func WithParameterValidator(validator ParameterValidator) Option {
	return func(s *Service) { s.validator = validator }
}

// ServerInfo is immutable startup configuration plus dynamic queue counts.
type ServerInfo struct {
	RecipeRoot, Workdir, RunsDir, GooseBinary, GooseVersion string
	MaxTurns, MaxTurnsCeiling, MaxConcurrent                int
	// TimeoutCeilingSeconds caps a spawn's timeout_seconds; zero means no ceiling.
	TimeoutCeilingSeconds int
	MailboxEnabled        bool
	OutputLimit           int64
	RunsMaxAge            time.Duration
	RunsMaxCount          int
	GPOVersion, GPOCommit string
	DaemonStartedAt       time.Time
	Pid                   int
	// Remaining effective start-up flags, reported so a client can detect
	// that a daemon it did not start runs with different settings.
	DBPath, MailboxExtensionBinary, MailboxSocket string
	RunsSweepInterval                             time.Duration
	InstructionsProviders                         []string
	InstructionsFoldUnpinned                      bool
	Queued, Running                               int
}

func WithServerInfo(info ServerInfo) Option {
	return func(s *Service) { s.serverInfo = info }
}

func NewService(store Store, scheduler *Scheduler, newID func() string, runsRoot string, opts ...Option) (*Service, error) {
	if store == nil || scheduler == nil || newID == nil {
		return nil, errors.New("store, scheduler, and id generator are required")
	}
	service := &Service{store: store, scheduler: scheduler, newID: newID, runsRoot: runsRoot}
	for _, opt := range opts {
		opt(service)
	}
	return service, nil
}

type SpawnRequest struct {
	Recipe         string
	IdempotencyKey string
	// MaxTurns overrides the server-wide --max-turns default for this one
	// task when positive; zero means "use the server default."
	MaxTurns int
	// Parameters holds the declared recipe parameters for this request. It is
	// validated against the recipe's own declarations before admission, is
	// part of the task's durable identity, and must never carry secrets.
	Parameters map[string]string
	// FileParameters holds bounded UTF-8 content for declared string parameters.
	// It is durable unencrypted audit data and must never carry secrets.
	FileParameters map[string]string
	// InboxPolicy selects the spawned task's mailbox policy. Empty means
	// unchanged (the store's own ControllerOnly default); a non-empty value
	// must be one of tasks.KnownInboxPolicy's recognized strings, checked
	// before Reserve so an invalid value consumes no capacity and creates no
	// task row.
	InboxPolicy string
	// ExpectRecipeSHA256, ExpectProvider and ExpectModel are optional
	// expectations. The hash is checked at admission and again at launch;
	// provider/model are checked against the first live stream events.
	ExpectRecipeSHA256 string
	ExpectProvider     string
	ExpectModel        string
	// TimeoutSeconds is an optional per-task wall-clock bound measured from
	// process start; zero means none. A task exceeding it is cancelled via
	// the normal cancel path and ends timed_out. Negative values, or values
	// above the server ceiling, are rejected at admission.
	TimeoutSeconds int
}

// Spawn persists and returns a queued ID without waiting for worker execution.
// Its context is used only for the immediate store operation: worker execution
// is deliberately not derived from request cancellation.
func (s *Service) Spawn(ctx context.Context, request SpawnRequest) (tasks.Task, error) {
	if request.Recipe == "" || request.IdempotencyKey == "" {
		return tasks.Task{}, ErrInvalidRequest
	}
	// Recipe and parameter validation runs before Reserve, so a prompt-less or
	// otherwise invalid request consumes no capacity, creates no task row, and
	// starts no process. A service without a validator preserves parameterless
	// library/test use, but still fails closed for supplied parameters.
	if s.validator == nil {
		if len(request.Parameters) > 0 || len(request.FileParameters) > 0 {
			return tasks.Task{}, fmt.Errorf("%w: recipe parameters are not enabled on this server", ErrInvalidRequest)
		}
	} else if err := s.validator.ValidateRequestWithFiles(request.Recipe, request.Parameters, request.FileParameters); err != nil {
		return tasks.Task{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	expectSHA, recipeSHA := request.ExpectRecipeSHA256, ""
	if hasher, ok := s.validator.(RecipeHasher); ok {
		var err error
		if expectSHA, err = hasher.NormalizeSHA256(expectSHA); err != nil {
			return tasks.Task{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
		}
		if recipeSHA, err = hasher.RecipeSHA256(request.Recipe); err != nil {
			return tasks.Task{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
		}
		if expectSHA != "" && expectSHA != recipeSHA {
			return tasks.Task{}, fmt.Errorf("%w: expected %s, recipe is %s", ErrRecipeHashMismatch, expectSHA, recipeSHA)
		}
	} else if expectSHA != "" {
		return tasks.Task{}, fmt.Errorf("%w: expect_recipe_sha256 is not supported on this server", ErrInvalidRequest)
	}
	if request.TimeoutSeconds < 0 {
		return tasks.Task{}, fmt.Errorf("%w: timeout_seconds must not be negative", ErrInvalidRequest)
	}
	if c := s.serverInfo.TimeoutCeilingSeconds; c > 0 && request.TimeoutSeconds > c {
		return tasks.Task{}, fmt.Errorf("%w: timeout_seconds %d exceeds server ceiling %d", ErrInvalidRequest, request.TimeoutSeconds, c)
	}
	inboxPolicy := tasks.InboxPolicy(request.InboxPolicy)
	if inboxPolicy != "" && !tasks.KnownInboxPolicy(inboxPolicy) {
		return tasks.Task{}, fmt.Errorf("%w: unknown inbox_policy %q", ErrInvalidRequest, request.InboxPolicy)
	}
	if err := s.scheduler.Reserve(); err != nil {
		return tasks.Task{}, err
	}
	task, inserted, err := s.store.Create(ctx, tasks.Task{ID: s.newID(), Recipe: request.Recipe, IdempotencyKey: request.IdempotencyKey, MaxTurns: request.MaxTurns, Parameters: request.Parameters, FileParameters: request.FileParameters, InboxPolicy: inboxPolicy, RecipeSHA256: recipeSHA, ExpectRecipeSHA256: expectSHA, ExpectProvider: request.ExpectProvider, ExpectModel: request.ExpectModel, TimeoutSeconds: request.TimeoutSeconds})
	if err != nil || !inserted {
		s.scheduler.Release()
		return task, err
	}
	s.scheduler.Enqueue()
	return task, nil
}

func (s *Service) ServerInfo(ctx context.Context) (ServerInfo, error) {
	counts, err := s.store.CountStatuses(ctx, tasks.Queued, tasks.Starting, tasks.Running)
	if err != nil {
		return ServerInfo{}, err
	}
	info := s.serverInfo
	info.Queued = counts[tasks.Queued]
	info.Running = counts[tasks.Starting] + counts[tasks.Running]
	return info, nil
}

func (s *Service) Status(ctx context.Context, id string) (tasks.Task, error) {
	return s.store.Get(ctx, id)
}
func (s *Service) Result(ctx context.Context, id string) (tasks.Task, error) {
	return s.store.Get(ctx, id)
}

// Cancel records only explicit cancellation intent. It does not cancel work
// because the caller context is disconnected or cancelled.
func (s *Service) Cancel(ctx context.Context, id string) (tasks.Task, error) {
	return s.store.RequestCancel(ctx, id)
}

// SendMessage queues one message for id's inbox, always stamping the sender
// as tasks.ControllerSender: the controller's own connection is privileged by
// construction, per TMB-02's connection-derived-identity decision, and this
// method has no sender parameter for a caller to override. The recipient's
// inbox_policy, quota, and shape validation are tasks.Store.Enqueue's job,
// enforced fail-closed before any row is written.
func (s *Service) SendMessage(ctx context.Context, id, body, kind string) (tasks.Message, error) {
	return s.store.Enqueue(ctx, id, tasks.ControllerSender, kind, body)
}

var listableStatuses = map[string]tasks.Status{
	string(tasks.Queued): tasks.Queued, string(tasks.Starting): tasks.Starting,
	string(tasks.Running): tasks.Running, string(tasks.Succeeded): tasks.Succeeded,
	string(tasks.Failed): tasks.Failed, string(tasks.TimedOut): tasks.TimedOut,
	string(tasks.Cancelled): tasks.Cancelled, string(tasks.Interrupted): tasks.Interrupted,
	string(tasks.Unknown): tasks.Unknown,
}

// List returns tasks newest first, optionally filtered by status, capped at
// min(limit, maxListLimit). limit <= 0 defaults to maxListLimit. An empty
// status means no filter; a non-empty, unrecognized status is rejected
// rather than silently returning no rows.
func (s *Service) List(ctx context.Context, status, keyPrefix string, limit int) ([]tasks.Task, error) {
	filter := tasks.ListFilter{}
	if status != "" {
		known, ok := listableStatuses[status]
		if !ok {
			return nil, ErrInvalidStatus
		}
		filter.Status = &known
	}
	if limit <= 0 || limit > maxListLimit {
		limit = maxListLimit
	}
	filter.KeyPrefix = keyPrefix
	filter.Limit = limit
	return s.store.List(ctx, filter)
}

const (
	DefaultWaitTimeout = 240 * time.Second
	MaxWaitTimeout     = 280 * time.Second
	MaxWaitIDs         = 32
	waitPollInterval   = 100 * time.Millisecond
)

var ErrInvalidWait = errors.New("invalid wait request")

type WaitResult struct {
	Tasks    []OutcomeResult
	TimedOut bool
}

func normalizeWait(ids []string, mode string, timeout time.Duration) (string, time.Duration, error) {
	if len(ids) == 0 || len(ids) > MaxWaitIDs {
		return "", 0, fmt.Errorf("%w: ids must contain between 1 and %d entries", ErrInvalidWait, MaxWaitIDs)
	}
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			return "", 0, fmt.Errorf("%w: ids must not contain an empty task ID", ErrInvalidWait)
		}
		if _, exists := seen[id]; exists {
			return "", 0, fmt.Errorf("%w: duplicate task ID %q", ErrInvalidWait, id)
		}
		seen[id] = struct{}{}
	}
	if mode == "" {
		mode = "all"
	}
	if mode != "all" && mode != "any" {
		return "", 0, fmt.Errorf("%w: mode must be \"all\" or \"any\"", ErrInvalidWait)
	}
	if timeout == 0 {
		timeout = DefaultWaitTimeout
	}
	if timeout < 0 || timeout > MaxWaitTimeout {
		return "", 0, fmt.Errorf("%w: timeout must be zero (the default) or positive and at most %s", ErrInvalidWait, MaxWaitTimeout)
	}
	return mode, timeout, nil
}

func waitSatisfied(ts []tasks.Task, mode string) bool {
	matched := 0
	for _, task := range ts {
		if task.Status.Terminal() || task.Status == tasks.Interrupted || task.Status == tasks.Unknown {
			matched++
		}
	}
	if mode == "any" {
		return matched > 0
	}
	return matched == len(ts)
}

func (s *Service) waitTasks(ctx context.Context, ids []string) ([]tasks.Task, error) {
	result := make([]tasks.Task, len(ids))
	for i, id := range ids {
		task, err := s.store.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		result[i] = task
	}
	return result, nil
}

func (s *Service) waitOutcomes(ctx context.Context, ids []string) ([]OutcomeResult, error) {
	result := make([]OutcomeResult, len(ids))
	for i, id := range ids {
		outcome, err := s.Outcome(ctx, id)
		if err != nil {
			return nil, err
		}
		result[i] = outcome
	}
	return result, nil
}

// Wait polls durable task rows until mode's wake condition is met or timeout.
// It owns no task and starts no goroutine: request cancellation only ends this
// read. Filesystem enrichment happens once, after polling has stopped.
func (s *Service) Wait(ctx context.Context, ids []string, mode string, timeout time.Duration) (WaitResult, error) {
	mode, timeout, err := normalizeWait(ids, mode, timeout)
	if err != nil {
		return WaitResult{}, err
	}
	current, err := s.waitTasks(ctx, ids)
	if err != nil {
		return WaitResult{}, err
	}
	if waitSatisfied(current, mode) {
		outcomes, err := s.waitOutcomes(ctx, ids)
		return WaitResult{Tasks: outcomes}, err
	}

	ticker := time.NewTicker(waitPollInterval)
	defer ticker.Stop()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return WaitResult{}, ctx.Err()
		case <-ticker.C:
			current, err = s.waitTasks(ctx, ids)
			if err != nil {
				return WaitResult{}, err
			}
			if waitSatisfied(current, mode) {
				outcomes, err := s.waitOutcomes(ctx, ids)
				return WaitResult{Tasks: outcomes}, err
			}
		case <-timer.C:
			// One final enriched read gives a transition concurrent with the
			// deadline a chance to satisfy the condition and keeps timed_out
			// consistent with the exact task snapshots returned.
			outcomes, err := s.waitOutcomes(ctx, ids)
			if err != nil {
				return WaitResult{}, err
			}
			current = make([]tasks.Task, len(outcomes))
			for i := range outcomes {
				current[i] = outcomes[i].Task
			}
			return WaitResult{Tasks: outcomes, TimedOut: !waitSatisfied(current, mode)}, nil
		}
	}
}

// LogsResult is a bounded tail of one task's captured output.
type LogsResult struct {
	Stdout          string
	StdoutTruncated bool
	Stderr          string
	StderrTruncated bool
}

// Logs returns a bounded tail of a task's stdout.raw/stderr.raw, located by
// id without any stored run-directory reference (artifacts.Manager.FindRun).
// stream selects "stdout", "stderr", or "" / "both" (default both).
// maxBytes <= 0 uses logs.MaxTailBytes; larger values are clamped to that
// limit per stream. Returns tasks.ErrNotFound for an unknown id,
// or an error wrapping artifacts.ErrRunNotFound — with a message
// distinguishing "never started" from "run directory no longer available"
// (e.g. swept by retention) — for a known task with no run directory.
func (s *Service) Logs(ctx context.Context, id, stream string, maxBytes int) (LogsResult, error) {
	switch stream {
	case "", "both", "stdout", "stderr":
	default:
		return LogsResult{}, ErrInvalidStream
	}
	run, err := s.findRun(ctx, id)
	if err != nil {
		return LogsResult{}, err
	}
	limit := int64(maxBytes)
	var result LogsResult
	if stream == "" || stream == "both" || stream == "stdout" {
		data, truncated, err := logs.Tail(run.StdoutPath, limit)
		if err != nil {
			return LogsResult{}, err
		}
		result.Stdout, result.StdoutTruncated = string(data), truncated
	}
	if stream == "" || stream == "both" || stream == "stderr" {
		data, truncated, err := logs.Tail(run.StderrPath, limit)
		if err != nil {
			return LogsResult{}, err
		}
		result.Stderr, result.StderrTruncated = string(data), truncated
	}
	return result, nil
}

// LogsPage reads one selected stream at a raw byte offset.
func (s *Service) LogsPage(ctx context.Context, id, stream string, maxBytes int, cursor int64) (logs.Page, error) {
	if stream != "stdout" && stream != "stderr" {
		return logs.Page{}, fmt.Errorf("cursor mode requires stream \"stdout\" or \"stderr\"")
	}
	run, err := s.findRun(ctx, id)
	if err != nil {
		return logs.Page{}, err
	}
	path := run.StdoutPath
	if stream == "stderr" {
		path = run.StderrPath
	}
	return logs.ReadPage(path, cursor, int64(maxBytes))
}

func (s *Service) findRun(ctx context.Context, id string) (artifacts.Run, error) {
	run, err := artifacts.Manager{Root: s.runsRoot}.FindRun(id)
	if errors.Is(err, artifacts.ErrRunNotFound) {
		return artifacts.Run{}, s.runUnavailableError(ctx, id)
	}
	return run, err
}

// ProgressResult extends logs.ParseProgress's on-demand re-parse with the
// fields that only the task row can supply: tool_call_count/last_event_at
// (sourced from the live parser's periodic/final flush, chunk C5) and
// stdout_truncated/bytes_dropped (sourced from the disk capture's own
// accounting, chunk C2). For a running task these four reflect the most
// recent periodic flush, not byte-exact live state — the same bounded
// staleness logs.Progress.MessageEventCount already documents for itself.
// They are simply zero for a task whose row predates migration 005 or was
// reconciled after a restart (decision D): never guessed, never derived.
type ProgressResult struct {
	logs.Progress
	ToolCallCount   int64
	LastEventAt     time.Time
	StdoutTruncated bool
	BytesDropped    int64
}

// Progress defensively parses a task's stdout.raw stream-json output. See
// logs.ParseProgress and logs.Progress for the exact fields and the
// documented message_event_count caveat. Returns the same errors as Logs
// under the same conditions.
func (s *Service) Progress(ctx context.Context, id string) (ProgressResult, error) {
	run, err := s.findRun(ctx, id)
	if err != nil {
		return ProgressResult{}, err
	}
	raw, err := logs.ReadBounded(run.StdoutPath, logs.MaxProgressReadBytes)
	if err != nil {
		return ProgressResult{}, err
	}
	result := ProgressResult{Progress: logs.ParseProgress(raw)}
	task, err := s.store.Get(ctx, id)
	if err != nil {
		return ProgressResult{}, err
	}
	if task.ToolCallCount != nil {
		result.ToolCallCount = *task.ToolCallCount
	}
	if task.LastEventAt != nil {
		result.LastEventAt = *task.LastEventAt
	}
	if task.StdoutTruncated != nil {
		result.StdoutTruncated = *task.StdoutTruncated
	}
	if task.BytesDropped != nil {
		result.BytesDropped = *task.BytesDropped
	}
	return result, nil
}

// OutcomeResult is the combined "what happened" view status/result need,
// built from the task row plus a best-effort run-directory lookup. Outcome
// combines the persisted summary with the task's terminal status.
type OutcomeResult struct {
	Task tasks.Task
	// RunDir is best-effort: empty if the run directory is gone (e.g. swept
	// by retention) or never existed (task never started) — never an error.
	RunDir string
	// Outcome is one of "completed", "stalled_max_turns",
	// "no_complete_event", "process_failed", or "" for a non-terminal or
	// Cancelled task (cancellation already fully explains itself via
	// status+cancel_requested).
	Outcome             string
	StdoutTruncated     bool
	BytesDropped        int64
	StderrTail          string
	StderrTailTruncated bool
}

// outcomeFromTask computes OutcomeResult.Outcome per plan.md's semantics
// table. A Succeeded task with no live summary ever recorded (CompleteSeen
// nil, e.g. reconciled or predating migration 005) reports
// "no_complete_event" rather than guessing "completed" — this method never
// claims success it cannot verify.
func outcomeFromTask(t tasks.Task) string {
	switch t.Status {
	case tasks.Succeeded:
		if t.StalledMaxTurns != nil && *t.StalledMaxTurns {
			return tasks.OutcomeStalledMaxTurns
		}
		if t.CompleteSeen != nil && *t.CompleteSeen {
			return "completed"
		}
		return "no_complete_event"
	case tasks.Failed:
		if t.Outcome == tasks.OutcomeStalledMaxTurns {
			return tasks.OutcomeStalledMaxTurns
		}
		return "process_failed"
	case tasks.TimedOut:
		return "process_failed"
	default:
		return ""
	}
}

// Outcome assembles the status/result tool response: the task row itself,
// its outcome classification, a best-effort run directory, and a bounded
// stderr tail for failed or timed-out tasks with a run directory.
func (s *Service) Outcome(ctx context.Context, id string) (OutcomeResult, error) {
	task, err := s.store.Get(ctx, id)
	if err != nil {
		return OutcomeResult{}, err
	}
	result := OutcomeResult{Task: task, Outcome: outcomeFromTask(task)}
	if task.StdoutTruncated != nil {
		result.StdoutTruncated = *task.StdoutTruncated
	}
	if task.BytesDropped != nil {
		result.BytesDropped = *task.BytesDropped
	}
	run, err := artifacts.Manager{Root: s.runsRoot}.FindRun(id)
	if err != nil {
		return result, nil
	}
	result.RunDir = run.Dir
	if task.Status == tasks.Failed || task.Status == tasks.TimedOut {
		if data, truncated, terr := logs.Tail(run.StderrPath, logs.DefaultStderrTailBytes); terr == nil {
			result.StderrTail, result.StderrTailTruncated = string(data), truncated
		}
	}
	return result, nil
}

// runUnavailableError distinguishes, for a task whose run directory
// FindRun could not locate, why: an unknown id (tasks.ErrNotFound, passed
// through unchanged), a task that has not reached Starting yet (no run
// directory was ever created), or a task whose run directory existed once
// but is gone now — most likely swept by retention. The last two both wrap
// artifacts.ErrRunNotFound, so errors.Is(err, artifacts.ErrRunNotFound)
// still holds for every existing caller that checks it.
func (s *Service) runUnavailableError(ctx context.Context, id string) error {
	task, err := s.store.Get(ctx, id)
	if err != nil {
		return err
	}
	if task.Status == tasks.Queued {
		return fmt.Errorf("task %s has not started yet, so it has no run directory: %w", id, artifacts.ErrRunNotFound)
	}
	return fmt.Errorf("task %s's run directory is no longer available, possibly removed by retention: %w", id, artifacts.ErrRunNotFound)
}
