package mcpserver

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/local/goose-process-orchestrator/internal/scheduler"
	"github.com/local/goose-process-orchestrator/internal/tasks"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type waitFakeService struct {
	fakeService
	ctx     context.Context
	ids     []string
	mode    string
	timeout time.Duration
	result  scheduler.WaitResult
}

func (f *waitFakeService) Wait(ctx context.Context, ids []string, mode string, timeout time.Duration) (scheduler.WaitResult, error) {
	f.ctx, f.ids, f.mode, f.timeout = ctx, ids, mode, timeout
	if f.result.Tasks == nil {
		<-ctx.Done()
		return scheduler.WaitResult{}, ctx.Err()
	}
	return f.result, nil
}

func waitSession(t *testing.T, service Service) *mcp.ClientSession {
	t.Helper()
	server, err := New(service)
	if err != nil {
		t.Fatal(err)
	}
	ct, st := mcp.NewInMemoryTransports()
	if _, err := server.Connect(context.Background(), st, nil); err != nil {
		t.Fatal(err)
	}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(context.Background(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func TestWaitToolPreservesOrderTimeoutAndEnrichment(t *testing.T) {
	complete := true
	f := &waitFakeService{result: scheduler.WaitResult{TimedOut: true, Tasks: []scheduler.OutcomeResult{
		{Task: tasks.Task{ID: "b", Status: tasks.Succeeded, FinalText: "answer", CompleteSeen: &complete}, Outcome: "completed"},
		{Task: tasks.Task{ID: "a", Status: tasks.Running}},
	}}}
	res, err := waitSession(t, f).CallTool(context.Background(), &mcp.CallToolParams{Name: "wait", Arguments: map[string]any{"ids": []string{"b", "a"}, "mode": "any", "timeout_seconds": 7}})
	if err != nil || res.IsError {
		t.Fatalf("CallTool = (%+v, %v)", res, err)
	}
	if f.mode != "any" || f.timeout != 7*time.Second || f.ids[0] != "b" {
		t.Fatalf("input = (%v, %q, %s)", f.ids, f.mode, f.timeout)
	}
	raw, _ := json.Marshal(res.StructuredContent)
	var out WaitOutput
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if !out.TimedOut || len(out.Tasks) != 2 || out.Tasks[0].ID != "b" || out.Tasks[0].FinalText != "answer" || out.Tasks[0].Outcome != "completed" || out.Tasks[1].ID != "a" {
		t.Fatalf("output = %+v", out)
	}
}

func TestWaitToolReportsLeftoverScan(t *testing.T) {
	pid, pgid, ticks := 10, 10, int64(99)
	survivors := []int{42, 17}
	ok := tasks.LeftoverDetectionOK
	unavailable := tasks.LeftoverDetectionUnavailable
	for _, tc := range []struct {
		name       string
		detection  string
		pids       []int
		missing    string
		wantDetect string
		wantPIDs   string
	}{
		{name: "empty", detection: ok, pids: []int{}, wantDetect: `"ok"`, wantPIDs: "[]"},
		{name: "nil", detection: ok, wantDetect: `"ok"`, wantPIDs: "[]"},
		{name: "survivors", detection: ok, pids: survivors, wantDetect: `"ok"`, wantPIDs: "[42,17]"},
		{name: "unavailable", detection: unavailable, wantDetect: `"unavailable"`},
		{name: "unrecorded"},
		{name: "missing PID", detection: ok, pids: survivors, missing: "pid", wantDetect: `"unavailable"`},
		{name: "missing PGID", detection: ok, pids: survivors, missing: "pgid", wantDetect: `"unavailable"`},
		{name: "missing start ticks", detection: ok, pids: survivors, missing: "ticks", wantDetect: `"unavailable"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := tasks.Task{
				ID: "a", Status: tasks.Failed,
				PID: &pid, PGID: &pgid, ProcessStartTicks: &ticks,
				LeftoverDetection: tc.detection, LeftoverPIDs: tc.pids,
			}
			switch tc.missing {
			case "pid":
				task.PID = nil
			case "pgid":
				task.PGID = nil
			case "ticks":
				task.ProcessStartTicks = nil
			}
			f := &waitFakeService{result: scheduler.WaitResult{Tasks: []scheduler.OutcomeResult{{Task: task}}}}
			res, err := waitSession(t, f).CallTool(context.Background(), &mcp.CallToolParams{
				Name: "wait", Arguments: map[string]any{"ids": []string{task.ID}},
			})
			if err != nil || res.IsError {
				t.Fatalf("CallTool = (%+v, %v)", res, err)
			}
			raw, err := json.Marshal(res.StructuredContent)
			if err != nil {
				t.Fatal(err)
			}
			var out struct {
				Tasks []map[string]json.RawMessage `json:"tasks"`
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				t.Fatal(err)
			}
			if len(out.Tasks) != 1 {
				t.Fatalf("wait returned %d tasks, want 1", len(out.Tasks))
			}
			fields := out.Tasks[0]
			// An empty expectation requires an absent key. JSON null has bytes.
			if got := string(fields["leftover_detection"]); got != tc.wantDetect {
				t.Errorf("leftover_detection = %q, want %q", got, tc.wantDetect)
			}
			if got := string(fields["leftover_pids"]); got != tc.wantPIDs {
				t.Errorf("leftover_pids = %q, want %q", got, tc.wantPIDs)
			}
		})
	}
}

func TestWaitToolRejectsTimeoutBeforeService(t *testing.T) {
	f := &waitFakeService{result: scheduler.WaitResult{Tasks: []scheduler.OutcomeResult{}}}
	res, err := waitSession(t, f).CallTool(context.Background(), &mcp.CallToolParams{Name: "wait", Arguments: map[string]any{"ids": []string{"a"}, "timeout_seconds": 281}})
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError || f.ctx != nil {
		t.Fatalf("result=%+v, service ctx=%v", res, f.ctx)
	}
}
