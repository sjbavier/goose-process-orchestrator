//go:build linux

package orchestrator

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/local/goose-process-orchestrator/internal/scheduler"
	"github.com/local/goose-process-orchestrator/internal/tasks"
)

// TestConcurrentStartsAllReachTerminal starts many tasks in the same instant
// through the real scheduler, runner, launcher and SQLite store, and requires
// every one to reach a terminal status with a recorded process identity.
// Regression for a task left in "starting" after its worker finished.
func TestConcurrentStartsAllReachTerminal(t *testing.T) {
	const n = 20
	binary, recipeRoot := newFakeGoose(t, "slow.yaml")
	launcher := newRealLauncher(t, binary, recipeRoot)
	store := openReconcileStore(t)
	runner := New(launcher, store)
	sched, err := scheduler.New(store, runner, n, n)
	if err != nil {
		t.Fatal(err)
	}
	var seq atomic.Int64
	svc, err := scheduler.NewService(store, sched, func() string { return fmt.Sprintf("task-%d", seq.Add(1)) }, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	ids := make([]string, n)
	start := make(chan struct{})
	errs := make(chan error, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("task-%d", i+1)
	}
	for i := 0; i < n; i++ {
		go func() {
			<-start
			_, err := svc.Spawn(ctx, scheduler.SpawnRequest{Recipe: "slow.yaml", IdempotencyKey: fmt.Sprintf("k%d", time.Now().UnixNano())})
			errs <- err
		}()
	}
	close(start)
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("spawn: %v", err)
		}
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		all, err := store.List(ctx, tasks.ListFilter{Limit: 500})
		if err != nil {
			t.Fatal(err)
		}
		pending := 0
		for _, task := range all {
			if !task.Status.Terminal() {
				pending++
			}
		}
		if len(all) == n && pending == 0 {
			for _, task := range all {
				if task.Status != tasks.Succeeded {
					t.Errorf("%s status = %s, want succeeded", task.ID, task.Status)
				}
				if task.PID == nil || task.PGID == nil || task.ProcessStartTicks == nil {
					t.Errorf("%s has no recorded process identity", task.ID)
				}
			}
			return
		}
		if time.Now().After(deadline) {
			for _, task := range all {
				if !task.Status.Terminal() {
					t.Errorf("%s stuck in %s", task.ID, task.Status)
				}
			}
			t.Fatalf("%d of %d tasks never reached a terminal state", pending, n)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
