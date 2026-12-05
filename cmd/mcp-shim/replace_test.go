package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/local/goose-process-orchestrator/internal/mcpserver"
)

// realisticInfo is a server_info as the daemon serializes it, including the
// values most easily lost in a round trip.
func realisticInfo(t *testing.T, commit string, pid, queued, running int) map[string]any {
	t.Helper()
	out := mcpserver.ServerInfoOutput{
		RecipeRoot: "/r", Workdir: "", RunsDir: "/runs", GooseBinary: "goose-sandboxed",
		MaxTurns: 7, MaxTurnsCeiling: 200, TimeoutCeilingSeconds: 0, MaxConcurrent: 3,
		Queued: queued, Running: running, OutputLimit: 1234, RunsMaxAge: "0s", RunsMaxCount: 0,
		GPOCommit: commit, DaemonStartedAt: "2026-01-01T00:00:00Z", Pid: pid,
		DBPath: "/db", RunsSweepInterval: "15m0s", MailboxSocket: "mailbox.sock",
		InstructionsProviders: []string{"codex-acp", "claude-acp"}, InstructionsFoldUnpinned: true,
	}
	raw, _ := json.Marshal(out)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	return m
}

// fakeDaemon is a stand-in for the daemon plus the OS calls around it.
type fakeDaemon struct {
	mu       sync.Mutex
	info     map[string]any
	alive    bool
	starts   [][]string
	termed   []int
	startDir string
	rev      string
	// hooks
	buildErr  error
	modified  bool
	pidErr    error
	termStays bool // SIGTERM does not kill it
	busyAfter bool // becomes busy between the two checks
	fetches   int
	startFn   func(f *fakeDaemon, argv []string)
}

func (f *fakeDaemon) replacer(out *bytes.Buffer, lock func() (func(), error)) *replacer {
	if lock == nil {
		lock = func() (func(), error) { return func() {}, nil }
	}
	return &replacer{
		binary: "/bin/orch", socket: "/s.sock", out: out, lock: lock,
		fetch: func() (map[string]any, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.fetches++
			if f.busyAfter && f.fetches == 2 {
				f.info["running"] = float64(1)
			}
			c := map[string]any{}
			for k, v := range f.info {
				c[k] = v
			}
			return c, nil
		},
		readBuild: func(string) (string, bool, error) { return f.rev, f.modified, f.buildErr },
		verifyPid: func(int) (string, error) { return "/cwd", f.pidErr },
		term: func(pid int) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.termed = append(f.termed, pid)
			if !f.termStays {
				f.alive = false
			}
			return nil
		},
		alive: func(int) bool { f.mu.Lock(); defer f.mu.Unlock(); return f.alive },
		start: func(argv []string, dir string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.starts = append(f.starts, argv)
			f.startDir = dir
			f.alive = true
			f.info["gpo_commit"] = f.rev
			f.info["pid"] = float64(200)
			f.info["daemon_started_at"] = "2026-02-02T00:00:00Z"
			if f.startFn != nil {
				f.startFn(f, argv)
			}
			return nil
		},
		waitExit: 50 * time.Millisecond, poll: time.Millisecond,
	}
}

func newFake(t *testing.T, daemonCommit, installed string, queued, running int) *fakeDaemon {
	return &fakeDaemon{info: realisticInfo(t, daemonCommit, 100, queued, running), alive: true, rev: installed}
}

func TestStaleIdleReplacesAndPreservesFlags(t *testing.T) {
	f := newFake(t, "old", "new", 0, 0)
	wantArgs, _ := daemonArgs(f.info)
	var out bytes.Buffer
	res, err := replaceDaemon(f.replacer(&out, nil), replaceIfStale)
	if err != nil || !res.Replaced {
		t.Fatalf("res=%+v err=%v out=%s", res, err, out.String())
	}
	if len(f.termed) != 1 || f.termed[0] != 100 {
		t.Fatalf("termed = %v", f.termed)
	}
	want := append([]string{"--listen", "/s.sock"}, wantArgs...)
	if len(f.starts) != 1 || !reflect.DeepEqual(f.starts[0], want) {
		t.Fatalf("start argv = %v, want %v", f.starts, want)
	}
	if f.startDir != "/cwd" {
		t.Fatalf("start dir = %q", f.startDir)
	}
	// Round-trip-sensitive values.
	joined := strings.Join(f.starts[0], " ")
	for _, s := range []string{"--workdir  ", "--runs-max-age 0s", "--instructions-fold-unpinned=true", "--instructions-providers codex-acp,claude-acp"} {
		if !strings.Contains(joined+" ", s) {
			t.Errorf("argv lacks %q: %s", s, joined)
		}
	}
}

func TestStaleBusyDoesNotTouchDaemonAndWarns(t *testing.T) {
	f := newFake(t, "old", "new", 2, 1)
	var out bytes.Buffer
	res, err := replaceDaemon(f.replacer(&out, nil), replaceIfStale)
	if err != nil || res.Replaced || res.Refused == "" {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if len(f.termed) != 0 || len(f.starts) != 0 {
		t.Fatal("daemon was touched")
	}
	if !strings.Contains(out.String(), "queued=2, running=1") || !strings.Contains(out.String(), "--restart-daemon") {
		t.Fatalf("warning lacks counts/resume step: %s", out.String())
	}
}

func TestBusyAppearingBeforeStopIsRespected(t *testing.T) {
	f := newFake(t, "old", "new", 0, 0)
	f.busyAfter = true
	res, err := replaceDaemon(f.replacer(&bytes.Buffer{}, nil), replaceIfStale)
	if err != nil || res.Replaced || len(f.termed) != 0 {
		t.Fatalf("res=%+v err=%v termed=%v", res, err, f.termed)
	}
}

func TestMatchingCommitDoesNothing(t *testing.T) {
	f := newFake(t, "same", "same", 0, 0)
	var out bytes.Buffer
	res, err := replaceDaemon(f.replacer(&out, nil), replaceIfStale)
	if err != nil || res.Replaced || res.Refused != "" || out.Len() != 0 || len(f.termed) != 0 {
		t.Fatalf("res=%+v err=%v out=%q", res, err, out.String())
	}
}

func TestDirtyOrUnreadableBinaryWarnsAndDoesNothing(t *testing.T) {
	for name, mut := range map[string]func(*fakeDaemon){
		"dirty":      func(f *fakeDaemon) { f.modified = true },
		"unreadable": func(f *fakeDaemon) { f.buildErr = errors.New("not a Go binary") },
		"no-rev":     func(f *fakeDaemon) { f.rev = "" },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t, "old", "new", 0, 0)
			mut(f)
			var out bytes.Buffer
			res, err := replaceDaemon(f.replacer(&out, nil), replaceIfStale)
			if err != nil || res.Replaced || res.Refused == "" || len(f.termed) != 0 || !strings.Contains(out.String(), "warning") {
				t.Fatalf("res=%+v err=%v out=%q", res, err, out.String())
			}
		})
	}
}

func TestMissingFlagInServerInfoRefuses(t *testing.T) {
	f := newFake(t, "old", "new", 0, 0)
	delete(f.info, "instructions_fold_unpinned")
	var out bytes.Buffer
	res, err := replaceDaemon(f.replacer(&out, nil), replaceIfStale)
	if err != nil || res.Replaced || len(f.termed) != 0 || !strings.Contains(out.String(), "--instructions-fold-unpinned") {
		t.Fatalf("res=%+v err=%v out=%q", res, err, out.String())
	}
}

func TestMissingPidAndPidMismatchRefuse(t *testing.T) {
	f := newFake(t, "old", "new", 0, 0)
	delete(f.info, "pid")
	if res, _ := replaceDaemon(f.replacer(&bytes.Buffer{}, nil), replaceIfStale); res.Replaced || len(f.termed) != 0 {
		t.Fatal("replaced without a pid")
	}
	f = newFake(t, "old", "new", 0, 0)
	f.pidErr = errors.New("exe mismatch")
	res, err := replaceDaemon(f.replacer(&bytes.Buffer{}, nil), replaceIfStale)
	if err != nil || res.Replaced || res.Refused == "" || len(f.termed) != 0 {
		t.Fatalf("res=%+v err=%v termed=%v", res, err, f.termed)
	}
}

func TestMatchesDaemon(t *testing.T) {
	argv := []string{"/bin/orch", "--listen", "/s.sock"}
	if err := matchesDaemon("/bin/orch (deleted)", argv, "/bin/orch", "/s.sock"); err != nil {
		t.Fatal(err)
	}
	if matchesDaemon("/usr/bin/vim", []string{"vim", "--listen", "/s.sock"}, "/bin/orch", "/s.sock") == nil {
		t.Fatal("foreign process accepted")
	}
	if matchesDaemon("/bin/orch", argv, "/bin/orch", "/other.sock") == nil {
		t.Fatal("daemon on another socket accepted")
	}
}

func TestStopTimeoutErrorsWithoutKill(t *testing.T) {
	f := newFake(t, "old", "new", 0, 0)
	f.termStays = true
	_, err := replaceDaemon(f.replacer(&bytes.Buffer{}, nil), replaceIfStale)
	if err == nil || !strings.Contains(err.Error(), "SIGKILL") || len(f.starts) != 0 {
		t.Fatalf("err=%v starts=%v", err, f.starts)
	}
}

func TestVerificationFailures(t *testing.T) {
	f := newFake(t, "old", "new", 0, 0)
	f.startFn = func(f *fakeDaemon, _ []string) { f.info["gpo_commit"] = "other" }
	if _, err := replaceDaemon(f.replacer(&bytes.Buffer{}, nil), replaceIfStale); err == nil {
		t.Fatal("commit mismatch not reported")
	}
	f = newFake(t, "old", "new", 0, 0)
	f.startFn = func(f *fakeDaemon, _ []string) { f.info["max_turns"] = float64(99) }
	if _, err := replaceDaemon(f.replacer(&bytes.Buffer{}, nil), replaceIfStale); err == nil {
		t.Fatal("flag drift not reported")
	}
}

func TestLockContentionYieldsExactlyOneReplacement(t *testing.T) {
	f := newFake(t, "old", "new", 0, 0)
	lockPath := t.TempDir() + "/s.sock.replace.lock"
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := f.replacer(&bytes.Buffer{}, func() (func(), error) { return flockFile(lockPath) })
			if _, err := replaceDaemon(r, replaceIfStale); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if len(f.starts) != 1 || len(f.termed) != 1 {
		t.Fatalf("starts=%d termed=%d, want 1/1", len(f.starts), len(f.termed))
	}
}

func TestRestartDaemonOnCurrentIdleRestarts(t *testing.T) {
	f := newFake(t, "same", "same", 0, 0)
	var w bytes.Buffer
	if err := runRestartDaemon(f.replacer(&bytes.Buffer{}, nil), false, &w); err != nil {
		t.Fatal(err)
	}
	if len(f.starts) != 1 || !strings.Contains(w.String(), "before:") || !strings.Contains(w.String(), "2026-02-02") {
		t.Fatalf("starts=%v out=%q", f.starts, w.String())
	}
	// --if-stale on a current daemon does nothing and succeeds.
	f = newFake(t, "same", "same", 0, 0)
	if err := runRestartDaemon(f.replacer(&bytes.Buffer{}, nil), true, &w); err != nil || len(f.starts) != 0 {
		t.Fatalf("err=%v starts=%v", err, f.starts)
	}
}

func TestRestartDaemonWhenBusyRefuses(t *testing.T) {
	f := newFake(t, "same", "same", 0, 2)
	err := runRestartDaemon(f.replacer(&bytes.Buffer{}, nil), false, &bytes.Buffer{})
	if err == nil || len(f.termed) != 0 {
		t.Fatalf("err=%v termed=%v", err, f.termed)
	}
}

// TestEveryOrchestratorFlagIsMapped fails when cmd/orchestrator gains a flag
// that has no server_info field or no argv-rebuild mapping, so the
// replacement path cannot silently drop a new flag.
func TestEveryOrchestratorFlagIsMapped(t *testing.T) {
	notDaemonConfig := map[string]bool{"demo": true, "mcp-stdio": true, "listen": true} // listen is supplied by the replacer
	file, err := parser.ParseFile(token.NewFileSet(), "../orchestrator/main.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var defined []string
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) == 0 {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != "flag" || sel.Sel.Name == "Parse" {
			return true
		}
		if lit, ok := call.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
			name, _ := strconv.Unquote(lit.Value)
			defined = append(defined, name)
		}
		return true
	})
	if len(defined) < 10 {
		t.Fatalf("parsed only %d flags; parser out of date", len(defined))
	}
	keys := map[string]bool{}
	typ := reflect.TypeOf(mcpserver.ServerInfoOutput{})
	for i := 0; i < typ.NumField(); i++ {
		keys[strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]] = true
	}
	specs := map[string]flagSpec{}
	for _, s := range daemonFlagSpecs {
		specs[s.flag] = s
		if !keys[s.key] {
			t.Errorf("--%s maps to server_info key %q, which ServerInfoOutput does not have", s.flag, s.key)
		}
	}
	seen := map[string]bool{}
	for _, name := range defined {
		seen[name] = true
		if notDaemonConfig[name] {
			continue
		}
		if _, ok := specs[name]; !ok {
			t.Errorf("orchestrator flag --%s has no server_info field/argv mapping in daemonFlagSpecs", name)
		}
	}
	for name := range specs {
		if !seen[name] {
			t.Errorf("daemonFlagSpecs lists --%s, which cmd/orchestrator no longer defines", name)
		}
	}
}
