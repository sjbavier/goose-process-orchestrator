package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// buildTwoRevisions copies the working tree into a throwaway git repo and
// builds cmd/orchestrator at two clean, different commits (the second an
// empty commit), so each binary carries a distinct, unmodified vcs.revision.
func buildTwoRevisions(t *testing.T) (a, b string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	files, err := exec.Command("git", "-C", root, "ls-files", "-co", "--exclude-standard").Output()
	if err != nil {
		t.Skipf("cannot list repo files: %v", err)
	}
	repo := t.TempDir()
	for _, rel := range strings.Fields(string(files)) {
		data, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			continue // deleted but still listed
		}
		dst := filepath.Join(repo, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run := func(name string, args ...string) {
		t.Helper()
		cmd := exec.Command(name, args...)
		cmd.Dir = repo
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s %v: %v: %s", name, args, err, out)
		}
	}
	run("git", "init", "-q")
	run("git", "add", "-A")
	run("git", "commit", "-q", "-m", "a")
	out := t.TempDir()
	a, b = filepath.Join(out, "orch-a"), filepath.Join(out, "orch-b")
	run("go", "build", "-o", a, "./cmd/orchestrator")
	run("git", "commit", "-q", "--allow-empty", "-m", "b")
	run("go", "build", "-o", b, "./cmd/orchestrator")
	return a, b
}

func serverInfoVia(t *testing.T, ctx context.Context, f shimFixture) map[string]any {
	t.Helper()
	conn, err := dialWithBackoff(f.socketPath, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	info, err := fetchServerInfo(conn)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// TestReplaceStaleIdleAgainstRealDaemons: a daemon started from build A with
// non-default flags is replaced, by a second shim started with DIFFERENT
// flags and --replace-stale-idle, by build B installed at the same path. The
// new daemon must run B with the first daemon's flags, not the second shim's.
func TestReplaceStaleIdleAgainstRealDaemons(t *testing.T) {
	binA, binB := buildTwoRevisions(t)
	f := newShimFixture(t)
	installed := filepath.Join(t.TempDir(), "orchestrator")
	if err := os.Rename(binA, installed); err != nil {
		t.Fatal(err)
	}
	f.orchBin = installed
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	first := launchShimWith(t, ctx, f, "--max-turns", "7", "--instructions-providers", "codex-acp,claude-acp", "--instructions-fold-unpinned=true", "--runs-max-age", "2h")
	old := serverInfoVia(t, ctx, f)
	closeAsClientDisconnect(t, first)

	// "Install" build B over the running daemon's binary, as go install / mv does.
	if err := os.Rename(binB, installed); err != nil {
		t.Fatal(err)
	}

	second := launchShimWith(t, ctx, f, "--replace-stale-idle", "--max-turns", "99", "--instructions-providers", "none", "--runs-max-age", "0s")
	defer closeAsClientDisconnect(t, second)
	got := serverInfoVia(t, ctx, f)

	if got["gpo_commit"] == old["gpo_commit"] || got["gpo_commit"] == "" {
		t.Fatalf("daemon not replaced: before %v after %v", old["gpo_commit"], got["gpo_commit"])
	}
	if got["pid"] == old["pid"] || got["daemon_started_at"] == old["daemon_started_at"] && got["pid"] == old["pid"] {
		t.Fatalf("pid unchanged: %v", got["pid"])
	}
	for _, s := range daemonFlagSpecs {
		a, _ := json.Marshal(old[s.key])
		b, _ := json.Marshal(got[s.key])
		if string(a) != string(b) {
			t.Errorf("flag %s changed: %s -> %s", s.flag, a, b)
		}
	}
	if got["max_turns"] != float64(7) {
		t.Errorf("max_turns = %v, want the first daemon's 7 (not the second shim's 99)", got["max_turns"])
	}
	// Second shim relays to the new daemon.
	if res := callTool(t, ctx, second.session, "server_info", map[string]any{}); res.IsError {
		t.Fatal("relay to replaced daemon failed")
	}
}

// TestRestartDaemonOneShotAgainstRealDaemon covers the CLI path: a plain
// restart of a current idle daemon keeps the build and flags and changes the pid.
func TestRestartDaemonOneShotAgainstRealDaemon(t *testing.T) {
	binA, _ := buildTwoRevisions(t)
	f := newShimFixture(t)
	f.orchBin = binA
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	first := launchShimWith(t, ctx, f, "--max-turns", "11")
	old := serverInfoVia(t, ctx, f)
	closeAsClientDisconnect(t, first)
	cmd := exec.Command(f.shimBin, "--restart-daemon", "--socket", f.socketPath, "--orchestrator-binary", f.orchBin, "--recipe-root", f.recipeRoot)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("restart-daemon: %v: %s", err, out)
	}
	got := serverInfoVia(t, ctx, f)
	if got["pid"] == old["pid"] || got["max_turns"] != float64(11) {
		t.Fatalf("pid %v->%v max_turns %v; output %s", old["pid"], got["pid"], got["max_turns"], out)
	}
}
