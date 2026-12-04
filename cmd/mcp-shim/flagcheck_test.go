package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/local/goose-process-orchestrator/internal/testutil"
)

func TestCompareFlagsMatchAndMismatch(t *testing.T) {
	f := testFlags("/d/o.db", "/r", "goose-sandboxed", "/runs")
	f.instructionsProviders, f.instructionsFoldUnpinned = "claude-acp,codex-acp", true
	info := map[string]any{
		"db_path": "/d/o.db", "recipe_root": "/r", "goose_binary": "goose-sandboxed", "runs_dir": "/runs",
		"max_concurrent": float64(20), "max_turns": float64(25), "max_turns_ceiling": float64(200),
		"timeout_ceiling_seconds": float64(0), "runs_max_age": "0s", "runs_max_count": float64(0),
		"runs_sweep_interval": (15 * time.Minute).String(), "workdir": "", "output_limit": float64(f.outputLimit),
		"instructions_providers": []any{"claude-acp", "codex-acp"}, "instructions_fold_unpinned": true,
		"mailbox_enabled": false, "mailbox_extension_binary": "", "mailbox_socket": "mailbox.sock",
	}
	if diffs, unverified := f.compareFlags(info); len(diffs) != 0 || len(unverified) != 0 {
		t.Fatalf("matching flags: diffs=%v unverified=%v, want none", diffs, unverified)
	}

	info["goose_binary"], info["instructions_fold_unpinned"], info["max_turns_ceiling"] = "goose", false, float64(50)
	diffs, _ := f.compareFlags(info)
	var names []string
	for _, d := range diffs {
		names = append(names, d.flag)
	}
	if got := strings.Join(names, ","); got != "goose-binary,max-turns-ceiling,instructions-fold-unpinned" {
		t.Fatalf("differing flags = %s", got)
	}

	delete(info, "instructions_fold_unpinned") // an older daemon that does not report it
	if _, unverified := f.compareFlags(info); len(unverified) != 1 || unverified[0] != "--instructions-fold-unpinned" {
		t.Fatalf("unverified = %v", unverified)
	}
}

func TestRelativeAndAbsolutePathsCompareEqual(t *testing.T) {
	f := testFlags("o.db", "r", "goose", "runs")
	if absPath(f.dbPath) != absPath(filepath.Join(mustGetwd(t), "o.db")) {
		t.Fatal("relative and absolute spellings of one path must compare equal")
	}
}

func mustGetwd(t *testing.T) string {
	t.Helper()
	d, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestFlagCheckAgainstRunningDaemon(t *testing.T) {
	gooseBinary, recipeRoot := newFakeGoose(t)
	dir := t.TempDir()
	socketPath := testutil.ShortSocketPath(t, "orch.sock")
	daemon := testFlags(filepath.Join(dir, "o.db"), recipeRoot, gooseBinary, filepath.Join(dir, "runs"))
	daemon.instructionsProviders, daemon.instructionsFoldUnpinned = "claude-acp,codex-acp", true
	cmd, err := autoStart(orchestratorBinary(t), socketPath, daemon)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { killDetached(cmd) })
	if c, err := dialWithBackoff(socketPath, 10*time.Second); err != nil {
		t.Fatal(err)
	} else {
		c.Close()
	}

	check := func(f orchestratorFlags, strict bool) (string, error) {
		conn, err := dial(socketPath)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		var out bytes.Buffer
		err = reportFlagCheck(conn, f, strict, &out)
		return out.String(), err
	}

	if out, err := check(daemon, true); err != nil || out != "" {
		t.Fatalf("matching flags: out=%q err=%v, want silence and success even in strict mode", out, err)
	}

	stale := daemon
	stale.gooseBinary, stale.instructionsFoldUnpinned = "goose", false
	out, err := check(stale, false)
	if err != nil {
		t.Fatalf("non-strict mismatch must only warn, got %v", err)
	}
	for _, want := range []string{"--goose-binary", `shim has "goose"`, "--instructions-fold-unpinned", "shim has \"false\""} {
		if !strings.Contains(out, want) {
			t.Fatalf("warning %q does not mention %q", out, want)
		}
	}
	if strings.Contains(out, "--max-turns") {
		t.Fatalf("warning names a flag that matches: %q", out)
	}

	if _, err := check(stale, true); err == nil || !strings.Contains(err.Error(), "2 flag(s) differ") {
		t.Fatalf("strict mismatch error = %v, want 2 flags differ", err)
	}
}
