package main

import (
	"debug/buildinfo"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// flagSpec maps one orchestrator flag to the server_info key that reports its
// effective value. It is the single table the replacement path uses to rebuild
// the daemon's argv from its own server_info, so a replacement can only ever
// change the binary, never the configuration. A completeness test fails when
// cmd/orchestrator gains a flag that is not listed here.
type flagSpec struct {
	flag, key, kind string // kind: str, int, bool, list
}

var daemonFlagSpecs = []flagSpec{
	{"db", "db_path", "str"},
	{"recipe-root", "recipe_root", "str"},
	{"goose-binary", "goose_binary", "str"},
	{"runs-dir", "runs_dir", "str"},
	{"max-concurrent", "max_concurrent", "int"},
	{"max-turns", "max_turns", "int"},
	{"runs-max-age", "runs_max_age", "str"},
	{"runs-max-count", "runs_max_count", "int"},
	{"runs-sweep-interval", "runs_sweep_interval", "str"},
	{"mailbox-extension-binary", "mailbox_extension_binary", "str"},
	{"mailbox-socket", "mailbox_socket", "str"},
	{"max-turns-ceiling", "max_turns_ceiling", "int"},
	{"timeout-ceiling-seconds", "timeout_ceiling_seconds", "int"},
	{"workdir", "workdir", "str"},
	{"instructions-providers", "instructions_providers", "list"},
	{"instructions-fold-unpinned", "instructions_fold_unpinned", "bool"},
	{"output-limit", "output_limit", "int"},
}

// daemonArgs rebuilds the daemon's start-up argv (without --listen) from its
// server_info. missing names every flag the daemon did not report in a usable
// form (an older daemon); the caller must then not replace it.
func daemonArgs(info map[string]any) (args, missing []string) {
	for _, s := range daemonFlagSpecs {
		v, ok := info[s.key]
		var val string
		switch s.kind {
		case "str":
			var str string
			if str, ok = v.(string); ok {
				val = str
			}
		case "int":
			var n float64
			if n, ok = v.(float64); ok {
				val = strconv.FormatInt(int64(n), 10)
			}
		case "bool":
			var b bool
			if b, ok = v.(bool); ok {
				args = append(args, "--"+s.flag+"="+strconv.FormatBool(b))
				continue
			}
		case "list":
			var items []any
			if items, ok = v.([]any); ok {
				parts := make([]string, 0, len(items))
				for _, it := range items {
					str, isStr := it.(string)
					if !isStr {
						ok = false
						break
					}
					parts = append(parts, str)
				}
				// "none" is how the orchestrator spells an empty list.
				val = strings.Join(parts, ",")
				if val == "" {
					val = "none"
				}
			}
		}
		if !ok {
			missing = append(missing, "--"+s.flag)
			continue
		}
		args = append(args, "--"+s.flag, val)
	}
	return args, missing
}

// flagSnapshot extracts just the flag-reporting values from server_info, for
// before/after comparison.
func flagSnapshot(info map[string]any) map[string]any {
	out := make(map[string]any, len(daemonFlagSpecs))
	for _, s := range daemonFlagSpecs {
		out[s.key] = info[s.key]
	}
	return out
}

// replacer carries everything replaceDaemon touches outside itself, so unit
// tests can drive it with fakes and never need a real daemon.
type replacer struct {
	binary string
	socket string
	out    io.Writer

	// lock takes the exclusive advisory replacement lock; the returned func releases it.
	lock func() (func(), error)
	// fetch reads a fresh server_info from whatever daemon is listening.
	fetch func() (map[string]any, error)
	// readBuild returns the installed binary's vcs.revision and vcs.modified.
	readBuild func(path string) (rev string, modified bool, err error)
	// verifyPid confirms pid is the orchestrator daemon for this binary and socket,
	// and returns its working directory.
	verifyPid func(pid int) (cwd string, err error)
	term      func(pid int) error // SIGTERM only
	alive     func(pid int) bool
	// start launches the orchestrator binary with argv (including --listen) in dir.
	start func(argv []string, dir string) error

	waitExit time.Duration
	poll     time.Duration
}

// replaceMode selects when replaceDaemon acts.
type replaceMode int

const (
	replaceIfStale replaceMode = iota // only when the daemon's build differs
	replaceAlways                     // also restart a current daemon
)

// replaceResult describes what happened. Refused is a non-empty reason when a
// replacement was wanted but a safety check said no (nothing was changed).
type replaceResult struct {
	Replaced     bool
	Refused      string
	Before, Post map[string]any
}

// replaceDaemon is the guarded replacement. It never stops a busy daemon,
// never signals a pid it has not verified, never SIGKILLs, and always starts
// the replacement with the daemon's own flags. A returned error means the
// daemon may be in an unexpected state (stop timed out, verification failed);
// a Refused reason means nothing was touched.
func replaceDaemon(r *replacer, mode replaceMode) (replaceResult, error) {
	unlock, err := r.lock()
	if err != nil {
		return replaceResult{}, fmt.Errorf("take replace lock: %w", err)
	}
	defer unlock()

	// Read after taking the lock: a concurrent winner may already have replaced the daemon.
	info, err := r.fetch()
	if err != nil {
		return replaceResult{}, fmt.Errorf("read daemon server_info: %w", err)
	}
	res := replaceResult{Before: info}
	refuse := func(format string, a ...any) (replaceResult, error) {
		res.Refused = fmt.Sprintf(format, a...)
		fmt.Fprintf(r.out, "mcp-shim: warning: not replacing the daemon: %s\n", res.Refused)
		return res, nil
	}

	rev, modified, err := r.readBuild(r.binary)
	if err != nil {
		return refuse("cannot read build info of %s: %v", r.binary, err)
	}
	if modified {
		return refuse("installed binary %s was built from a modified tree (vcs.modified=true); its revision is not trustworthy", r.binary)
	}
	daemonCommit, _ := info["gpo_commit"].(string)
	if rev == "" || daemonCommit == "" {
		return refuse("revision unknown (installed %q, daemon %q)", rev, daemonCommit)
	}
	if daemonCommit == rev && mode == replaceIfStale {
		return res, nil // current: nothing to do
	}

	if reason := busyReason(info); reason != "" {
		return refuse("%s. Finish or cancel those tasks, then run `mcp-shim --restart-daemon` (or toggle the extension) to move onto the installed build", reason)
	}
	argv, missing := daemonArgs(info)
	if len(missing) > 0 {
		return refuse("daemon does not report %s (older daemon); stop it manually and restart", strings.Join(missing, ", "))
	}
	pidF, _ := info["pid"].(float64)
	pid := int(pidF)
	if pid <= 1 {
		return refuse("daemon does not report a usable pid (older daemon); stop it manually and restart")
	}
	cwd, err := r.verifyPid(pid)
	if err != nil {
		return refuse("pid %d failed verification: %v", pid, err)
	}

	// Re-check immediately before stopping: a task may have been admitted meanwhile.
	again, err := r.fetch()
	if err != nil {
		return res, fmt.Errorf("re-read daemon server_info before stop: %w", err)
	}
	if p, _ := again["pid"].(float64); int(p) != pid {
		return refuse("daemon changed (pid %d -> %v) while checking", pid, again["pid"])
	}
	if reason := busyReason(again); reason != "" {
		return refuse("%s (re-checked before stop). Finish or cancel those tasks, then run `mcp-shim --restart-daemon`", reason)
	}

	if err := r.term(pid); err != nil {
		return res, fmt.Errorf("SIGTERM daemon pid %d: %w", pid, err)
	}
	deadline := time.Now().Add(r.waitExit)
	for r.alive(pid) {
		if time.Now().After(deadline) {
			return res, fmt.Errorf("daemon pid %d still alive %s after SIGTERM; not escalating to SIGKILL — stop it manually", pid, r.waitExit)
		}
		time.Sleep(r.poll)
	}

	if err := r.start(append([]string{"--listen", r.socket}, argv...), cwd); err != nil {
		return res, fmt.Errorf("start replacement daemon: %w (old daemon pid %d is stopped)", err, pid)
	}
	post, err := r.fetch()
	if err != nil {
		return res, fmt.Errorf("replacement daemon not reachable: %w", err)
	}
	res.Post = post
	if got, _ := post["gpo_commit"].(string); got != rev {
		return res, fmt.Errorf("replacement daemon reports gpo_commit %q, installed revision is %q", got, rev)
	}
	if !reflect.DeepEqual(flagSnapshot(info), flagSnapshot(post)) {
		return res, fmt.Errorf("replacement daemon flags differ from the previous daemon: before %v, after %v", flagSnapshot(info), flagSnapshot(post))
	}
	res.Replaced = true
	return res, nil
}

// busyReason is "" only when server_info positively shows an idle daemon.
func busyReason(info map[string]any) string {
	q, qok := info["queued"].(float64)
	run, rok := info["running"].(float64)
	if !qok || !rok {
		return "daemon does not report queued/running counts"
	}
	if q != 0 || run != 0 {
		return fmt.Sprintf("daemon is busy (queued=%d, running=%d)", int(q), int(run))
	}
	return ""
}

// readInstalledBuild reads vcs.revision / vcs.modified from a Go binary.
func readInstalledBuild(path string) (rev string, modified bool, err error) {
	bi, err := buildinfo.ReadFile(path)
	if err != nil {
		return "", false, err
	}
	for _, s := range bi.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			modified = s.Value == "true"
		}
	}
	return rev, modified, nil
}

// matchesDaemon reports whether a process with this exe link and argv is the
// orchestrator daemon for binary serving socket. A binary replaced on disk
// shows its exe link with a " (deleted)" suffix, which is expected here.
func matchesDaemon(exe string, argv []string, binary, socket string) error {
	want, err := filepath.EvalSymlinks(binary)
	if err != nil {
		want = absPath(binary)
	}
	exe = strings.TrimSuffix(exe, " (deleted)")
	if exe != want && (len(argv) == 0 || absPath(argv[0]) != absPath(binary)) {
		return fmt.Errorf("exe %q / argv0 do not match orchestrator binary %q", exe, want)
	}
	for i := 0; i+1 < len(argv); i++ {
		if argv[i] == "--listen" && absPath(argv[i+1]) == absPath(socket) {
			return nil
		}
	}
	return fmt.Errorf("process is not serving --listen %s", socket)
}

// procVerify is the production verifyPid: it reads /proc/<pid>.
func procVerify(binary, socket string) func(int) (string, error) {
	return func(pid int) (string, error) {
		dir := filepath.Join("/proc", strconv.Itoa(pid))
		exe, err := os.Readlink(filepath.Join(dir, "exe"))
		if err != nil {
			return "", fmt.Errorf("process does not exist or is unreadable: %w", err)
		}
		raw, err := os.ReadFile(filepath.Join(dir, "cmdline"))
		if err != nil {
			return "", err
		}
		argv := strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
		if err := matchesDaemon(exe, argv, binary, socket); err != nil {
			return "", err
		}
		cwd, err := os.Readlink(filepath.Join(dir, "cwd"))
		if err != nil {
			return "", fmt.Errorf("cannot read daemon working directory: %w", err)
		}
		return cwd, nil
	}
}

// procAlive is false for a missing or zombie process.
func procAlive(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	stat, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return false
	}
	if i := strings.LastIndexByte(string(stat), ')'); i >= 0 && i+2 < len(stat) && stat[i+2] == 'Z' {
		return false
	}
	return true
}

// flockFile takes an exclusive advisory lock on path, blocking until held.
func flockFile(path string) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); f.Close() }, nil
}

// newProdReplacer wires replaceDaemon to the real socket, /proc and exec.
func newProdReplacer(socket, binary string, out io.Writer) *replacer {
	return &replacer{
		binary: binary, socket: socket, out: out,
		lock: func() (func(), error) { return flockFile(socket + ".replace.lock") },
		fetch: func() (map[string]any, error) {
			c, err := dialWithBackoff(socket, 5*time.Second)
			if err != nil {
				return nil, err
			}
			defer c.Close()
			return fetchServerInfo(c)
		},
		readBuild: readInstalledBuild,
		verifyPid: procVerify(binary, socket),
		term:      func(pid int) error { return syscall.Kill(pid, syscall.SIGTERM) },
		alive:     procAlive,
		start: func(argv []string, dir string) error {
			cmd := exec.Command(binary, argv...)
			cmd.Dir = dir
			cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
			return cmd.Start()
		},
		waitExit: 10 * time.Second,
		poll:     50 * time.Millisecond,
	}
}

// runRestartDaemon is the --restart-daemon one-shot. It exits non-zero (via
// the returned error) when a replacement was wanted but refused or failed.
func runRestartDaemon(r *replacer, ifStale bool, w io.Writer) error {
	mode := replaceAlways
	if ifStale {
		mode = replaceIfStale
	}
	res, err := replaceDaemon(r, mode)
	if err != nil {
		return err
	}
	if res.Refused != "" {
		return errors.New("daemon not restarted: " + res.Refused)
	}
	str := func(m map[string]any, k string) string { s, _ := m[k].(string); return s }
	if !res.Replaced {
		fmt.Fprintf(w, "daemon already current: gpo_commit %s, started %s\n", str(res.Before, "gpo_commit"), str(res.Before, "daemon_started_at"))
		return nil
	}
	fmt.Fprintf(w, "daemon restarted\n  before: gpo_commit %s, started %s\n  after:  gpo_commit %s, started %s\n",
		str(res.Before, "gpo_commit"), str(res.Before, "daemon_started_at"),
		str(res.Post, "gpo_commit"), str(res.Post, "daemon_started_at"))
	return nil
}
