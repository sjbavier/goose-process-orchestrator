package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// flagCheckTimeout bounds the extra server_info round trip. The check only
// diagnoses; it must never hold up a shim for long.
const flagCheckTimeout = 3 * time.Second

// fetchServerInfo asks the daemon behind conn for server_info over its own
// short-lived MCP session, leaving the relayed connection untouched. The
// result is a generic map so a field an older daemon does not report is
// detectable as absent rather than read as a zero value.
func fetchServerInfo(conn net.Conn) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), flagCheckTimeout)
	defer cancel()
	client := mcp.NewClient(&mcp.Implementation{Name: "mcp-shim-flagcheck", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.IOTransport{Reader: conn, Writer: conn}, nil)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "server_info", Arguments: map[string]any{}})
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(res.StructuredContent)
	if err != nil {
		return nil, err
	}
	var info map[string]any
	if err := json.Unmarshal(raw, &info); err != nil || info == nil {
		return nil, fmt.Errorf("server_info returned no structured content")
	}
	return info, nil
}

// flagDiff is one flag whose value in this shim differs from the daemon's.
type flagDiff struct{ flag, shim, daemon string }

func (d flagDiff) String() string {
	return fmt.Sprintf("--%s: shim has %s, running daemon has %s", d.flag, d.shim, d.daemon)
}

// compareFlags compares this shim's forwarded flags with a daemon's
// server_info. unverified lists flags the daemon does not report (an older
// daemon); they are neither matches nor mismatches.
func (f orchestratorFlags) compareFlags(info map[string]any) (diffs []flagDiff, unverified []string) {
	mailbox := f.mailboxExtensionBinary != "" || info["mailbox_enabled"] == true
	check := func(flagName, key, shim string, daemon func(any) (string, bool)) {
		v, present := info[key]
		if !present {
			unverified = append(unverified, "--"+flagName)
			return
		}
		got, ok := daemon(v)
		if !ok {
			unverified = append(unverified, "--"+flagName)
			return
		}
		if got != shim {
			diffs = append(diffs, flagDiff{flagName, quote(shim), quote(got)})
		}
	}
	str := func(v any) (string, bool) { s, ok := v.(string); return s, ok }
	path := func(v any) (string, bool) {
		s, ok := v.(string)
		return absPath(s), ok
	}
	num := func(v any) (string, bool) {
		n, ok := v.(float64)
		return strconv.FormatInt(int64(n), 10), ok
	}
	boolean := func(v any) (string, bool) { b, ok := v.(bool); return strconv.FormatBool(b), ok }
	list := func(v any) (string, bool) {
		items, ok := v.([]any)
		out := make([]string, 0, len(items))
		for _, it := range items {
			s, _ := it.(string)
			out = append(out, s)
		}
		return normalizeProviders(strings.Join(out, ",")), ok
	}

	check("db", "db_path", absPath(f.dbPath), path)
	check("recipe-root", "recipe_root", absPath(f.recipeRoot), path)
	check("goose-binary", "goose_binary", f.gooseBinary, str)
	check("runs-dir", "runs_dir", absPath(f.runsDir), path)
	check("max-concurrent", "max_concurrent", strconv.Itoa(f.maxConcurrent), num)
	check("max-turns", "max_turns", strconv.Itoa(f.maxTurns), num)
	check("max-turns-ceiling", "max_turns_ceiling", strconv.Itoa(f.maxTurnsCeiling), num)
	check("timeout-ceiling-seconds", "timeout_ceiling_seconds", strconv.Itoa(f.timeoutCeilingSeconds), num)
	check("runs-max-age", "runs_max_age", f.runsMaxAge.String(), str)
	check("runs-max-count", "runs_max_count", strconv.Itoa(f.runsMaxCount), num)
	check("runs-sweep-interval", "runs_sweep_interval", f.runsSweepInterval.String(), str)
	check("workdir", "workdir", absPath(f.workdir), path)
	check("output-limit", "output_limit", strconv.FormatInt(f.outputLimit, 10), num)
	check("instructions-providers", "instructions_providers", normalizeProviders(f.instructionsProviders), list)
	check("instructions-fold-unpinned", "instructions_fold_unpinned", strconv.FormatBool(f.instructionsFoldUnpinned), boolean)
	check("mailbox-extension-binary", "mailbox_extension_binary", absPath(f.mailboxExtensionBinary), path)
	if mailbox { // the socket is unused, so a difference is harmless, while the mailbox is off
		check("mailbox-socket", "mailbox_socket", absPath(f.mailboxSocket), path)
	}
	sort.Strings(unverified)
	return diffs, unverified
}

func quote(s string) string { return strconv.Quote(s) }

// absPath makes a path-valued flag comparable: relative paths resolve
// against this process's working directory, the empty string stays empty.
func absPath(p string) string {
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		return abs
	}
	return filepath.Clean(p)
}

// normalizeProviders mirrors cmd/orchestrator's parseProviders ("none" and
// blanks are dropped) and returns a canonical comma-joined form.
func normalizeProviders(list string) string {
	var out []string
	for _, p := range strings.Split(list, ",") {
		if p = strings.TrimSpace(p); p != "" && p != "none" {
			out = append(out, p)
		}
	}
	return strings.Join(out, ",")
}

// reportFlagCheck asks the daemon behind conn for its flags and writes one
// warning line per differing flag to w. It returns an error only when strict
// is set and the flags differ or could not be checked; otherwise it never
// fails the shim, since the check is diagnostic.
func reportFlagCheck(conn net.Conn, f orchestratorFlags, strict bool, w io.Writer) error {
	info, err := fetchServerInfo(conn)
	if err != nil {
		fmt.Fprintf(w, "mcp-shim: warning: could not read server_info to compare flags: %v\n", err)
		if strict {
			return fmt.Errorf("--require-flags-match: cannot verify the running daemon's flags: %w", err)
		}
		return nil
	}
	diffs, unverified := f.compareFlags(info)
	if len(unverified) > 0 {
		fmt.Fprintf(w, "mcp-shim: note: running daemon does not report %s; not compared\n", strings.Join(unverified, ", "))
	}
	if len(diffs) == 0 {
		return nil
	}
	fmt.Fprintf(w, "mcp-shim: warning: flags differ from the already-running daemon, whose values apply (this shim's are ignored):\n")
	for _, d := range diffs {
		fmt.Fprintf(w, "mcp-shim:   %s\n", d)
	}
	if strict {
		return fmt.Errorf("--require-flags-match: %d flag(s) differ from the running daemon", len(diffs))
	}
	return nil
}
