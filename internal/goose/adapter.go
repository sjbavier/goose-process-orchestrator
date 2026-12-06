// Package goose converts validated local requests into the C00-compatible CLI form.
package goose

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var ErrUnsafeRecipe = errors.New("recipe is outside the allowlisted root")

type Launch struct {
	Binary string
	Args   []string
	Dir    string
	// Env holds child environment overrides in "KEY=VALUE" form.
	Env []string
	// RecipeSHA256 is the hex SHA-256 of the recipe bytes at launch build time.
	RecipeSHA256 string
	// InstructionsMechanism records how the recipe's instructions reach the
	// worker: "", "native", "none" or "prompt-prefix" (see instructions.go).
	InstructionsMechanism string
}
type Config struct {
	Binary, RecipeRoot string
	MaxTurns           int
	// MaxTurnsCeiling caps the effective MaxTurns (server default or a
	// request's own override) regardless of what a client requests. Zero
	// means no ceiling is enforced.
	MaxTurnsCeiling int
	// ExtensionBinary and MailboxSocket, when both non-empty, make Build
	// attach the mailbox extension via --with-extension for any request that
	// carries a MailboxToken. Either left empty keeps today's argv
	// byte-identical regardless of what a request carries (Selection 1, A-A).
	ExtensionBinary string
	MailboxSocket   string
	// Workdir, when non-empty, overrides the spawned process's working
	// directory, which otherwise defaults to the task's own isolated run
	// directory (RunDir). This only affects cwd: stdout/stderr capture paths
	// come from Artifacts.Create and are already absolute, so they are
	// unaffected either way. Empty (the common case) keeps today's exact
	// behavior.
	Workdir string
	// InstructionsProviders lists providers (goose_provider) that drop a
	// recipe's instructions; for these Build folds them into the prompt.
	// Empty disables the feature and keeps argv unchanged.
	InstructionsProviders []string
	// InstructionsFoldUnpinned also folds instructions when no provider
	// resolves (no recipe goose_provider and no GOOSE_PROVIDER). Default false.
	InstructionsFoldUnpinned bool
}
type Request struct {
	Recipe         string
	Parameters     map[string]string
	FileParameters map[string]string
	RunDir         string
	// MaxTurns overrides Config.MaxTurns for this one request when positive.
	// Zero (the common case) means "use the server-wide default."
	MaxTurns int
	// MailboxToken, when non-empty alongside Config.ExtensionBinary and
	// Config.MailboxSocket, attaches the mailbox extension and forwards the
	// token via the spawned process's environment.
	MailboxToken string
	// ExpectRecipeSHA256, when non-empty, makes Build fail with
	// ErrRecipeHashMismatch unless the resolved recipe hashes to it.
	ExpectRecipeSHA256 string
}

// Build uses an argument array. C00 proved that --path cannot be combined with
// --name/--no-session, so the isolated run directory is the child cwd instead.
func (c Config) Build(r Request) (Launch, error) {
	// Shape validation runs before any path resolution or stat, so a malformed
	// request cannot even probe the filesystem.
	if err := ValidateParameterShape(r.Parameters); err != nil {
		return Launch{}, err
	}
	// Uploaded contents must be materialized by Runner.Start. Build accepts
	// only ordinary scalar/path values so raw content can never be ignored or
	// accidentally forwarded by a direct caller.
	if len(r.FileParameters) > 0 {
		return Launch{}, fmt.Errorf("%w: file parameters must be materialized before launch construction", ErrInvalidParameters)
	}
	if c.Binary == "" {
		c.Binary = "goose"
	}
	if r.MaxTurns > 0 {
		c.MaxTurns = r.MaxTurns
	}
	if c.MaxTurns < 1 {
		c.MaxTurns = 1
	}
	if c.MaxTurnsCeiling > 0 && c.MaxTurns > c.MaxTurnsCeiling {
		c.MaxTurns = c.MaxTurnsCeiling
	}
	if r.RunDir == "" {
		return Launch{}, errors.New("run directory is required")
	}
	recipe, err := approvedFile(c.RecipeRoot, r.Recipe)
	if err != nil {
		return Launch{}, err
	}
	recipeSHA, err := hashFile(recipe)
	if err != nil {
		return Launch{}, err
	}
	if r.ExpectRecipeSHA256 != "" && !strings.EqualFold(r.ExpectRecipeSHA256, recipeSHA) {
		return Launch{}, fmt.Errorf("%w: expected %s, recipe is %s", ErrRecipeHashMismatch, r.ExpectRecipeSHA256, recipeSHA)
	}
	// Declaration-aware validation needs the resolved allowlisted path, so it
	// runs here — still before any process starts. Shape validation above
	// already rejected malformed input without touching the filesystem.
	if len(r.Parameters) > 0 {
		if err := validateDeclaredParameters(recipe, r.Parameters); err != nil {
			return Launch{}, err
		}
	}
	runDir, err := filepath.Abs(r.RunDir)
	if err != nil {
		return Launch{}, err
	}
	info, err := os.Stat(runDir)
	if err != nil || !info.IsDir() {
		return Launch{}, errors.New("run directory is not a directory")
	}
	childDir := runDir
	if c.Workdir != "" {
		workdir, err := filepath.Abs(c.Workdir)
		if err != nil {
			return Launch{}, err
		}
		info, err := os.Stat(workdir)
		if err != nil || !info.IsDir() {
			return Launch{}, errors.New("workdir is not a directory")
		}
		childDir = workdir
	}
	runRecipe, mechanism := recipe, ""
	if len(c.InstructionsProviders) > 0 || c.InstructionsFoldUnpinned {
		if runRecipe, mechanism, err = c.foldInstructions(recipe, runDir, childDir, r.Parameters); err != nil {
			return Launch{}, err
		}
	}
	args := []string{"run", "--recipe", runRecipe, "--no-session", "--max-turns", fmt.Sprint(c.MaxTurns), "--quiet", "--output-format", "stream-json"}
	args = append(args, parameterArgs(r.Parameters)...)
	// An interactive approval mode aborts tool calls in headless workers.
	launch := Launch{Binary: c.Binary, Dir: childDir, Args: args, Env: []string{"GOOSE_MODE=auto"}, RecipeSHA256: recipeSHA, InstructionsMechanism: mechanism}
	launch.Env = append(launch.Env, gitIdentityEnv()...)
	// Attach the mailbox and forward its token only when fully configured.
	if c.ExtensionBinary != "" && c.MailboxSocket != "" && r.MailboxToken != "" {
		launch.Args = append(launch.Args, "--with-extension", fmt.Sprintf("mailbox:%s --socket %s", c.ExtensionBinary, c.MailboxSocket))
		launch.Env = append(launch.Env, "MAILBOX_TOKEN="+r.MailboxToken)
	}
	return launch, nil
}
func approvedFile(root, candidate string) (string, error) {
	if root == "" || candidate == "" {
		return "", ErrUnsafeRecipe
	}
	// Absolute first: EvalSymlinks preserves relativity, and a relative
	// result here would later be resolved against goose run's cwd (the
	// task's isolated run directory), not this process's cwd — breaking
	// every relative --recipe-root/recipe combination at spawn time.
	root, err := filepath.Abs(root)
	if err != nil {
		return "", ErrUnsafeRecipe
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return "", ErrUnsafeRecipe
	}
	if !filepath.IsAbs(candidate) {
		candidate = filepath.Join(root, candidate)
	}
	candidate, err = filepath.Abs(candidate)
	if err != nil {
		return "", ErrUnsafeRecipe
	}
	candidate, err = filepath.EvalSymlinks(candidate)
	if err != nil {
		return "", ErrUnsafeRecipe
	}
	rel, err := filepath.Rel(root, candidate)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", ErrUnsafeRecipe
	}
	info, err := os.Stat(candidate)
	if err != nil || !info.Mode().IsRegular() {
		return "", ErrUnsafeRecipe
	}
	return candidate, nil
}

// ParseSummary intentionally makes no schema claim: raw stream evidence is
// retained verbatim and callers may present only this conservative count.
func ParseSummary(raw []byte) string { return fmt.Sprintf("raw stream bytes retained: %d", len(raw)) }
