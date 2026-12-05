package goose

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	yaml "go.yaml.in/yaml/v3"
)

// Instruction delivery mechanisms recorded in Launch/task metadata. Empty means
// the feature is disabled (no providers configured), so nothing was checked.
const (
	InstructionsNative       = "native"        // provider not listed; Goose delivers instructions itself
	InstructionsNone         = "none"          // recipe has no instructions to deliver
	InstructionsPromptPrefix = "prompt-prefix" // instructions folded into the prompt of a derived recipe
	derivedRecipeName        = "recipe.rendered.yaml"
	renderTimeout            = 30 * time.Second
)

// DefaultInstructionsProviders are the providers verified (Goose 1.60.2) to
// drop a recipe's `instructions` field, and also `--system`, so the only
// working channel is the prompt.
var DefaultInstructionsProviders = []string{"claude-acp", "codex-acp"}

// foldInstructions renders the recipe with the request's parameters (the same
// substitution the worker would get), and when its provider is listed, writes
// a derived recipe into runDir whose prompt carries the instructions. It
// returns the recipe path to run and the mechanism. The caller still passes the
// request's params to goose (the derived recipe declares none, which goose
// tolerates), so wrappers such as goose-sandboxed can read repo_root. The original recipe is never modified.
func (c Config) foldInstructions(recipe, runDir, childDir string, params map[string]string) (path, mechanism string, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), renderTimeout)
	defer cancel()
	args := append([]string{"run", "--recipe", recipe, "--render-recipe"}, parameterArgs(params)...)
	cmd := exec.CommandContext(ctx, c.Binary, args...)
	cmd.Dir = childDir
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", "", fmt.Errorf("%w: render recipe: %v: %s", ErrRecipeSchema, err, strings.TrimSpace(stderr.String()))
	}
	var doc map[string]any
	if err := yaml.Unmarshal(stdout.Bytes(), &doc); err != nil {
		return "", "", fmt.Errorf("%w: parse rendered recipe: %v", ErrRecipeSchema, err)
	}
	instructions, _ := doc["instructions"].(string)
	if strings.TrimSpace(instructions) == "" {
		return recipe, InstructionsNone, nil
	}
	provider := os.Getenv("GOOSE_PROVIDER")
	if settings, ok := doc["settings"].(map[string]any); ok {
		if p, ok := settings["goose_provider"].(string); ok && p != "" {
			provider = p
		}
	}
	// An unresolved provider is folded only on explicit opt-in; a resolved one
	// is always matched against the list.
	if !(provider == "" && c.InstructionsFoldUnpinned) && !contains(c.InstructionsProviders, provider) {
		return recipe, InstructionsNative, nil
	}
	prompt, _ := doc["prompt"].(string)
	delete(doc, "instructions")
	// The rendered recipe is fully substituted; keeping its parameter
	// declarations would make Goose demand values the derived file no longer needs.
	delete(doc, "parameters")
	doc["prompt"] = "Follow these instructions for this entire task:\n\n" + strings.TrimSpace(instructions) + "\n\n---\n\n" + prompt
	out, err := yaml.Marshal(doc)
	if err != nil {
		return "", "", err
	}
	path = filepath.Join(runDir, derivedRecipeName)
	if err := os.WriteFile(path, out, 0o600); err != nil {
		return "", "", err
	}
	return path, InstructionsPromptPrefix, nil
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
