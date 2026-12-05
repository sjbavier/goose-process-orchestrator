package goose

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeRenderGoose prints the given YAML for --render-recipe, standing in for
// `goose run --render-recipe` so no live model or provider is needed.
func fakeRenderGoose(t *testing.T, rendered string) string {
	t.Helper()
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "rendered.yaml")
	if err := os.WriteFile(yamlPath, []byte(rendered), 0o600); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "goose")
	script := "#!/bin/sh\nfor a in \"$@\"; do [ \"$a\" = --render-recipe ] && exec cat " + yamlPath + "; done\nexit 1\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

func buildWithRender(t *testing.T, provider, instructions string, providers []string) (Launch, string) {
	t.Helper()
	return buildWithRenderFold(t, provider, instructions, providers, false)
}

// buildWithRenderFold is buildWithRender with the fold-unpinned opt-in. An empty
// provider leaves the recipe unpinned; GOOSE_PROVIDER is cleared so it stays so.
func buildWithRenderFold(t *testing.T, provider, instructions string, providers []string, foldUnpinned bool) (Launch, string) {
	t.Helper()
	t.Setenv("GOOSE_PROVIDER", "")
	rendered := "title: t\nprompt: do the thing\n"
	if provider != "" {
		rendered += "settings:\n  goose_provider: " + provider + "\n"
	}
	if instructions != "" {
		rendered += "instructions: " + instructions + "\n"
	}
	root := t.TempDir()
	recipe := filepath.Join(root, "r.yaml")
	if err := os.WriteFile(recipe, []byte("prompt: x\nparameters:\n- key: p\n  input_type: string\n  requirement: required\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := t.TempDir()
	l, err := Config{Binary: fakeRenderGoose(t, rendered), RecipeRoot: root, MaxTurns: 3, InstructionsProviders: providers, InstructionsFoldUnpinned: foldUnpinned}.Build(Request{Recipe: recipe, RunDir: run, Parameters: map[string]string{"p": "v"}})
	if err != nil {
		t.Fatal(err)
	}
	return l, run
}

func TestInstructionsFoldedForListedProviders(t *testing.T) {
	for _, provider := range DefaultInstructionsProviders {
		l, run := buildWithRender(t, provider, "ZEBRA-RULE", DefaultInstructionsProviders)
		if l.InstructionsMechanism != InstructionsPromptPrefix {
			t.Fatalf("%s: mechanism = %q", provider, l.InstructionsMechanism)
		}
		derived := filepath.Join(run, derivedRecipeName)
		if l.Args[2] != derived {
			t.Fatalf("%s: --recipe = %q, want derived %q", provider, l.Args[2], derived)
		}
		if !strings.Contains(strings.Join(l.Args, " "), "--params p=v") {
			t.Fatalf("%s: derived recipe must still receive --params: %v", provider, l.Args)
		}
		data, _ := os.ReadFile(derived)
		if !strings.Contains(string(data), "ZEBRA-RULE") || !strings.Contains(string(data), "do the thing") || strings.Contains(string(data), "\ninstructions:") {
			t.Fatalf("%s: derived recipe wrong:\n%s", provider, data)
		}
	}
}

func TestInstructionsNotFoldedForOtherProviders(t *testing.T) {
	l, run := buildWithRender(t, "openai", "ZEBRA-RULE", DefaultInstructionsProviders)
	if l.InstructionsMechanism != InstructionsNative || !strings.Contains(strings.Join(l.Args, " "), "--params p=v") {
		t.Fatalf("mechanism=%q args=%v", l.InstructionsMechanism, l.Args)
	}
	if _, err := os.Stat(filepath.Join(run, derivedRecipeName)); err == nil {
		t.Fatal("derived recipe written for an unlisted provider")
	}
}

func TestInstructionsNoneAndDisabled(t *testing.T) {
	if l, _ := buildWithRender(t, "claude-acp", "", DefaultInstructionsProviders); l.InstructionsMechanism != InstructionsNone {
		t.Fatalf("mechanism = %q", l.InstructionsMechanism)
	}
	if l, _ := buildWithRender(t, "claude-acp", "ZEBRA-RULE", nil); l.InstructionsMechanism != "" {
		t.Fatalf("disabled mechanism = %q", l.InstructionsMechanism)
	}
}

func TestInstructionsFoldUnpinned(t *testing.T) {
	if (Config{}).InstructionsFoldUnpinned {
		t.Fatal("fold-unpinned must default to false")
	}
	// flag off + unpinned -> native, no derived recipe
	l, run := buildWithRenderFold(t, "", "ZEBRA-RULE", DefaultInstructionsProviders, false)
	if l.InstructionsMechanism != InstructionsNative {
		t.Fatalf("off: mechanism = %q", l.InstructionsMechanism)
	}
	if _, err := os.Stat(filepath.Join(run, derivedRecipeName)); err == nil {
		t.Fatal("off: derived recipe written")
	}
	// flag on + unpinned + instructions -> folded
	l, run = buildWithRenderFold(t, "", "ZEBRA-RULE", DefaultInstructionsProviders, true)
	if l.InstructionsMechanism != InstructionsPromptPrefix {
		t.Fatalf("on: mechanism = %q", l.InstructionsMechanism)
	}
	derived := filepath.Join(run, derivedRecipeName)
	data, err := os.ReadFile(derived)
	if err != nil {
		t.Fatal(err)
	}
	got := string(data)
	if l.Args[2] != derived || !strings.Contains(strings.Join(l.Args, " "), "--params p=v") ||
		!strings.Contains(got, "ZEBRA-RULE") || !strings.Contains(got, "do the thing") ||
		strings.Contains(got, "\ninstructions:") || strings.Contains(got, "parameters:") ||
		strings.Index(got, "ZEBRA-RULE") > strings.Index(got, "do the thing") {
		t.Fatalf("on: derived recipe wrong (args %v):\n%s", l.Args, got)
	}
	// flag on + unpinned + no instructions -> none
	if l, _ := buildWithRenderFold(t, "", "", DefaultInstructionsProviders, true); l.InstructionsMechanism != InstructionsNone {
		t.Fatalf("no instructions: mechanism = %q", l.InstructionsMechanism)
	}
	// flag on + pinned non-listed provider -> native
	if l, _ := buildWithRenderFold(t, "openai", "ZEBRA-RULE", DefaultInstructionsProviders, true); l.InstructionsMechanism != InstructionsNative {
		t.Fatalf("pinned non-listed: mechanism = %q", l.InstructionsMechanism)
	}
	// flag on + listed provider -> folded
	if l, _ := buildWithRenderFold(t, "claude-acp", "ZEBRA-RULE", DefaultInstructionsProviders, true); l.InstructionsMechanism != InstructionsPromptPrefix {
		t.Fatalf("listed: mechanism = %q", l.InstructionsMechanism)
	}
	// flag on with --instructions-providers none still folds unpinned only
	if l, _ := buildWithRenderFold(t, "", "ZEBRA-RULE", nil, true); l.InstructionsMechanism != InstructionsPromptPrefix {
		t.Fatalf("providers none: mechanism = %q", l.InstructionsMechanism)
	}
}

func TestFoldPathKeepsParams(t *testing.T) {
	t.Setenv("GOOSE_PROVIDER", "")
	root := t.TempDir()
	recipe := filepath.Join(root, "r.yaml")
	if err := os.WriteFile(recipe, []byte("prompt: x\nparameters:\n- key: feature_slug\n  input_type: string\n  requirement: optional\n  default: d\n- key: repo_root\n  input_type: string\n  requirement: optional\n  default: d\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	build := func(rendered string, providers []string, params map[string]string) Launch {
		t.Helper()
		l, err := Config{Binary: fakeRenderGoose(t, rendered), RecipeRoot: root, MaxTurns: 3, InstructionsProviders: providers}.Build(Request{Recipe: recipe, RunDir: t.TempDir(), Parameters: params})
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	params := map[string]string{"feature_slug": "f", "repo_root": "/r"}
	want := []string{"--params", "feature_slug=f", "--params", "repo_root=/r"}
	fold := "title: t\nprompt: p\ninstructions: I\nsettings:\n  goose_provider: claude-acp\n"
	native := "title: t\nprompt: p\ninstructions: I\nsettings:\n  goose_provider: openai\n"

	l := build(fold, DefaultInstructionsProviders, params)
	if l.InstructionsMechanism != InstructionsPromptPrefix || filepath.Base(l.Args[2]) != derivedRecipeName {
		t.Fatalf("fold: %v", l.Args)
	}
	if got := strings.Join(l.Args[9:], " "); got != strings.Join(want, " ") {
		t.Fatalf("fold params = %q", got)
	}
	n := build(native, DefaultInstructionsProviders, params)
	if n.InstructionsMechanism != InstructionsNative || strings.Join(n.Args[9:], " ") != strings.Join(want, " ") || n.Args[2] != recipe {
		t.Fatalf("native: %v", n.Args)
	}
	if l := build(fold, DefaultInstructionsProviders, nil); strings.Contains(strings.Join(l.Args, " "), "--params") {
		t.Fatalf("no params: %v", l.Args)
	}
}
