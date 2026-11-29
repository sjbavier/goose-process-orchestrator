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
	rendered := "title: t\nprompt: do the thing\nsettings:\n  goose_provider: " + provider + "\n"
	if instructions != "" {
		rendered += "instructions: " + instructions + "\n"
	}
	root := t.TempDir()
	recipe := filepath.Join(root, "r.yaml")
	if err := os.WriteFile(recipe, []byte("prompt: x\nparameters:\n- key: p\n  input_type: string\n  requirement: required\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := t.TempDir()
	l, err := Config{Binary: fakeRenderGoose(t, rendered), RecipeRoot: root, MaxTurns: 3, InstructionsProviders: providers}.Build(Request{Recipe: recipe, RunDir: run, Parameters: map[string]string{"p": "v"}})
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
		if strings.Contains(strings.Join(l.Args, " "), "--params") {
			t.Fatalf("%s: derived recipe must not receive --params: %v", provider, l.Args)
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
