package goose

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestMain(m *testing.M) {
	gitIdentityLookup = func() (string, string) { return "", "" }
	os.Exit(m.Run())
}

func withIdentity(t *testing.T, name, email string) {
	t.Helper()
	old := gitIdentityLookup
	gitIdentityLookup = func() (string, string) { return name, email }
	t.Cleanup(func() { gitIdentityLookup = old })
}

func TestIdentityEnvResolved(t *testing.T) {
	for _, k := range []string{"GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL", "GIT_COMMITTER_NAME", "GIT_COMMITTER_EMAIL"} {
		t.Setenv(k, "")
	}
	withIdentity(t, "A B", "a@b.c")
	want := []string{"GIT_AUTHOR_NAME=A B", "GIT_AUTHOR_EMAIL=a@b.c", "GIT_COMMITTER_NAME=A B", "GIT_COMMITTER_EMAIL=a@b.c"}
	if got := gitIdentityEnv(); !slices.Equal(got, want) {
		t.Fatalf("got %#v want %#v", got, want)
	}
}

func TestIdentityEnvSkips(t *testing.T) {
	withIdentity(t, "", "a@b.c")
	if got := gitIdentityEnv(); got != nil {
		t.Fatalf("missing name: %#v", got)
	}
	withIdentity(t, "A\nB", "a@b.c")
	if got := gitIdentityEnv(); got != nil {
		t.Fatalf("newline: %#v", got)
	}
	withIdentity(t, "A", "a@b.c")
	t.Setenv("GIT_AUTHOR_NAME", "preset")
	got := gitIdentityEnv()
	if slices.Contains(got, "GIT_AUTHOR_NAME=A") || len(got) != 3 {
		t.Fatalf("preset not respected: %#v", got)
	}
}

func TestBuildIncludesIdentityEnv(t *testing.T) {
	for _, k := range []string{"GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL", "GIT_COMMITTER_NAME", "GIT_COMMITTER_EMAIL"} {
		t.Setenv(k, "")
	}
	withIdentity(t, "A", "a@b.c")
	root := t.TempDir()
	recipe := filepath.Join(root, "safe.yaml")
	if err := os.WriteFile(recipe, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := (Config{RecipeRoot: root, MaxTurns: 5}).Build(Request{Recipe: recipe, RunDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"GOOSE_MODE=auto", "GIT_AUTHOR_NAME=A", "GIT_AUTHOR_EMAIL=a@b.c", "GIT_COMMITTER_NAME=A", "GIT_COMMITTER_EMAIL=a@b.c"}
	if !slices.Equal(l.Env, want) {
		t.Fatalf("got %#v want %#v", l.Env, want)
	}
}
