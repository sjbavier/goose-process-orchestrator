package goose

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"time"
)

// gitIdentityLookup returns the operator's global git user.name/user.email.
// It is a variable so tests stay hermetic.
var gitIdentityLookup = readGlobalGitIdentity

func readGlobalGitIdentity() (name, email string) {
	return globalGitConfig("user.name"), globalGitConfig("user.email")
}

func globalGitConfig(key string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "git", "config", "--global", "--get", key).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// gitIdentityEnv returns GIT_AUTHOR_*/GIT_COMMITTER_* overrides so sandboxed
// workers that cannot read ~/.gitconfig can still commit. Empty when the
// identity is unresolved, unsafe, or the operator already set these variables.
func gitIdentityEnv() []string {
	name, email := gitIdentityLookup()
	if name == "" || email == "" || strings.ContainsAny(name+email, "\x00\r\n") {
		return nil
	}
	var env []string
	for _, kv := range [][2]string{{"GIT_AUTHOR_NAME", name}, {"GIT_AUTHOR_EMAIL", email}, {"GIT_COMMITTER_NAME", name}, {"GIT_COMMITTER_EMAIL", email}} {
		if os.Getenv(kv[0]) != "" {
			continue
		}
		env = append(env, kv[0]+"="+kv[1])
	}
	return env
}
