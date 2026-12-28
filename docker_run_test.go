package matrixinline_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestDockerRegistrationFromConfig(t *testing.T) {
	dir := t.TempDir()
	const config = `homeserver:
  domain: example.org
appservice:
  address: http://bridge:29342
  as_token: test-as
  hs_token: test-hs
`
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "bash", "docker-run.sh")
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "DATA_DIR=" + dir,
		"PUID=" + strconv.Itoa(os.Getuid()), "PGID=" + strconv.Itoa(os.Getgid()),
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("docker-run.sh: %v: %s", err, out)
	}

	read := exec.CommandContext(t.Context(), "yq", "-r", ".namespaces.users[0].regex", filepath.Join(dir, "registration.yaml"))
	read.Env = cmd.Env
	out, err := read.Output()
	if err != nil {
		t.Fatal(err)
	}
	users := regexp.MustCompile(strings.TrimSpace(string(out)))
	if !users.MatchString("@inline_123:example.org") {
		t.Errorf("%s did not match @inline_123:example.org", users)
	}
	for _, id := range []string{"@inline_123:exampleXorg", "@inline_123:example.org.uk", "x@inline_123:example.org"} {
		if users.MatchString(id) {
			t.Errorf("%s unexpectedly matched %s", users, id)
		}
	}
}
