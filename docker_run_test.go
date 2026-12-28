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
	for _, tool := range []string{"bash", "yq"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is unavailable", tool)
		}
	}

	users := registrationUsers(t, "", "example.org")
	if !users.MatchString("@inline_123:example.org") {
		t.Errorf("%s did not match @inline_123:example.org", users)
	}
	for _, id := range []string{"@inline_123:exampleXorg", "@inline_123:example.org.uk", "x@inline_123:example.org"} {
		if users.MatchString(id) {
			t.Errorf("%s unexpectedly matched %s", users, id)
		}
	}

	users = registrationUsers(t, "inline+{{.}}", "example.org")
	if !users.MatchString("@inline+alice:example.org") {
		t.Errorf("%s did not match @inline+alice:example.org", users)
	}
	if users.MatchString("@inlinealice:example.org") {
		t.Errorf("%s unexpectedly matched @inlinealice:example.org", users)
	}

	for _, tpl := range []string{"inline_{{ . }}", "inline_{{- . -}}"} {
		if users = registrationUsers(t, tpl, "example.org"); !users.MatchString("@inline_123:example.org") {
			t.Errorf("%s did not match @inline_123:example.org", users)
		}
	}
	if users = registrationUsers(t, "", "{{.}}"); users.MatchString("@inline_123:example.org") {
		t.Errorf("%s unexpectedly matched @inline_123:example.org", users)
	}
}

func registrationUsers(t *testing.T, usernameTemplate, domain string) *regexp.Regexp {
	t.Helper()
	dir := t.TempDir()
	config := `homeserver:
  domain: ` + strconv.Quote(domain) + `
appservice:
  address: http://bridge:29342
  as_token: test-as
  hs_token: test-hs
`
	if usernameTemplate != "" {
		config += "  username_template: " + strconv.Quote(usernameTemplate) + "\n"
	}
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
	return regexp.MustCompile(strings.TrimSpace(string(out)))
}
