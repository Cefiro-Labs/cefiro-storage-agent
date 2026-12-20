package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// agent/VERSION is the number of the agent's releases. Pin its shape: a bare
// semver MAJOR.MINOR.PATCH, no leading "v", no suffix.
// "1.0" or "v1.0.0" would ship a version string the UI shows verbatim and that
// no longer sorts as semver.
func TestVersionFileIsBareSemver(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "VERSION"))
	if err != nil {
		t.Fatalf("reading agent/VERSION: %v", err)
	}
	got := strings.TrimSpace(string(raw))
	if !regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+$`).MatchString(got) {
		t.Errorf("VERSION = %q, want bare semver MAJOR.MINOR.PATCH", got)
	}
}
