package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setTestCredentials sets the two required variables for one test.
func setTestCredentials(t *testing.T) {
	t.Helper()
	t.Setenv("AGENT_API_CLIENT_ID", "id")
	t.Setenv("AGENT_API_CLIENT_SECRET", "secret")
}

// Spec: docs/specs/agent-connection.md, Lifecycle 1 and criterion 6. The
// defaults and the AGENT_* variables are the whole configuration: a
// config.development.yaml in the working directory, which no image, chart or
// manifest provides, is not read, and a malformed one cannot stop startup.
func TestConfigFileInWorkingDirectoryIsNotRead(t *testing.T) {
	for name, content := range map[string]string{
		"valid":     "log_level: DEBUG\napi:\n  host: file-host\n",
		"malformed": "log_level: [unclosed\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "config.development.yaml"), []byte(content), 0o600))
			t.Chdir(dir)
			setTestCredentials(t)

			cfg, err := LoadConfig()
			require.NoError(t, err)
			assert.Equal(t, "INFO", cfg.LogLevel, "the default, not the file's value")
			assert.Equal(t, "localhost", cfg.API.Host, "the default, not the file's value")
		})
	}
}
