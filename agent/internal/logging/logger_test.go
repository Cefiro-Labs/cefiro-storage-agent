package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// records decodes every JSON line New wrote to buf.
func records(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record), line)
		out = append(out, record)
	}
	return out
}

// Every record carries the base attributes, bound to the logger New returns
// (the one the agent hands to slog.SetDefault). The process environment adds
// none: ENVIRONMENT and ENV, which nothing sets and a base image may, are not
// read.
func TestNewBindsBaseAttributesToEveryRecord(t *testing.T) {
	t.Setenv("ENVIRONMENT", "production")
	t.Setenv("ENV", "staging")
	var buf bytes.Buffer
	logger := New(&buf, "INFO", "test-service", "1.0.0")
	logger.Info("one")
	Component(logger, "kube").Warn("two")

	got := records(t, &buf)
	require.Len(t, got, 2)
	for _, record := range got {
		assert.Equal(t, "test-service", record["service"])
		assert.Equal(t, "1.0.0", record["version"])
		assert.NotContains(t, record, "environment")
		assert.Contains(t, record, "timestamp")
	}
	assert.Equal(t, "kube", got[1]["component"])
}

// Each level filters the records below it; an unknown level, which the
// configuration refuses at startup, logs at INFO.
func TestNewFiltersRecordsBelowItsLevel(t *testing.T) {
	for _, tc := range []struct {
		level string
		want  []string
	}{
		{"DEBUG", []string{"DEBUG", "INFO", "WARN", "ERROR"}},
		{"info", []string{"INFO", "WARN", "ERROR"}},
		{"Warn", []string{"WARN", "ERROR"}},
		{"ERROR", []string{"ERROR"}},
		{"TRACE", []string{"INFO", "WARN", "ERROR"}},
	} {
		t.Run(tc.level, func(t *testing.T) {
			var buf bytes.Buffer
			logger := New(&buf, tc.level, "svc", "v1")
			logger.Debug("m")
			logger.Info("m")
			logger.Warn("m")
			logger.Error("m")
			var levels []string
			for _, record := range records(t, &buf) {
				levels = append(levels, record["level"].(string))
			}
			assert.Equal(t, tc.want, levels)
		})
	}
}

// ParseLevel is the one level vocabulary: the logger and the configuration
// validator both read it.
func TestParseLevel(t *testing.T) {
	for in, want := range map[string]slog.Level{
		"DEBUG": slog.LevelDebug, "debug": slog.LevelDebug, "Info": slog.LevelInfo,
		"WARN": slog.LevelWarn, "error": slog.LevelError,
	} {
		got, ok := ParseLevel(in)
		assert.True(t, ok, in)
		assert.Equal(t, want, got, in)
	}
	for _, in := range []string{"", "TRACE", "WARNING", "INF0"} {
		_, ok := ParseLevel(in)
		assert.False(t, ok, in)
	}
}
