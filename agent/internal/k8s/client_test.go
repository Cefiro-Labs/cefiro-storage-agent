package k8s

import (
	"errors"
	"io"
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/client-go/rest"
)

func TestGetK8sRestConfig(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// The injectable loader stands for "not in a cluster", so the test does
	// not depend on whether CI itself runs in a pod with a service account.
	t.Run("returns the loader's error when not in a cluster", func(t *testing.T) {
		t.Parallel()
		loadErr := errors.New("unable to load in-cluster configuration")
		cfg, err := getK8sRestConfig(logger, func() (*rest.Config, error) { return nil, loadErr })
		assert.ErrorIs(t, err, loadErr)
		assert.Nil(t, cfg)
	})

	// Without this the whole agent shares client-go's default 5 req/s bucket.
	t.Run("raises the client-go rate limits above the 5 QPS default", func(t *testing.T) {
		t.Parallel()
		original := &rest.Config{Host: "https://k8s.test"}
		cfg, err := getK8sRestConfig(logger, func() (*rest.Config, error) { return original, nil })
		assert.Zero(t, original.QPS, "the loader's config must not be mutated")

		assert.NoError(t, err)
		assert.Equal(t, float32(clientQPS), cfg.QPS)
		assert.Equal(t, clientBurst, cfg.Burst)
	})
}

// The Kubernetes libraries read both variables when a client is built, which
// is after the agent loads its configuration.
func TestALostConnectionIsNoticedWithinAMaintenanceStep(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	t.Setenv("HTTP2_READ_IDLE_TIMEOUT_SECONDS", "")
	t.Setenv("HTTP2_PING_TIMEOUT_SECONDS", "7")
	_, _ = GetK8sRestConfig(logger)
	assert.Equal(t, "10", os.Getenv("HTTP2_READ_IDLE_TIMEOUT_SECONDS"))
	assert.Equal(t, "7", os.Getenv("HTTP2_PING_TIMEOUT_SECONDS"), "what the operator set stays")
	t.Setenv("HTTP2_PING_TIMEOUT_SECONDS", "")
	_, _ = GetK8sRestConfig(logger)
	assert.Equal(t, "10", os.Getenv("HTTP2_PING_TIMEOUT_SECONDS"))
}
