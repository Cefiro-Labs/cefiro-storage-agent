package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validTestConfig() *Config {
	return &Config{
		LogLevel:               "INFO",
		MetricsAddress:         ":8081",
		DiagnosticAddress:      ":8082",
		RetryBackoffMultiplier: 2.0,
		ReconnectDelay:         5 * time.Second,
		MaxReconnectDelay:      5 * time.Minute,
		ConnectionGracePeriod:  90 * time.Second,
		// Thresholds must be > 0: the fixture used to leave them at 0, which is
		// exactly the config that makes every health tick report Unhealthy — so
		// the zero-value fixture asserting NoError was what let the bug through.
		HealthChecks: HealthCheckConfig{
			Interval:                   30 * time.Second,
			Timeout:                    10 * time.Second,
			MemoryWarningThresholdMB:   512,
			MemoryCriticalThresholdMB:  1024,
			GoroutineWarningThreshold:  1000,
			GoroutineCriticalThreshold: 2000,
		},
		Discovery: DiscoveryConfig{
			FullScanInterval:  5 * time.Minute,
			EventSendTimeout:  5 * time.Second,
			WatchInitialDelay: 2 * time.Second,
			WatchMaxDelay:     60 * time.Second,
			ChangeBufferSize:  8,
			FullScanTimeout:   3 * time.Minute,
		},
		Logs: LogsConfig{
			PollInterval:    10 * time.Second,
			MaxBatchBytes:   1536 * 1024,
			StartupLookback: 5 * time.Minute,
		},
		CephCollectInterval: 30 * time.Second,
		HeartbeatInterval:   30 * time.Second,
		ShutdownTimeout:     30 * time.Second,
		ConnectionTimeout:   30 * time.Second,

		CredentialRejectionExitCount: 10,
		CredentialRejectionExitAfter: 10 * time.Minute,
		ConnectionMonitor: ConnectionMonitorConfig{
			Enabled:              true,
			HealthCheckInterval:  30 * time.Second,
			FailureThreshold:     3,
			RebootCooldownPeriod: 5 * time.Minute,
		},
		API: APIConfig{
			Host:         "api.example.com",
			ClientID:     "client",
			ClientSecret: "secret",
			HTTP: HTTPConfig{
				Scheme: "https",
				Port:   8080,
			},
			GRPC: GRPCConfig{
				Port:              9000,
				TLSEnabled:        true,
				MaxChangeSetBytes: 15 << 20,
			},
		},
	}
}

func TestValidateConfig_ValidDefaults(t *testing.T) {
	cfg := validTestConfig()
	require.NoError(t, validate(*cfg))
}

func TestValidateConfig_RejectsInvalidHTTPPort(t *testing.T) {
	cfg := validTestConfig()
	cfg.API.HTTP.Port = 0

	err := validate(*cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AGENT_API_HTTP_PORT")
}

func TestValidateConfig_RejectsZeroHeartbeatInterval(t *testing.T) {
	cfg := validTestConfig()
	cfg.HeartbeatInterval = 0

	err := validate(*cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AGENT_HEARTBEAT_INTERVAL")
}

// 0 reads as "no limit" to an operator but means "unhealthy on every tick" to
// the checkers, so the pod never becomes Ready and the startupProbe kills it.
func TestValidateConfig_RejectsNonPositiveHealthThresholds(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
		envVar string
	}{
		{"memory warning", func(c *Config) { c.HealthChecks.MemoryWarningThresholdMB = 0 },
			"AGENT_HEALTH_CHECKS_MEMORY_WARNING_THRESHOLD_MB"},
		{"memory critical", func(c *Config) { c.HealthChecks.MemoryCriticalThresholdMB = 0 },
			"AGENT_HEALTH_CHECKS_MEMORY_CRITICAL_THRESHOLD_MB"},
		{"goroutine warning", func(c *Config) { c.HealthChecks.GoroutineWarningThreshold = 0 },
			"AGENT_HEALTH_CHECKS_GOROUTINE_WARNING_THRESHOLD"},
		{"goroutine critical", func(c *Config) { c.HealthChecks.GoroutineCriticalThreshold = 0 },
			"AGENT_HEALTH_CHECKS_GOROUTINE_CRITICAL_THRESHOLD"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			tc.mutate(cfg)

			err := validate(*cfg)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.envVar)
		})
	}
}

func TestValidateConfig_AllResilienceBranches(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantSub string
	}{
		{"retry_backoff_multiplier", func(c *Config) { c.RetryBackoffMultiplier = 0.5 }, "AGENT_RETRY_BACKOFF_MULTIPLIER"},
		{"reconnect_delay", func(c *Config) { c.ReconnectDelay = 0 }, "AGENT_RECONNECT_DELAY"},
		{"max_reconnect_delay", func(c *Config) {
			c.ReconnectDelay = 10 * time.Second
			c.MaxReconnectDelay = 5 * time.Second
		}, "AGENT_MAX_RECONNECT_DELAY"},
		{"failure_threshold", func(c *Config) { c.ConnectionMonitor.FailureThreshold = 0 }, "AGENT_CONNECTION_MONITOR_FAILURE_THRESHOLD"},
		{"health_checks_interval", func(c *Config) { c.HealthChecks.Interval = 0 }, "AGENT_HEALTH_CHECKS_INTERVAL"},
		{"discovery_full_scan", func(c *Config) { c.Discovery.FullScanInterval = 0 }, "AGENT_DISCOVERY_FULL_SCAN_INTERVAL"},
		{"connection_monitor_health_interval", func(c *Config) { c.ConnectionMonitor.HealthCheckInterval = 0 }, "AGENT_CONNECTION_MONITOR_HEALTH_CHECK_INTERVAL"},
		{"health_checks_timeout", func(c *Config) { c.HealthChecks.Timeout = 0 }, "AGENT_HEALTH_CHECKS_TIMEOUT"},
		{"shutdown_timeout", func(c *Config) { c.ShutdownTimeout = 0 }, "AGENT_SHUTDOWN_TIMEOUT"},
		{"connection_timeout", func(c *Config) { c.ConnectionTimeout = 0 }, "AGENT_CONNECTION_TIMEOUT"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			tc.mutate(cfg)
			err := validate(*cfg)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantSub)
		})
	}
}

func TestValidateConfig_APIBranches(t *testing.T) {
	t.Run("empty host", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.API.Host = ""
		err := validate(*cfg)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "AGENT_API_HOST")
	})

	t.Run("invalid http scheme", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.API.HTTP.Scheme = "ftp"
		err := validate(*cfg)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "AGENT_API_HTTP_SCHEME")
	})
}

func TestValidateConfig_EmptyLogLevel(t *testing.T) {
	cfg := validTestConfig()
	cfg.LogLevel = ""
	err := validate(*cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AGENT_LOG_LEVEL")
}

func TestValidateConfig_InvalidGRPCPort(t *testing.T) {
	cfg := validTestConfig()
	cfg.API.GRPC.Port = 70000
	err := validate(*cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AGENT_API_GRPC_PORT")
}
