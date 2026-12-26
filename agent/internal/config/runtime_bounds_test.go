package config

import (
	"encoding/json"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-connection.md, criteria 4 and 23;
// docs/specs/agent-self-termination.md, criterion 8. Values that used to pass
// validation and then fail (or misbehave) at runtime are startup errors that
// name the variable. A relative termination path would resolve against the
// container's working directory, never the file the kubelet reads. A TLS file
// that cannot be used names its own variable: these used to be reported as
// AGENT_API_TLS, which does not exist.
func TestValuesThatFailAtRuntimeAreRejectedAtStartup(t *testing.T) {
	dir := t.TempDir()
	notPEM, missing := filepath.Join(dir, "not.pem"), filepath.Join(dir, "missing.pem")
	require.NoError(t, os.WriteFile(notPEM, []byte("not a certificate"), 0o600))
	certFile, keyFile := newTestCA(t, "agent").keyPairFiles(t)
	_, otherKeyFile := newTestCA(t, "another agent").keyPairFiles(t)
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
		field  string
	}{
		{"metrics equals diagnostic", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = ":8082", ":8082" }, "AGENT_METRICS_ADDRESS"},
		{"same numeric port with leading zero", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = "127.0.0.1:08081", ":8081" }, "AGENT_METRICS_ADDRESS"},
		{"equivalent IPv6 addresses", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = "[::1]:9010", "[0:0:0:0:0:0:0:1]:09010" }, "AGENT_METRICS_ADDRESS"},
		{"expanded IPv6 wildcard", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = "[0:0:0:0:0:0:0:0]:9010", "[::1]:9010" }, "AGENT_METRICS_ADDRESS"},
		{"IPv4 mapped listener", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = "[::ffff:127.0.0.1]:9010", "127.0.0.1:9010" }, "AGENT_METRICS_ADDRESS"},
		{"metrics wildcard overlaps diagnostic", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = "0.0.0.0:9090", ":9090" }, "AGENT_METRICS_ADDRESS"},
		{"metrics without port", func(c *Config) { c.MetricsAddress = "localhost" }, "AGENT_METRICS_ADDRESS"},
		{"diagnostic port zero", func(c *Config) { c.DiagnosticAddress = ":0" }, "AGENT_DIAGNOSTIC_ADDRESS"},
		{"diagnostic port out of range", func(c *Config) { c.DiagnosticAddress = ":70000" }, "AGENT_DIAGNOSTIC_ADDRESS"},
		{"host with scheme", func(c *Config) { c.API.Host = "https://cefiro.io" }, "AGENT_API_HOST"},
		{"host with path", func(c *Config) { c.API.Host = "cefiro.io/api" }, "AGENT_API_HOST"},
		{"host with port", func(c *Config) { c.API.Host = "cefiro.io:443" }, "AGENT_API_HOST"},
		{"host with userinfo", func(c *Config) { c.API.Host = "user@cefiro.io" }, "AGENT_API_HOST"},
		{"host with space", func(c *Config) { c.API.Host = "cefiro .io" }, "AGENT_API_HOST"},
		{"host with resolver scheme", func(c *Config) { c.API.Host = "dns:///cefiro.io" }, "AGENT_API_HOST"},
		{"ipv4 octet out of range", func(c *Config) { c.API.Host = "10.0.0.256" }, "AGENT_API_HOST"},
		{"all-numeric dotted name", func(c *Config) { c.API.Host = "1.2.3" }, "AGENT_API_HOST"},
		{"numeric single label", func(c *Config) { c.API.Host = "12345" }, "AGENT_API_HOST"},
		{"ipv6 with zone", func(c *Config) { c.API.Host = "fe80::1%eth0" }, "AGENT_API_HOST"},
		{"logs batch above 3 MiB", func(c *Config) { c.Logs.MaxBatchBytes = 3<<20 + 1 }, "AGENT_LOGS_MAX_BATCH_BYTES"},
		{"relative termination log path", func(c *Config) { c.TerminationLogPath = "dev/termination-log" }, "AGENT_TERMINATION_LOG_PATH"},
		{"unreadable CA file", func(c *Config) { c.API.TLS.CAFile = missing }, "AGENT_API_TLS_CA_FILE"},
		{"CA file without certificates", func(c *Config) { c.API.TLS.CAFile = notPEM }, "AGENT_API_TLS_CA_FILE"},
		{"client certificate without its key", func(c *Config) { c.API.TLS.ClientCertFile = certFile }, "AGENT_API_TLS_CLIENT_KEY_FILE"},
		{"client key without its certificate", func(c *Config) { c.API.TLS.ClientKeyFile = keyFile }, "AGENT_API_TLS_CLIENT_CERT_FILE"},
		{"unreadable client certificate", func(c *Config) { c.API.TLS.ClientCertFile, c.API.TLS.ClientKeyFile = missing, keyFile }, "AGENT_API_TLS_CLIENT_CERT_FILE"},
		{"client certificate not PEM", func(c *Config) { c.API.TLS.ClientCertFile, c.API.TLS.ClientKeyFile = notPEM, keyFile }, "AGENT_API_TLS_CLIENT_CERT_FILE"},
		{"unreadable client key", func(c *Config) { c.API.TLS.ClientCertFile, c.API.TLS.ClientKeyFile = certFile, missing }, "AGENT_API_TLS_CLIENT_KEY_FILE"},
		{"client key not PEM", func(c *Config) { c.API.TLS.ClientCertFile, c.API.TLS.ClientKeyFile = certFile, notPEM }, "AGENT_API_TLS_CLIENT_KEY_FILE"},
		{"client key of another certificate", func(c *Config) { c.API.TLS.ClientCertFile, c.API.TLS.ClientKeyFile = certFile, otherKeyFile }, "AGENT_API_TLS_CLIENT_KEY_FILE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			tc.mutate(cfg)
			err := validate(*cfg)
			var refused ValidationErrors
			require.ErrorAs(t, err, &refused)
			var fields []string
			for _, e := range refused {
				fields = append(fields, e.Field)
			}
			assert.Equal(t, []string{tc.field}, fields, "the error names exactly the variable to fix: %v", err)
		})
	}
}

func TestRuntimeBoundsAcceptTheirLimits(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
	}{
		{"defaults", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = ":8081", ":8082" }},
		{"chart ports", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = ":9090", ":8082" }},
		{"same port on distinct hosts", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = "127.0.0.1:9090", "10.0.0.1:9090" }},
		{"same numeric port on distinct hosts", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = "127.0.0.1:09090", "10.0.0.1:9090" }},
		{"distinct IPv6 zones", func(c *Config) { c.MetricsAddress, c.DiagnosticAddress = "[fe80::1%eth0]:9010", "[fe80::1%eth1]:9010" }},
		{"ipv6 listen", func(c *Config) { c.MetricsAddress = "[::1]:9090" }},
		{"dns host", func(c *Config) { c.API.Host = "api.cefiro.example" }},
		{"ipv4 host", func(c *Config) { c.API.Host = "192.0.2.10" }},
		{"digits in non-final labels", func(c *Config) { c.API.Host = "10.0.0.cefiro.example" }},
		{"single label host", func(c *Config) { c.API.Host = "cefiro-api" }},
		{"bare ipv6 host", func(c *Config) { c.API.Host = "2001:db8::1" }},
		{"bracketed ipv6 host", func(c *Config) { c.API.Host = "[2001:db8::1]" }},
		{"logs batch at 3 MiB", func(c *Config) { c.Logs.MaxBatchBytes = 3 << 20 }},
		{"absolute termination log path", func(c *Config) { c.TerminationLogPath = "/var/log/agent-termination" }},
		{"termination message disabled", func(c *Config) { c.TerminationLogPath = "" }},
		{"CA file and client key pair", func(c *Config) {
			c.API.TLS.CAFile = newTestCA(t, "API").pemFile(t)
			c.API.TLS.ClientCertFile, c.API.TLS.ClientKeyFile = newTestCA(t, "agent").keyPairFiles(t)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			tc.mutate(cfg)
			require.NoError(t, validate(*cfg))
		})
	}
}

// The endpoints a valid host produces are exactly host:port, never a target
// that carries a scheme or a path (grpcutil.DialTarget passes "x://" through).
func FuzzValidHostBuildsPlainEndpoints(f *testing.F) {
	for _, seed := range []string{"cefiro.io", "https://cefiro.io", "cefiro.io/x", "[::1]", "::1", "a:b", "dns:///x", "x?y", "x#y", "u@x", " x", "unix:/tmp/s"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, host string) {
		cfg := validTestConfig()
		cfg.API.Host = host
		if validate(*cfg) != nil {
			return
		}
		grpcAddr := cfg.API.GRPCAddress()
		for _, bad := range []string{"://", "/", "?", "#", "@", " "} {
			assert.NotContains(t, grpcAddr, bad, "host %q", host)
		}
		parsed, err := url.Parse(cfg.API.HTTPURL("/oauth2/token"))
		require.NoError(t, err, "host %q", host)
		assert.Equal(t, "/oauth2/token", parsed.Path, "host %q", host)
		assert.Empty(t, parsed.RawQuery+parsed.Fragment+parsed.User.String(), "host %q", host)
		gotHost, port, err := net.SplitHostPort(grpcAddr)
		require.NoError(t, err, "host %q", host)
		assert.Equal(t, "9000", port, "host %q", host)
		assert.Equal(t, net.JoinHostPort(gotHost, "8080"), parsed.Host, "host %q", host)
	})
}

func TestLoadConfigRefusesKubeletSkipVerifyUnlessAllowed(t *testing.T) {
	setTestCredentials(t)
	t.Setenv("AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY", "true")

	_, err := LoadConfig()
	require.ErrorContains(t, err, "AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY")
	require.ErrorContains(t, err, "AGENT_ALLOW_INSECURE_TRANSPORT")

	t.Setenv("AGENT_ALLOW_INSECURE_TRANSPORT", "true")
	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, []string{"AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY=true"}, cfg.InsecureSettings())
}

// Spec: docs/specs/agent-kinds-and-outbox.md criterion 7 and
// docs/specs/agent-connection.md criterion 27. The durable state was retired:
// a non-empty AGENT_STATE_DIRECTORY stops the agent at startup with an error
// that names the variable, instead of being ignored. An empty one, which
// older charts render, is accepted.
func TestStateDirectoryIsRefusedAtStartup(t *testing.T) {
	setTestCredentials(t)
	for _, dir := range []string{"/var/lib/cefiro-storage-agent", "state", " "} {
		t.Setenv("AGENT_STATE_DIRECTORY", dir)
		_, err := LoadConfig()
		require.ErrorContains(t, err, "AGENT_STATE_DIRECTORY", "%q", dir)
		require.ErrorContains(t, err, "no longer supported", "%q", dir)
	}
	t.Setenv("AGENT_STATE_DIRECTORY", "")
	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, 30*time.Second, cfg.ShutdownTimeout)
}

// Spec: docs/specs/agent-connection.md criterion 27 (audit 2026-11-18, A014).
// The kubelet node-filesystem stats can no longer be turned off: a value of
// AGENT_K8S_NODE_STATS_ENABLED other than a true boolean stops the agent at
// startup with an error that names the variable. A true value, which older
// charts render, and an empty one are accepted.
func TestNodeStatsSettingIsRetired(t *testing.T) {
	setTestCredentials(t)
	for _, value := range []string{"false", "0", "FALSE", "off", "no"} {
		t.Setenv("AGENT_K8S_NODE_STATS_ENABLED", value)
		_, err := LoadConfig()
		require.ErrorContains(t, err, "AGENT_K8S_NODE_STATS_ENABLED is no longer supported", "%q", value)
		require.ErrorContains(t, err, "always collects", "%q", value)
	}
	for _, value := range []string{"true", "1", "TRUE", " true ", ""} {
		t.Setenv("AGENT_K8S_NODE_STATS_ENABLED", value)
		cfg, err := LoadConfig()
		require.NoError(t, err, "%q", value)
		assert.Empty(t, cfg.unknownVariables, "%q is a retired setting, not an unknown one", value)
	}
}

func TestAPIHostsAgreeWithTheChart(t *testing.T) {
	raw, err := os.ReadFile("testdata/api_hosts.json")
	require.NoError(t, err)
	var cases []struct {
		Host  string
		Valid bool
	}
	require.NoError(t, json.Unmarshal(raw, &cases))
	for _, tc := range cases {
		assert.Equal(t, tc.Valid, validAPIHost(tc.Host), "host %q", tc.Host)
	}
}
