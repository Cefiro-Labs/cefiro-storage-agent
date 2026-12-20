package main

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/mountmaintenance"
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/checker"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph"

	"k8s.io/client-go/kubernetes"
)

var (
	// AppVersion is the agent's build version, shown in the UI's agent list and
	// stored in agents.version. It is a BARE semver on purpose (1.0.0) — no build
	// suffix: an earlier attempt injected the raw gitSHA here and the UI ended up
	// displaying a 40-character hash as the "version".
	//
	// agent/Dockerfile injects the number in agent/VERSION with -X main.AppVersion.
	// This default is deliberately NOT that number: a binary built without the
	// injection must not claim to be a release, so a plain `go build` reports
	// 0.0.0-dev.
	AppVersion = "0.0.0-dev"
	// CephLibRelease is the Ceph release of the librados this binary is linked
	// against ("20.2.4"), injected by agent/Dockerfile from the actually
	// installed librados-dev package. It is NOT derivable at runtime:
	// rados_version() reports the librados *API* version (3.0.0, frozen for
	// years), not the Ceph release.
	//
	// It exists because AppVersion cannot answer the question the API needs to
	// ask. AppVersion identifies a build, not its linked Ceph release. Historically
	// agents linked against different Ceph releases shared it — 1.0.0 shipped
	// both a v19-linked build and the v20-linked one that replaced it. The API
	// gates the CephX key rotation and Ceph upgrades on this value: a v19-linked
	// agent cannot parse an AES256K key and silently loses all RADOS visibility
	// once a v20 cluster rotates its keys.
	//
	// Empty (a plain `go build`, or any image built before this field) means
	// "not reported": the API treats that as unverified, never as compatible.
	CephLibRelease = ""
	// gitSHA is injected at build time via -ldflags "-X main.gitSHA=...". It lets
	// you confirm exactly which commit a running agent was built from — e.g. to
	// verify a deploy shipped a fix rather than a cache-reused old image. It is
	// NOT part of AppVersion (deliberate product decision: the version column
	// stays clean), so the startup log line is the only place it surfaces.
	gitSHA = "dev"
)

// preflightBudget bounds one pre-flight attempt. The startup probe is already
// serving liveness; a transient failure is a failed startup attempt, which
// retryStartup repeats without restarting.
const preflightBudget = 45 * time.Second

func main() {
	if len(os.Args) == 3 && os.Args[1] == "--cephx-mount-probe" {
		os.Exit(mountmaintenance.RunProbe(os.Args[2], os.Stdout))
	}
	mainWithDependencies(defaultMainDependencies())
}

func mainWithDependencies(deps *mainDependencies) { deps.mainExit(runMainWithDependencies(deps)) }

// preflightAccess is the Kubernetes access the pre-flight reviews: what
// discovery and the Ceph connection manager declare they read with, and the
// pod log reads (optional). cephNamespaces scopes the Secret reviews
// (AGENT_CEPH_NAMESPACES; empty: every namespace).
func preflightAccess(cephNamespaces []string) []kube.Access {
	return append(append(eventbased.RequiredAccess(), ceph.RequiredAccess(cephNamespaces)...), kube.PodLogAccess)
}

// runPreFlight runs the pre-flight checks (Kubernetes reachability, API
// health and token, RBAC) once per startup attempt, each attempt within
// preflightBudget, and retries a transient failure on retryStartup: one loop,
// paced by reconnectPolicy. A failure that is not transient is returned at
// once (exit 1, preflight_failed); a signal returns ctx's error.
func runPreFlight(ctx context.Context, logger *slog.Logger, typedClient kubernetes.Interface, tokenManager auth.TokenManagerInterface, cfg *config.Config) error {
	preFlightChecker := checker.New(logger, typedClient, tokenManager, cfg.API, preflightAccess(cfg.CephNamespaceList())...)
	return retryPreflight(ctx, logger, cfg, preFlightChecker.RunAll)
}

// retryPreflight is runPreFlight's loop over any check, so its pacing and
// per-attempt budget can be proven without a Kubernetes API.
func retryPreflight(ctx context.Context, logger *slog.Logger, cfg *config.Config, check func(context.Context) error) error {
	attempt := 0
	return retryStartup(ctx, logger, cfg, func(ctx context.Context) error {
		attempt++
		logger.Info("Running agent pre-flight checks", "attempt", attempt)
		start := time.Now()
		attemptCtx, cancel := context.WithTimeout(ctx, preflightBudget)
		defer cancel()
		if err := check(attemptCtx); err != nil {
			// retryStartup logs a transient failure, runMain the one that ends
			// the pre-flight.
			return err
		}
		logger.Info("Agent pre-flight checks passed", "attempts_used", attempt, "duration", time.Since(start).String())
		return nil
	})
}
