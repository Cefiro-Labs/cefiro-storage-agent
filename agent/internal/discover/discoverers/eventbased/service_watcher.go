package eventbased

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// startResourceWatcher manages the lifecycle of a single resource watcher.
// It runs in a dedicated goroutine and handles reconnections automatically.
// An optional labelSelector/fieldSelector restricts the watch to matching
// objects only. The goroutine and every watch it opens end with ctx: the
// discoverer's run (Stop cancels it and then waits for the goroutine), or a
// workload namespace's own context.
func (d *EventBasedCephDiscoverer) startResourceWatcher(ctx context.Context, gvk schema.GroupVersionKind, namespace, labelSelector, fieldSelector string) {
	d.runResourceWatcher(ctx, gvk, namespace, labelSelector, fieldSelector, 0)
}

// watchDelays returns the configured watch backoff bounds
// (discovery.watch_initial_delay <= discovery.watch_max_delay, validated).
func (d *EventBasedCephDiscoverer) watchDelays() (initial, maximum time.Duration) {
	return d.watchInitialDelay, d.watchMaxDelay
}

// runResourceWatcher is startResourceWatcher's body. panicDelay is the wait
// before the restart that follows a panic of this goroutine: zero (the initial
// delay) for a first start, doubled by each panic restart
// (restartResourceWatcher).
func (d *EventBasedCephDiscoverer) runResourceWatcher(ctx context.Context, gvk schema.GroupVersionKind, namespace, labelSelector, fieldSelector string, panicDelay time.Duration) {
	defer d.wg.Done()
	started := time.Now()
	if background.Recover(d.logger.With("gvk", gvk.String()), "discover", "watcher_"+gvk.Kind, func() {
		d.watchResource(ctx, gvk, namespace, labelSelector, fieldSelector)
	}) {
		d.restartResourceWatcher(ctx, gvk, namespace, labelSelector, fieldSelector, started, panicDelay)
	}
}

// watchResource is the watcher's reconnection loop: it ends with ctx.
func (d *EventBasedCephDiscoverer) watchResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, labelSelector, fieldSelector string) { // NOSONAR -- cohesive coordinator preserves ordering and state invariants.
	// A filtered watch's DELETED does not prove a deletion (processWatchEvent).
	filtered := labelSelector != "" || fieldSelector != ""

	logger := d.logger.With("gvk", gvk.String(), "namespace", namespace)
	logger.Debug("Starting resource watcher goroutine")

	// Backoff configuration for reconnection attempts (with jitter) using configured values
	initialDelay, maxDelay := d.watchDelays()
	currentDelay := initialDelay

	// resumeFrom is the resourceVersion the next connection resumes from, ""
	// when it cannot resume (watch_resume.go). The first connection starts from
	// the preceding scan's listing of this collection, when there is one.
	resumeFrom := ""
	firstConnect := true

	// Main reconnection loop
	for {
		// Check for context cancellation before attempting to start the watcher
		select {
		case <-ctx.Done():
			logger.Info("Context cancelled, stopping watcher goroutine.")
			return
		default:
		}

		if firstConnect {
			// Read at connect time, not goroutine start: a watcher that waited
			// for its CRD resumes from the newest scan that listed the kind.
			resumeFrom = d.coveringListingVersion(gvk, namespace, labelSelector, fieldSelector)
		}

		// Resume from a known version when there is one. Otherwise StartFromNow:
		// without it the apiserver replays a synthetic ADDED for every existing
		// object on each connect — one single-change ChangeSet per object through
		// a 100-slot channel, duplicating the full scan the connection triggers
		// below. Safe precisely because of that full scan: it reconciles
		// everything that changed during the gap.
		options := kube.ListOptions{Namespace: namespace, LabelSelector: labelSelector, FieldSelector: fieldSelector, AllowWatchBookmarks: true}
		if resumeFrom != "" {
			options.ResourceVersion = resumeFrom
		} else {
			options.StartFromNow = true
		}
		watcher, err := d.resourceManager.WatchResources(ctx, gvk, options)

		if err != nil {
			if resumeFrom != "" && (resumeExpired(err) || kindGone(err)) {
				// The version is gone (compacted, or the kind was removed): the
				// next attempt starts from "now" and queues the reconciling scan.
				logger.Info("Watch cannot resume from its resourceVersion; next connection reconciles with a full scan", "resourceVersion", resumeFrom, "error", err)
				resumeFrom = ""
				firstConnect = false
			}
			if !d.waitForWatcherRetry(ctx, logger, err, currentDelay) {
				return
			}
			currentDelay = nextWatchDelay(currentDelay, maxDelay)
			continue
		}
		firstConnect = false

		// Watcher created successfully. Record when it started so that after it ends
		// we can distinguish a healthy, long-lived watch from one that is
		// hot-looping (connect → immediate close). The backoff is reset only after a
		// healthy run (see the reconnection-pacing block below), not on every
		// successful establishment — otherwise a watch the server keeps tearing down
		// instantly would reconnect with no delay and hammer the API server.
		watchStart := time.Now()
		if d.serveWatch(ctx, logger, gvk, watcher, &resumeFrom, filtered) {
			return
		}

		// Reconnection pacing. consumeWatcher only returns here when an established
		// watch's channel closed (the ctx.Done case returns directly). If the watch
		// died almost immediately, the API server is likely rejecting or tearing it
		// down repeatedly; back off with jitter so we don't hot-loop against the
		// customer's API server. A watch that ran for a healthy duration reconnects
		// promptly with the delay reset.
		var keepGoing bool
		currentDelay, keepGoing = d.waitForWatcherReconnect(ctx, logger, watchStart, initialDelay, currentDelay, maxDelay)
		if !keepGoing {
			return
		}
		// The outer loop will iterate again, trying to reconnect.
	}
}

// nextWatchDelay is the delay that follows current: doubled, up to maximum
// (the agent's single reconnect policy, retry.Backoff).
func nextWatchDelay(current, maximum time.Duration) time.Duration {
	return retry.Backoff{Initial: current, Max: maximum, Multiplier: 2}.Next(current)
}

func (d *EventBasedCephDiscoverer) waitForWatcherRetry(ctx context.Context, logger *slog.Logger, watchErr error, delay time.Duration) bool {
	var crdNotFound *kube.CRDNotFoundError
	if errors.As(watchErr, &crdNotFound) {
		logger.Info("CRD not found yet, watcher will retry", "retryIn", delay)
	} else {
		logger.Error("Failed to start resource watcher, will retry...", "error", watchErr, "delay", delay)
	}
	if !retry.Sleep(ctx, retry.JitterDelay(delay)) {
		logger.Info("Context cancelled during retry wait.")
		return false
	}
	return true
}

func (d *EventBasedCephDiscoverer) waitForWatcherReconnect(ctx context.Context, logger *slog.Logger, watchStart time.Time, initial, current, maximum time.Duration) (time.Duration, bool) {
	delay := initial
	next := initial
	if time.Since(watchStart) < initial {
		delay = current
		next = nextWatchDelay(current, maximum)
	}
	if !retry.Sleep(ctx, retry.JitterDelay(delay)) {
		logger.Info("Context cancelled during reconnect backoff.")
		return current, false
	}
	return next, true
}

// serveWatch runs one established watch until it ends, and reports whether
// the watcher must stop because ctx ended. It owns the watch: it stops it on
// every way out, a panic included, and counts it in watchers_active while it
// runs. A watch that opened after ctx ended (Stop, or its namespace left the
// tracked set, while the watch call was in flight) is stopped at once and
// never counted or used.
func (d *EventBasedCephDiscoverer) serveWatch(ctx context.Context, logger *slog.Logger, gvk schema.GroupVersionKind, watcher watch.Interface, resumeFrom *string, filtered bool) bool {
	defer watcher.Stop()
	if ctx.Err() != nil {
		return true
	}
	core.AddWatcher(1)
	defer core.AddWatcher(-1)
	logger.Info("Resource watcher started successfully.")

	// A watch that resumed replays everything after its version: nothing was
	// missed and no scan is needed. A watch from "now" never replays what
	// happened before it opened: on a reconnect, the disconnect gap; on a
	// first connection with no covering listing, the gap since the kind was
	// last listed (or appeared). Queue a full scan for it; its trailer drives
	// the API's stale cleanup, so a change or deletion in the gap is
	// reconciled at once instead of at the next periodic scan. Triggers
	// coalesce (one queued scan, spaced by the min gap), so a burst of
	// watchers costs one extra scan.
	if *resumeFrom == "" {
		logger.Info("Watcher connected from now; triggering full scan to reconcile changes since the last listing")
		if tracksDecidingFields(gvk.Kind) {
			d.claims.forgetKind(gvk.Kind)
		}
		d.TriggerFullScan()
		*resumeFrom = kube.WatchStartResourceVersion(watcher)
	} else {
		logger.Debug("Watcher resumed; no full scan needed", "resourceVersion", *resumeFrom)
	}
	return d.consumeWatcher(ctx, logger, gvk, watcher, resumeFrom, filtered)
}

// consumeWatcher processes one watch until it ends, keeping *resumeFrom at the
// last resourceVersion delivered so the reconnect can resume from it. An ERROR
// event (410 Gone/Expired among others) clears it: the next connection starts
// from "now" and queues the reconciling scan. filtered says the watch has a
// label or field selector.
func (d *EventBasedCephDiscoverer) consumeWatcher(ctx context.Context, logger *slog.Logger, gvk schema.GroupVersionKind, watcher watch.Interface, resumeFrom *string, filtered bool) bool {
	for {
		select {
		case <-ctx.Done():
			logger.Info("Context cancelled, stopping watcher.")
			return true
		case event, ok := <-watcher.ResultChan():
			if !ok {
				logger.Info("Watcher channel closed by server; reconnecting", "resumeFrom", *resumeFrom)
				return false
			}
			next, end := watchResumeAfter(event, *resumeFrom)
			*resumeFrom = next
			if end {
				logger.Warn("Watch error event received; reconnecting from now with a full scan", "object", event.Object)
				return false
			}
			d.processWatchEvent(ctx, logger, gvk, event, filtered)
		}
	}
}

// processWatchEvent hands one event to the upsert or the deletion path.
// filtered says the watch has a label or field selector: such a watch also
// delivers DELETED, with the object's last state, when the object merely stops
// matching the selector (a relabel), and nothing in the event tells that from
// a real deletion. Its DELETED therefore only queues the reconciling full
// scan. Real deletions are reported by the unfiltered watchers (the
// per-namespace workload watchers cover every tracked Deployment, operators
// included), and the scan's trailer lets the stale sweep remove the rest.
func (d *EventBasedCephDiscoverer) processWatchEvent(ctx context.Context, logger *slog.Logger, gvk schema.GroupVersionKind, event watch.Event, filtered bool) {
	obj, ok := event.Object.(*unstructured.Unstructured)
	if event.Object == nil {
		return
	}
	if !ok {
		logger.Warn("Event object is not unstructured, skipping")
		return
	}
	panicked := d.runRecovered("watch_"+gvk.Kind, func() {
		switch event.Type {
		case watch.Added, watch.Modified:
			logger.Debug("Resource event received", "type", event.Type, "name", obj.GetName(), "resourceVersion", obj.GetResourceVersion())
			d.processResourceEvent(ctx, gvk, obj, event.Type)
		case watch.Deleted:
			if filtered {
				logger.Debug("Object left a filtered watch; queueing a full scan instead of a deletion", "name", obj.GetName())
				d.TriggerFullScan()
				return
			}
			logger.Debug("Resource deleted", "name", obj.GetName())
			d.handleResourceDeletion(ctx, gvk, obj)
		}
	})
	if panicked {
		// consumeWatcher already moved the resume point past this event, so
		// the watch never replays it: whatever the handler had not emitted or
		// queued yet (a row, a deletion, its scan) is repaired by a full scan.
		d.TriggerFullScan()
	}
}

// restartResourceWatcher restarts a watcher goroutine that panicked (counted
// and logged with its stack by background.Recover), after
// queueing the full scan that reconciles whatever its watch missed (serveWatch
// already stopped that watch). Panic restarts back off like reconnects: the
// wait doubles from the initial delay up to the maximum for each consecutive
// panic, and goes back to the initial delay once a watcher ran at least that
// long before panicking. A fixed wait restarted a deterministic panic, and
// queued its scan, every few seconds for the life of the process.
func (d *EventBasedCephDiscoverer) restartResourceWatcher(ctx context.Context, gvk schema.GroupVersionKind, namespace, labelSelector, fieldSelector string, started time.Time, delay time.Duration) {
	if ctx.Err() != nil {
		return
	}
	d.TriggerFullScan()
	initial, maximum := d.watchDelays()
	if delay <= 0 || time.Since(started) >= initial {
		delay = initial
	}
	if retry.Sleep(ctx, retry.JitterDelay(delay)) {
		d.wg.Add(1)
		go d.runResourceWatcher(ctx, gvk, namespace, labelSelector, fieldSelector, nextWatchDelay(delay, maximum))
	}
}
