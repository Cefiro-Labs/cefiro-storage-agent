package logtail

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stest "k8s.io/client-go/testing"
)

// A nil namespace set means "we don't know yet", not "every container
// vanished". logtailNamespaces() resolves per call from the conn manager plus
// the last full scan, so it is legitimately empty at startup and again after a
// redial episode rebuilds the reporting service. Pruning on it wiped every
// watermark, and the next tick re-read each container from pod start /
// StartupLookback — re-shipping logs the API had already stored.
func TestTick_EmptyNamespaceSetDoesNotPruneWatermarks(t *testing.T) {
	s := newTestService(t, fake.NewSimpleClientset(), &fakeAgentCommandClient{})
	s.namespaces = func() []string { return nil }

	key := "rook-ceph/rook-ceph-mon-a/mon"
	setWatermark(s, key, watermark{ts: time.Now()})
	now := time.Now()
	s.clock = func() time.Time { return now }

	// Past the departed-namespace TTL too: an empty set never starts an
	// absence.
	s.tick(context.Background())
	now = now.Add(departedNamespaceTTL + time.Minute)
	s.tick(context.Background())

	if _, ok := watermarkOf(s, key); !ok {
		t.Fatal("an empty namespace set must not be read as 'everything vanished'; the watermark was pruned")
	}
	s.namespaces = func() []string { return []string{} }
	s.tick(context.Background())
	now = now.Add(departedNamespaceTTL + time.Minute)
	s.tick(context.Background())
	if _, ok := watermarkOf(s, key); ok {
		t.Fatal("a published empty scope must expire departed watermarks")
	}
}

// The set is the union of the conn manager's namespaces and the reporting
// service's tracked namespaces (TrackedScope), rebuilt on every redial, so it can be non-empty
// and still be missing one namespace. Watermarks of a namespace this tick never
// listed must survive: pruning them makes the next tick re-read from
// StartupLookback and re-ship minutes of already-stored logs.
func TestTick_PrunesOnlyNamespacesItListed(t *testing.T) {
	s := newTestService(t, fake.NewSimpleClientset(), &fakeAgentCommandClient{})
	s.namespaces = func() []string { return []string{"rook-ceph"} }

	missing := "rook-ceph-operator/rook-ceph-operator-abc/operator"
	gone := "rook-ceph/long-gone-pod/mon"
	setWatermark(s, missing, watermark{ts: time.Now()})
	setWatermark(s, gone, watermark{ts: time.Now()})

	s.tick(context.Background())

	if _, ok := watermarkOf(s, missing); !ok {
		t.Fatal("a namespace missing from the set was pruned; the next tick re-ships its whole lookback window")
	}
	if _, ok := watermarkOf(s, gone); ok {
		t.Fatal("a listed namespace with no matching containers must still prune their watermarks")
	}
}

// A namespace that stays out of the set (the cluster was removed, or Rook
// moved) is pruned once it has been absent for departedNamespaceTTL; one that
// comes back in time keeps its watermarks, and the absence restarts.
func TestTick_PrunesNamespacesAbsentLongerThanTTL(t *testing.T) {
	// rook-ceph-b is back in the set but its pods never list, so its cache
	// never syncs and only the absence rule can decide its watermarks. A
	// tick waits for its new cache only briefly.
	kube := fake.NewSimpleClientset()
	kube.PrependReactor("list", "pods", func(action k8stest.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() == "rook-ceph-b" {
			return true, nil, errors.New("list timed out")
		}
		return false, nil, nil
	})
	s := newTestService(t, kube, &fakeAgentCommandClient{})
	s.budgets.discovery = 50 * time.Millisecond
	now := time.Now()
	s.clock = func() time.Time { return now }
	present := []string{"rook-ceph"}
	s.namespaces = func() []string { return present }
	departed := "old-cluster/rook-ceph-mon-a/mon"
	returning := "rook-ceph-b/rook-ceph-mon-b/mon"
	setWatermark(s, departed, watermark{ts: now})
	setWatermark(s, returning, watermark{ts: now})

	s.tick(context.Background())
	now = now.Add(departedNamespaceTTL / 2)
	present = []string{"rook-ceph", "rook-ceph-b"} // back before the TTL
	s.tick(context.Background())
	present = []string{"rook-ceph"}
	now = now.Add(departedNamespaceTTL/2 + time.Minute)
	s.tick(context.Background())

	if _, ok := watermarkOf(s, departed); ok {
		t.Fatal("a namespace absent longer than the TTL kept its watermarks forever")
	}
	if _, ok := watermarkOf(s, returning); !ok {
		t.Fatal("a namespace that came back restarts its absence; it must not be pruned yet")
	}
	if len(s.absentSince) != 1 {
		t.Fatalf("absence tracking leaked: %v", s.absentSince)
	}
}
