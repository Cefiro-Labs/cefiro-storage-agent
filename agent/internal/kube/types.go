package kube

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// ListOptions contains parameters for listing resources.
type ListOptions struct {
	Namespace     string // Empty to list in all namespaces (if cluster-scoped or allowed)
	LabelSelector string
	FieldSelector string
	Limit         int64 // Added to support result limitation
	// SinglePage returns the one page that Limit and Continue select instead
	// of following continue tokens into a single list. Walks that keep only
	// part of each page (the full scan, the capacity census) list with it
	// through ForEachPage.
	SinglePage bool
	// MetadataOnly lists only each item's metadata: the apiserver answers
	// PartialObjectMetadataList, so no spec or status crosses the wire, and
	// each item holds the listed kind's apiVersion and kind and its metadata,
	// nothing else. For walks that classify by name and labels (the full
	// scan's operator walk). Lists only; a watch ignores it.
	MetadataOnly bool
	// PlacementOnly lists core/v1 Pods only, keeping of each what says where it
	// runs: name, namespace, labels, deletionTimestamp, spec.nodeName and
	// status.phase. The typed client asks for protobuf, so a page of large pods
	// costs far less to read than as unstructured JSON. Lists only.
	PlacementOnly bool
	// MaxBytes bounds a listing that follows continue tokens (not
	// SinglePage): the page that takes its count past MaxBytes ends it with a
	// *ListBudgetError, and no further page is read. The count is what
	// PageBytes returns for each page, else the estimate of what the page
	// retains. 0 means MaxPagedListBytes, which bounds the retained estimate
	// in every case.
	MaxBytes int
	// PageBytes sees each page of such a listing as it arrives, before it is
	// retained or counted. It may trim the items in place, and returns what
	// the page counts against MaxBytes.
	PageBytes func(items []unstructured.Unstructured) int
	Continue  string
	// ResourceVersion on a list: "0" lets the apiserver answer from its watch
	// cache; it is dropped once a continue token is set, which the apiserver
	// requires. On a watch it resumes from a known version: the last one a
	// previous watch delivered, or the version of a complete listing of the
	// collection. The apiserver replays every change after it, or answers 410
	// Gone/Expired when it has compacted past it.
	ResourceVersion string
	// FreshMapping skips the remembered "no such kind" answer for this kind
	// and asks discovery again. For callers that poll specifically for a CRD
	// to appear (the Ceph connection manager's CRD wait), where each attempt
	// must be a real observation rather than a cached one.
	FreshMapping bool
	// StartFromNow makes WatchResources resolve the collection's current
	// resourceVersion before opening the watch. A watch opened with an EMPTY
	// resourceVersion means "Get State and Start at Any": the apiserver replays a
	// synthetic ADDED for every existing object on every (re)connect, so a
	// 2000-PVC cluster re-delivers 2000 objects each time the apiserver times the
	// watch out. Opt in ONLY from a caller that reconciles the gap before the watch by
	// other means (the event-based discoverer triggers a full scan whenever a
	// watch cannot resume); without that, an object created during the gap is never seen,
	// because starting at "now" skips the events the replay used to cover.
	// Ignored when ResourceVersion is set. The resolved version is reported by
	// WatchStartResourceVersion.
	StartFromNow bool
	// AllowWatchBookmarks asks the apiserver for BOOKMARK events, which carry
	// only a newer resourceVersion, so a quiet watch still has a recent version
	// to resume from.
	AllowWatchBookmarks bool
}

// MetaV1ListOptions converts our ListOptions to metav1.ListOptions.
func (lo *ListOptions) MetaV1ListOptions() metav1.ListOptions {
	opts := metav1.ListOptions{
		LabelSelector: lo.LabelSelector,
		FieldSelector: lo.FieldSelector,
		Continue:      lo.Continue,
	}
	if lo.Limit > 0 {
		opts.Limit = lo.Limit
	}
	if lo.Continue == "" {
		opts.ResourceVersion = lo.ResourceVersion
	}
	return opts
}
