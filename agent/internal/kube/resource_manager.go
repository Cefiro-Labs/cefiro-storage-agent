package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/typed/apiextensions/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/util/csaupgrade"

	"golang.org/x/sync/errgroup"
)

type CRDNotFoundError struct {
	GVK schema.GroupVersionKind
	Err error
}

// Keep the legacy text for older APIs. Modern list responses transport the
// unavailable-kind verdict and requested GVK as structured fields.
func (e *CRDNotFoundError) Error() string {
	return fmt.Sprintf("CRD for GVK %s not found: %v", e.GVK.String(), e.Err)
}
func (e *CRDNotFoundError) Unwrap() error { return e.Err }

// VersionNotServedError refuses a manifest document whose apiVersion the
// cluster does not serve for its kind. The Mapper resolves such a version to
// the one the cluster serves (reads need that), but writing the document
// there would relabel it without converting its body, and the schema of the
// served version would silently prune what only the declared one has. The
// refusal comes before any request (docs/specs/kubernetes-writes.md,
// criterion 55).
type VersionNotServedError struct {
	GVK    schema.GroupVersionKind
	Served string
}

func (e *VersionNotServedError) Error() string {
	return fmt.Sprintf("version not served: the cluster serves %s %s at %s, not %s; nothing was sent",
		e.GVK.Group, e.GVK.Kind, e.Served, e.GVK.Version)
}

// MutationNotStarted is the evidence the command handlers read: no request
// was sent.
func (e *VersionNotServedError) MutationNotStarted() bool { return true }

// servedAtDeclaredVersion refuses a mapping the Mapper resolved for gvk's kind
// at another version (its fallback to the served version).
func servedAtDeclaredVersion(gvk schema.GroupVersionKind, mapping *meta.RESTMapping) error {
	served := mapping.GroupVersionKind
	if served.Group == gvk.Group && served.Kind == gvk.Kind && served.Version != gvk.Version {
		return &VersionNotServedError{GVK: gvk, Served: served.Version}
	}
	return nil
}

type ResourceManager struct {
	logger        *slog.Logger
	dynamicClient dynamic.Interface
	typedClient   kubernetes.Interface
	apiExtClient  apiextensionsv1.ApiextensionsV1Interface
	restMapper    RESTMappingFunc
	// missCache answers recent no-match lookups without the Mapper (see
	// mappingMissTTL). Every lookup goes through rm.mapping, never restMapper.
	missCache mappingMissCache
	now       func() time.Time // tests; nil is time.Now
	// discoveryReset rediscovers the API past the Mapper's miss rate limit
	// (Mapper.ForceReset). Called when discovery is known to have changed: the
	// agent just applied CRDs, a FreshMapping read needs a real observation, or
	// ConfirmKindAbsent read an Established CRD that discovery did not serve.
	// nil (tests) does nothing.
	discoveryReset func()
	// fallbackForget drops the Mapper's version fallbacks for kinds whose CRD
	// the agent just applied (Mapper.ForgetFallbacks). nil (tests) does nothing.
	fallbackForget func(...schema.GroupKind)
	// metadataClient serves MetadataOnly listings as PartialObjectMetadata
	// (SetMetadataClient). nil (tests) lists the objects and cuts each to its
	// metadata: the same answer, with the whole objects transferred.
	metadataClient metadata.Interface
}

// SetMetadataClient wires the metadata client (client-go/metadata, built from
// the agent's REST config) that serves MetadataOnly listings.
func (rm *ResourceManager) SetMetadataClient(client metadata.Interface) {
	if rm != nil {
		rm.metadataClient = client
	}
}

// SetDiscoveryReset wires the Mapper's ForceReset, so CRDs the agent applies
// resolve at once despite the miss rate limit.
func (rm *ResourceManager) SetDiscoveryReset(reset func()) {
	if rm != nil {
		rm.discoveryReset = reset
	}
}

// SetFallbackForget wires the Mapper's ForgetFallbacks, so a version a
// bundle's CRD adds is looked up again instead of being routed to the version
// the cluster served before.
func (rm *ResourceManager) SetFallbackForget(forget func(...schema.GroupKind)) {
	if rm != nil {
		rm.fallbackForget = forget
	}
}

func (rm *ResourceManager) resetDiscovery() {
	if rm.discoveryReset != nil {
		rm.discoveryReset()
	}
}

func (rm *ResourceManager) forgetFallbacks(kinds ...schema.GroupKind) {
	if rm.fallbackForget != nil && len(kinds) > 0 {
		rm.fallbackForget(kinds...)
	}
}

func NewResourceManager(dynamicClient dynamic.Interface, typedClient kubernetes.Interface, apiExtClient apiextensionsv1.ApiextensionsV1Interface, mapperFunc RESTMappingFunc, logger *slog.Logger) (*ResourceManager, error) {
	if dynamicClient == nil {
		return nil, errors.New("ResourceManager: dynamicClient cannot be nil")
	}
	if typedClient == nil {
		return nil, errors.New("ResourceManager: typedClient cannot be nil")
	}
	if apiExtClient == nil {
		return nil, errors.New("ResourceManager: apiExtClient cannot be nil")
	}
	if mapperFunc == nil {
		return nil, errors.New("ResourceManager: mapperFunc cannot be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &ResourceManager{
		logger:        logger,
		dynamicClient: dynamicClient,
		typedClient:   typedClient,
		apiExtClient:  apiExtClient,
		restMapper:    mapperFunc,
	}, nil
}

// getResourceInterface returns the client for a single, named object. A
// namespaced kind addressed with an empty namespace would otherwise silently get
// the all-namespaces interface, and every verb built on it lies about the
// outcome: Delete becomes an idempotent no-op, Get a "does not exist", Patch a
// "not found for patching" — all from a request the apiserver could not even
// route. Refuse it here, once, for every single-object caller.
//
// The converse is refused too: a namespace on a cluster-scoped kind names an
// object that cannot exist, and dropping it silently made "delete StorageClass
// ns/fast" remove the cluster's only "fast" class.
func (rm *ResourceManager) getResourceInterface(ctx context.Context, gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, error) {
	ri, _, err := rm.resourceInterface(ctx, gvk, namespace, scopeObject)
	return ri, err
}

// getManifestObjectInterface is the single-object variant for manifest
// documents (apply, create). A namespaced document still needs a namespace, but
// metadata.namespace on a cluster-scoped document is ignored (alignObjectScope
// clears it): the document names its object fully either way. A version the
// cluster does not serve for the kind is refused (VersionNotServedError).
func (rm *ResourceManager) getManifestObjectInterface(ctx context.Context, gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, error) {
	ri, _, err := rm.resourceInterface(ctx, gvk, namespace, scopeManifestObject)
	return ri, err
}

// manifestTarget maps a manifest document's kind once and returns the
// interface that addresses its object (getManifestObjectInterface) and a copy
// of the document in the scope that mapping gives (alignObjectScope). The
// document itself is never changed: the pre-flight validates copies and the
// writes send each document as declared (docs/specs/kubernetes-writes.md,
// criterion 4). Every error is a refusal before any request.
func (rm *ResourceManager) manifestTarget(ctx context.Context, obj *unstructured.Unstructured) (dynamic.ResourceInterface, *unstructured.Unstructured, error) {
	ri, mapping, err := rm.resourceInterface(ctx, obj.GroupVersionKind(), obj.GetNamespace(), scopeManifestObject)
	if err != nil {
		return nil, nil, err
	}
	target := obj.DeepCopy()
	alignObjectScope(target, mapping)
	return ri, target, nil
}

// getCollectionInterface is the list/watch variant: there an empty namespace
// legitimately means "across all namespaces".
func (rm *ResourceManager) getCollectionInterface(ctx context.Context, gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, error) {
	ri, _, err := rm.resourceInterface(ctx, gvk, namespace, scopeCollection)
	return ri, err
}

type addressScope int

const (
	scopeCollection addressScope = iota
	scopeObject
	scopeManifestObject
)

// KindNotInstalledError is a write refused because its kind's CRD is not
// installed, with the absence confirmed (ConfirmAbsent) and not just a
// discovery miss. It is raised before any request, so the handlers answer the
// typed refusal (code KIND_NOT_INSTALLED, group and kind) with
// mutation_not_started (docs/specs/object-storage.md, criterion 322).
type KindNotInstalledError struct {
	GVK schema.GroupVersionKind
	Err error
}

func (e *KindNotInstalledError) Error() string { return e.Err.Error() }
func (e *KindNotInstalledError) Unwrap() error { return e.Err }

// MutationNotStarted marks the refusal as proof that nothing was written.
func (e *KindNotInstalledError) MutationNotStarted() bool { return true }

// kindNotInstalledTimeout bounds the CRD read that confirms a mapping miss.
const kindNotInstalledTimeout = 10 * time.Second

// unmappedKindRefusal is the refusal for a kind the mapper could not resolve:
// typed when the mapper said "no such kind" and the CRD read confirms the
// absence, the untyped not-started error of before otherwise (a failed
// discovery, a CRD that exists, a failed read).
func (rm *ResourceManager) unmappedKindRefusal(ctx context.Context, gvk schema.GroupVersionKind, err error, scope addressScope) error {
	unmapped := &unmappedKindError{gvk: gvk, err: err}
	var noKind *meta.NoKindMatchError
	// Reads (list and watch) keep the untyped miss: only a write is refused
	// with the typed error, so no read pays for the CRD lookup.
	if scope == scopeCollection || rm.apiExtClient == nil || !errors.As(err, &noKind) {
		return NotStarted(unmapped)
	}
	ctx, cancel := context.WithTimeout(ctx, kindNotInstalledTimeout)
	defer cancel()
	if ConfirmAbsent(ctx, rm, gvk) != nil {
		return NotStarted(unmapped)
	}
	return &KindNotInstalledError{GVK: gvk, Err: unmapped}
}

// unmappedKindError is a kind the cluster could not map to a resource: one it
// does not know, or a failed discovery.
type unmappedKindError struct {
	gvk schema.GroupVersionKind
	err error
}

func (e *unmappedKindError) Error() string {
	return fmt.Sprintf("error getting REST mapping for GVK %s: %v", e.gvk.String(), e.err)
}

func (e *unmappedKindError) Unwrap() error { return e.err }

// resourceInterface maps gvk once and addresses it in scope, returning the
// mapping with the interface. It refuses before any request; its errors carry
// not-started evidence (NotStartedError) for the write handlers.
func (rm *ResourceManager) resourceInterface(ctx context.Context, gvk schema.GroupVersionKind, namespace string, scope addressScope) (dynamic.ResourceInterface, *meta.RESTMapping, error) {
	mapping, err := rm.mapping(gvk)
	if err != nil {
		return nil, nil, rm.unmappedKindRefusal(ctx, gvk, err, scope)
	}
	// The mapper also answers a lowercase kind ("cephcluster"), which every
	// kind-keyed policy on both sides would otherwise have to match by
	// spelling. A single-object request names its kind canonically or is
	// refused before any request.
	if scope != scopeCollection && mapping.GroupVersionKind.Kind != "" && mapping.GroupVersionKind.Kind != gvk.Kind {
		return nil, nil, NotStarted(fmt.Errorf("kind %q is not canonical: use %q", gvk.Kind, mapping.GroupVersionKind.Kind))
	}
	if scope == scopeManifestObject {
		if err := servedAtDeclaredVersion(gvk, mapping); err != nil {
			return nil, nil, err
		}
	}

	resourceIF := rm.dynamicClient.Resource(mapping.Resource)
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		if namespace != "" {
			return resourceIF.Namespace(namespace), mapping, nil
		}
		if scope != scopeCollection {
			return nil, nil, NotStarted(fmt.Errorf("namespace is required to address namespaced %s", gvk.Kind))
		}
		return resourceIF, mapping, nil
	}
	if namespace != "" && scope == scopeObject {
		return nil, nil, NotStarted(fmt.Errorf("%s is cluster-scoped: namespace %q cannot address it", gvk.Kind, namespace))
	}
	return resourceIF, mapping, nil
}

func (rm *ResourceManager) ListResources(ctx context.Context, gvk schema.GroupVersionKind, options ListOptions) (*unstructured.UnstructuredList, error) {
	if options.FreshMapping {
		rm.forgetMappingMiss(gvk)
		// A real observation: rediscover now, whatever the Mapper's cached
		// discovery says and whatever its miss rate limit.
		rm.resetDiscovery()
	}
	dr, err := rm.getCollectionInterface(ctx, gvk, options.Namespace)
	if err != nil {
		var noKindErr *meta.NoKindMatchError
		if errors.As(err, &noKindErr) {
			return nil, &CRDNotFoundError{GVK: gvk, Err: err}
		}
		return nil, fmt.Errorf("error getting interface for GVK %s for ListResources: %w", gvk.String(), err)
	}

	listOpts := options.MetaV1ListOptions()
	rm.logger.Debug("Listing resources", "gvk", gvk.String(), "namespace", options.Namespace, "selector", listOpts.LabelSelector)
	listPage := dr.List
	if options.PlacementOnly && options.MetadataOnly {
		return nil, fmt.Errorf("PlacementOnly and MetadataOnly cannot both be set for GVK %s", gvk.String())
	}
	if options.MetadataOnly {
		if listPage, err = rm.metadataLister(gvk, options.Namespace, dr); err != nil {
			return nil, fmt.Errorf("error getting the metadata interface for GVK %s for ListResources: %w", gvk.String(), err)
		}
	} else if options.PlacementOnly && gvk == corePodGVK {
		listPage = rm.podPlacementLister(options.Namespace)
	}
	var list *unstructured.UnstructuredList
	if options.SinglePage {
		list, err = listPage(ctx, listOpts)
	} else {
		list, err = listAllPages(ctx, listPage, listOpts, listBudget{maxBytes: options.MaxBytes, pageBytes: options.PageBytes}, gvk.String())
	}
	if err != nil {
		return nil, fmt.Errorf("error listing resources GVK %s in namespace '%s': %w", gvk.String(), options.Namespace, err)
	}
	if list == nil {
		return nil, fmt.Errorf("error listing resources GVK %s in namespace '%s': %w", gvk.String(), options.Namespace, ErrNilPage)
	}

	rm.logger.Debug("Found resources", "gvk", gvk.String(), "namespace", options.Namespace, "count", len(list.Items))
	return list, nil
}

// metadataLister is the list call of a MetadataOnly listing of gvk in
// namespace. With the metadata client the apiserver answers
// PartialObjectMetadataList; without one (tests) objects lists the whole
// objects and each is cut to its metadata. Either way an item holds only
// apiVersion, kind and metadata, and a page keeps its resourceVersion and
// continue token.
func (rm *ResourceManager) metadataLister(gvk schema.GroupVersionKind, namespace string, objects dynamic.ResourceInterface) (func(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error), error) {
	if rm.metadataClient == nil {
		return func(ctx context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
			page, err := objects.List(ctx, opts)
			if err != nil || page == nil {
				return page, err
			}
			for i := range page.Items {
				objectMeta, _ := page.Items[i].Object["metadata"].(map[string]interface{})
				page.Items[i].Object = metadataObject(gvk, objectMeta)
			}
			return page, nil
		}, nil
	}
	mapping, err := rm.mapping(gvk)
	if err != nil {
		return nil, err
	}
	resource := rm.metadataClient.Resource(mapping.Resource)
	var lister metadata.ResourceInterface = resource
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace && namespace != "" {
		lister = resource.Namespace(namespace)
	}
	return func(ctx context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		page, err := lister.List(ctx, opts)
		if err != nil || page == nil {
			return nil, err
		}
		out := &unstructured.UnstructuredList{Object: map[string]interface{}{}, Items: make([]unstructured.Unstructured, 0, len(page.Items))}
		out.SetResourceVersion(page.ResourceVersion)
		out.SetContinue(page.Continue)
		for i := range page.Items {
			objectMeta, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&page.Items[i].ObjectMeta)
			if err != nil {
				return nil, fmt.Errorf("converting the metadata of %s %s/%s: %w", gvk.Kind, page.Items[i].Namespace, page.Items[i].Name, err)
			}
			out.Items = append(out.Items, unstructured.Unstructured{Object: metadataObject(gvk, objectMeta)})
		}
		return out, nil
	}, nil
}

// metadataObject is an object of kind gvk that holds only objectMeta.
func metadataObject(gvk schema.GroupVersionKind, objectMeta map[string]interface{}) map[string]interface{} {
	obj := map[string]interface{}{"apiVersion": gvk.GroupVersion().String(), "kind": gvk.Kind}
	if objectMeta != nil {
		obj["metadata"] = objectMeta
	}
	return obj
}

// MaxPagedListBytes bounds retained serialized data, not the number of resources.
// Callers with larger inventories use SinglePage and consume pages incrementally.
const MaxPagedListBytes = 64 << 20

// ListBudgetError is a listing that the page taking it past its byte budget
// ended (ListOptions.MaxBytes); it returns no items.
type ListBudgetError struct {
	GVK   string
	Limit int
}

func (e *ListBudgetError) Error() string {
	return fmt.Sprintf("list of %s exceeded the %d-byte budget; use streaming pages", e.GVK, e.Limit)
}

// listBudget is what listAllPages may retain: ListOptions.MaxBytes, counted
// by ListOptions.PageBytes when set. Its zero value is MaxPagedListBytes of
// retained estimate.
type listBudget struct {
	maxBytes  int
	pageBytes func([]unstructured.Unstructured) int
}

// defaultListPageLimit is the page size listAllPages asks for when the caller
// set none. Without a Limit the apiserver answers in one response, so neither
// the continue-token paging nor the byte budget between pages ever runs.
const defaultListPageLimit = 500

func listAllPages(ctx context.Context, list func(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error), opts metav1.ListOptions, budget listBudget, gvk string) (*unstructured.UnstructuredList, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	if opts.Limit <= 0 {
		opts.Limit = defaultListPageLimit
	}
	limit := budget.maxBytes
	if limit <= 0 {
		limit = MaxPagedListBytes
	}
	var out *unstructured.UnstructuredList
	retained, counted := 0, 0
	err := ForEachPage(ctx, opts, list, func(page *unstructured.UnstructuredList) error {
		if budget.pageBytes != nil {
			counted += budget.pageBytes(page.Items)
		}
		retained += retainedPageBytes(page.Items)
		if budget.pageBytes == nil {
			counted = retained
		}
		if counted > limit {
			return &ListBudgetError{GVK: gvk, Limit: limit}
		}
		if retained > MaxPagedListBytes {
			return &ListBudgetError{GVK: gvk, Limit: MaxPagedListBytes}
		}
		if out == nil {
			out = page
		} else {
			out.Items = append(out.Items, page.Items...)
		}
		return nil
	})
	if IsPagingRefusal(err) {
		return nil, fmt.Errorf("list of %s: %w", gvk, err)
	}
	if err != nil {
		return nil, err
	}
	out.SetContinue("")
	return out, nil
}

// retainedPageBytes estimates the bytes a page keeps, plus a fixed per-object
// overhead, without re-serializing it (see EstimateJSONBytes).
func retainedPageBytes(items []unstructured.Unstructured) int {
	used := 0
	for i := range items {
		used += EstimateJSONBytes(items[i].Object) + 256
	}
	return used
}

// WatchResources starts a watcher for a specific resource type
func (rm *ResourceManager) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, options ListOptions) (watch.Interface, error) {
	dr, err := rm.getCollectionInterface(ctx, gvk, options.Namespace)
	if err != nil {
		var noKindErr *meta.NoKindMatchError
		if errors.As(err, &noKindErr) {
			return nil, &CRDNotFoundError{GVK: gvk, Err: err}
		}
		return nil, fmt.Errorf("error getting interface for GVK %s for WatchResources: %w", gvk.String(), err)
	}

	listOpts := options.MetaV1ListOptions()
	listOpts.AllowWatchBookmarks = options.AllowWatchBookmarks
	if options.ResourceVersion != "" {
		listOpts.ResourceVersion = options.ResourceVersion
	} else if options.StartFromNow {
		// One cheap Limit:1 list purely for the collection's resourceVersion — a
		// watch opened without one replays ADDED for every existing object. On
		// failure fall through with an empty resourceVersion: the replay is
		// wasteful, never wrong, so a probe blip must not cost us the watch.
		probeOpts := listOpts
		probeOpts.Limit = 1
		probeOpts.Continue = ""
		if probe, perr := dr.List(ctx, probeOpts); perr != nil {
			rm.logger.Warn("could not resolve resourceVersion for watch; falling back to a replaying watch",
				"gvk", gvk.String(), "namespace", options.Namespace, "error", perr)
		} else {
			listOpts.ResourceVersion = probe.GetResourceVersion()
		}
	}
	rm.logger.Debug("Starting watch for resources", "gvk", gvk.String(), "namespace", options.Namespace, "selector", listOpts.LabelSelector)

	watcher, err := dr.Watch(ctx, listOpts)
	if err != nil {
		return nil, fmt.Errorf("error starting watch for resources GVK %s in namespace '%s': %w", gvk.String(), options.Namespace, err)
	}

	return &startedWatch{Interface: watcher, resourceVersion: listOpts.ResourceVersion}, nil
}

// startedWatch remembers the resourceVersion a watch was opened at, so a caller
// that asked for StartFromNow can resume a later watch from it even when this
// one delivers no event.
type startedWatch struct {
	watch.Interface
	resourceVersion string
}

// WatchStartResourceVersion returns the resourceVersion a watch from
// WatchResources was opened at, or "" when it is unknown (a replaying watch, or
// a watch from another implementation).
func WatchStartResourceVersion(w watch.Interface) string {
	if s, ok := w.(*startedWatch); ok {
		return s.resourceVersion
	}
	return ""
}

// fieldManagerName is the field manager of every write a Cefiro feature makes,
// so that ownership of fields it sets is tracked consistently across
// re-applies. Kubernetes records a create or patch as this manager's Update
// operation and an apply as its Apply operation: two different managers to
// Server-Side Apply, reconciled by migrateOwnership.
const fieldManagerName = "cefiro-storage-agent"

// editorFieldManagerName is the field manager of the generic editor's applies
// and patches. Sharing cefiro-storage-agent made a partial editor manifest prune every
// field a feature had applied, a feature re-apply prune the editor's, and a
// feature apply migrate an editor patch's fields as the agent's own and
// overwrite them (docs/specs/kubernetes-writes.md, criteria 29 and 52).
const editorFieldManagerName = "cefiro-editor"

// manifestMode is how a manifest's documents are written.
type manifestMode struct {
	// createOnly creates and never updates (create_yaml_request).
	createOnly bool
	// manager is the field manager of an apply and of its dry-run.
	manager string
}

var (
	featureApply  = manifestMode{manager: fieldManagerName}
	featureCreate = manifestMode{createOnly: true, manager: fieldManagerName}
	editorApply   = manifestMode{manager: editorFieldManagerName}
)

// AppliedResource is the per-object outcome of an ApplyManifest call.
type AppliedResource struct {
	Group     string `json:"group"`
	Version   string `json:"version"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
	// Operation is "applied" on success, or empty when Error is set.
	Operation string `json:"operation,omitempty"`
	Error     string `json:"error,omitempty"`
	// Unowned marks a document this command created whose CSI installation
	// ownership was not established (docs/specs/kubernetes-writes.md,
	// criterion 6): the object exists, and Error says why it is not owned.
	// Its own write did not fail. It is not part of json_output.
	Unowned bool `json:"-"`
}

// ApplyManifest splits a multi-document YAML manifest and applies it as a unit
// with a server-side dry-run pre-flight: every document is validated against the
// API server first, and the real apply runs ONLY if the whole bundle validates.
// This prevents leaving a half-applied bundle behind when some document is
// invalid (bad schema, missing RBAC, ...). The dry-run tolerates ordering
// dependencies the bundle itself satisfies (a namespace or CRD that the bundle
// creates), since those cannot exist yet at validation time.
//
// On a clean run a per-object result is returned (so partial runtime failures
// remain visible). If the pre-flight fails, nothing is applied and an error that
// lists the offending documents is returned with no results.
func (rm *ResourceManager) ApplyManifest(ctx context.Context, manifest []byte) ([]AppliedResource, error) {
	return rm.applyManifest(ctx, manifest, featureApply)
}

// CreateManifest never updates an existing object, including one created after preflight.
func (rm *ResourceManager) CreateManifest(ctx context.Context, manifest []byte) ([]AppliedResource, error) {
	return rm.applyManifest(ctx, manifest, featureCreate)
}

// ApplyEditorManifest is ApplyManifest for the generic editor: the same
// pre-flight and apply under the editor's own field manager, and never a
// migration of the agent's ownership.
func (rm *ResourceManager) ApplyEditorManifest(ctx context.Context, manifest []byte) ([]AppliedResource, error) {
	return rm.applyManifest(ctx, manifest, editorApply)
}

func (rm *ResourceManager) applyManifest(ctx context.Context, manifest []byte, mode manifestMode) ([]AppliedResource, error) {
	docs, decodeErrs := decodeManifestDocuments(ctx, manifest)
	if len(docs) == 0 && len(decodeErrs) == 0 {
		return nil, NotStarted(fmt.Errorf("manifest contained no valid Kubernetes documents"))
	}
	if len(decodeErrs) > 0 {
		// A bundle that does not decode is refused whole before any request,
		// not even a dry-run (docs/specs/kubernetes-writes.md, criterion 57).
		return nil, NotStarted(preflightError(decodeErrs))
	}

	// Apply Namespaces first, then CRDs, then everything else. The real apply
	// runs in this order, so a CR listed before its in-bundle CRD (or a resource
	// before its namespace) no longer passes pre-flight only to fail mid-apply
	// and leave the bundle half-applied.
	sortByApplyPriority(docs)

	bundleNS, bundleCRD, defaultNS := rm.bundleScopeHints(docs)

	// Namespaced documents that omit metadata.namespace (a common `helm template`
	// gotcha) would otherwise be created at the cluster scope and rejected with
	// HTTP 405. Default them to the bundle's namespace before anything runs.
	for _, obj := range docs {
		rm.applyDefaultNamespace(obj, defaultNS)
	}

	preflight, migrated, absent := rm.preflightManifestTyped(ctx, docs, bundleNS, bundleCRD, mode)
	if len(preflight) > 0 {
		err := preflightError(preflight)
		if absent != nil && !migrated {
			// The first document whose CRD is confirmed absent names the kind.
			return nil, &KindNotInstalledError{GVK: absent.GVK, Err: err}
		}
		if migrated {
			// The pre-flight moved the agent's own ownership of an object
			// (criterion 51): no field changed value, but it was a write.
			return nil, err
		}
		// Only dry-run requests were sent (docs/specs/kubernetes-writes.md,
		// criterion 19).
		return nil, NotStarted(err)
	}

	results, created := rm.applyManifestDocuments(ctx, docs, defaultNS, mode)
	if mode.createOnly {
		rm.bindCreatedCSIOwnership(ctx, created, results)
	}
	return results, nil
}

// preflightError reports the documents a pre-flight refused, the first five
// by name.
func preflightError(failures []string) error {
	shown := failures
	if len(shown) > 5 {
		shown = shown[:5]
	}
	return fmt.Errorf("pre-flight validation failed for %d document(s); nothing was applied: %s",
		len(failures), strings.Join(shown, "; "))
}

// preflightManifestTyped dry-runs every document. A feature apply whose dry-runs
// fail only on conflicts with the agent's own Update ownership (what its
// creates and patches recorded) then moves that ownership to its Apply
// manager on each such document and dry-runs those again. Any other failure in
// the bundle, such as another document's conflict with another manager, and
// every conflict of an editor apply, refuses the bundle before any migration:
// nothing is written (docs/specs/kubernetes-writes.md, criterion 51; a bundle
// that does not decode never gets here, criterion 57). It also returns whether
// it attempted a migration, the one write a pre-flight may make: from then on
// a document may have been written, whatever the outcome.
//
// It also returns the first document's refusal for a kind whose CRD is confirmed
// absent, or nil.
func (rm *ResourceManager) preflightManifestTyped(ctx context.Context, docs []*unstructured.Unstructured, bundleNS map[string]bool, bundleCRD map[schema.GroupKind]bool, mode manifestMode) ([]string, bool, *KindNotInstalledError) {
	dryRunErrs := make([]error, len(docs))
	forEachDocument(docs, func(i int, obj *unstructured.Unstructured) {
		dryRunErrs[i] = rm.dryRunObject(ctx, obj, bundleNS, bundleCRD, mode)
	})
	migrated := false
	if mode == featureApply && onlyOwnConflictsFailed(dryRunErrs) {
		// Every failed document is migrated, so one failure is an attempt.
		migrated = slices.ContainsFunc(dryRunErrs, func(err error) bool { return err != nil })
		forEachDocument(docs, func(i int, obj *unstructured.Unstructured) {
			if dryRunErrs[i] == nil {
				return
			}
			if migrateErr := rm.migrateLiveOwnership(ctx, obj); migrateErr != nil {
				// The dry run's error classifies the apply; the migration's is detail.
				dryRunErrs[i] = fmt.Errorf("%w; moving the agent's own ownership to its apply manager failed: %v", dryRunErrs[i], migrateErr) //nolint:errorlint // see above
				return
			}
			dryRunErrs[i] = rm.dryRunObject(ctx, obj, bundleNS, bundleCRD, mode)
		})
	}
	var preflight []string
	var absent *KindNotInstalledError
	for i, err := range dryRunErrs {
		if err != nil {
			gvk := docs[i].GetObjectKind().GroupVersionKind()
			preflight = append(preflight, fmt.Sprintf("%s/%s: %s", gvk.Kind, docs[i].GetName(), err.Error()))
			var typed *KindNotInstalledError
			if absent == nil && errors.As(err, &typed) {
				absent = typed
			}
		}
	}
	return preflight, migrated, absent
}

// forEachDocument runs fn for every document, at most applyConcurrency at a
// time, and returns when all have finished.
func forEachDocument(docs []*unstructured.Unstructured, fn func(int, *unstructured.Unstructured)) {
	var group errgroup.Group
	group.SetLimit(applyConcurrency)
	for i, obj := range docs {
		group.Go(func() error {
			fn(i, obj)
			return nil
		})
	}
	_ = group.Wait()
}

// onlyOwnConflictsFailed reports whether every failed dry-run is a conflict
// with the agent's own Update ownership alone.
func onlyOwnConflictsFailed(errs []error) bool {
	for _, err := range errs {
		if err != nil && !onlyOwnUpdateConflicts(err) {
			return false
		}
	}
	return true
}

func (rm *ResourceManager) applyManifestDocuments(ctx context.Context, docs []*unstructured.Unstructured, defaultNS string, mode manifestMode) ([]AppliedResource, []*unstructured.Unstructured) {
	results := make([]AppliedResource, len(docs))
	created := make([]*unstructured.Unstructured, len(docs))
	for start := 0; start < len(docs); {
		end := applyPriorityEnd(docs, start)
		rm.applyPriorityGroup(ctx, docs, created, results, start, end, mode)
		if applyPriority(docs[start]) == priorityCRD {
			// One crdEstablishTimeout bounds both waits.
			waitCtx, cancel := context.WithTimeout(ctx, crdEstablishTimeout)
			// Only a CRD that applied can come to be served, or be waited for.
			var applied []*unstructured.Unstructured
			for i := start; i < end; i++ {
				if results[i].Error == "" {
					applied = append(applied, docs[i])
				}
			}
			rm.waitForCRDsEstablished(waitCtx, applied)
			// The pre-flight looked the bundle's own kinds up before their CRDs
			// existed; those misses are remembered. Drop them, or the CRs below
			// would be refused as unknown kinds for mappingMissTTL. A version
			// those CRDs add was resolved to the one served before; drop that
			// too, or the CRs would be refused as at a version not served.
			rm.forgetMappingMisses()
			rm.forgetFallbacks(crdKinds(docs[start:end])...)
			// The Mapper's delegate predates these CRDs, and it rediscovers
			// for a miss only when its cached discovery already serves the
			// kind: rediscover now, so the CRDs just established are seen.
			rm.resetDiscovery()
			rm.waitForBundleKinds(waitCtx, applied, docs[end:])
			cancel()
			for _, obj := range docs[end:] {
				rm.applyDefaultNamespace(obj, defaultNS)
			}
		}
		start = end
	}
	return results, created
}

func applyPriorityEnd(docs []*unstructured.Unstructured, start int) int {
	end := start
	for end < len(docs) && applyPriority(docs[end]) == applyPriority(docs[start]) {
		end++
	}
	return end
}

func (rm *ResourceManager) applyPriorityGroup(ctx context.Context, docs, created []*unstructured.Unstructured, results []AppliedResource, start, end int, mode manifestMode) {
	forEachDocument(docs[start:end], func(offset int, obj *unstructured.Unstructured) {
		i := start + offset
		gvk := obj.GetObjectKind().GroupVersionKind()
		entry := AppliedResource{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind, Namespace: obj.GetNamespace(), Name: obj.GetName()}
		var applyErr error
		if mode.createOnly {
			created[i], applyErr = rm.createObject(ctx, obj)
		} else {
			_, applyErr = rm.applyObject(ctx, obj, mode.manager)
		}
		if applyErr != nil {
			entry.Error = applyErr.Error()
		} else {
			entry.Operation = "applied"
		}
		results[i] = entry
	})
}

// alignObjectScope clears metadata.namespace on a cluster-scoped document. It
// is meaningless there (the apiserver drops it, kubectl ignores it); clearing
// it keeps the request and the body in agreement, which a strict apiserver or
// client checks.
func alignObjectScope(obj *unstructured.Unstructured, mapping *meta.RESTMapping) {
	if mapping.Scope.Name() != meta.RESTScopeNameNamespace && obj.GetNamespace() != "" {
		obj.SetNamespace("")
	}
}

// crdEstablishTimeout bounds the per-apply wait for a bundle's CRDs to become
// usable: Established, then served by discovery (waitForBundleKinds). Exceeding
// it is not fatal: the CRs are attempted anyway and fail with their own error
// (an unknown kind, or a version not served), and a per-object error is more
// useful than failing the whole bundle.
const crdEstablishTimeout = 60 * time.Second

// crdDiscoveryPoll is how often the waits for a bundle's CRDs look again.
const crdDiscoveryPoll = 200 * time.Millisecond

// waitForCRDsEstablished blocks until every CustomResourceDefinition among docs
// reports Established or the context ends. The caller passes only the CRDs
// that applied and bounds the wait with crdEstablishTimeout: a CRD whose apply
// failed is not waited for, or its failure would hold the bundle's custom
// resources for the whole budget.
//
// A NotFound is terminal rather than retried: Get is a quorum read, so a CRD we
// just applied and cannot read is genuinely absent — there is nothing to wait
// for, and its CRs will fail with their own clear error.
func (rm *ResourceManager) waitForCRDsEstablished(ctx context.Context, docs []*unstructured.Unstructured) {
	forEachDocument(docs, func(_ int, doc *unstructured.Unstructured) {
		name := doc.GetName()
		for {
			crd, err := rm.apiExtClient.CustomResourceDefinitions().Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				if k8serrors.IsNotFound(err) {
					return
				}
			} else if crdEstablished(crd) {
				return
			}
			select {
			case <-ctx.Done():
				rm.logger.Warn("CRD not Established before timeout; its custom resources may fail to apply",
					"crd", name)
				return
			case <-time.After(crdDiscoveryPoll):
			}
		}
	})
}

// waitForBundleKinds blocks until discovery serves every custom resource of
// rest whose CRD is among crds (the bundle's CRDs that applied) and serves the
// version it declares, at that version, or ctx ends
// (docs/specs/kubernetes-writes.md, criterion 31).
// Established does not mean discovery lists the kind: the apiextensions
// discovery controller adds it asynchronously, maybe on another apiserver.
// A lookup that missed would be remembered for mappingMissTTL, and the Mapper
// rediscovers for a miss only when its cached discovery already serves the
// kind, so each attempt drops the remembered miss and the version fallback and
// rediscovers the API.
func (rm *ResourceManager) waitForBundleKinds(ctx context.Context, crds, rest []*unstructured.Unstructured) {
	served := crdServedVersions(crds)
	pending := map[schema.GroupVersionKind]bool{}
	for _, obj := range rest {
		if gvk := obj.GroupVersionKind(); served[gvk] {
			pending[gvk] = true
		}
	}
	for {
		for gvk := range pending {
			rm.forgetMappingMiss(gvk)
			if mapping, err := rm.mapping(gvk); err == nil && servedAtDeclaredVersion(gvk, mapping) == nil {
				delete(pending, gvk)
			}
		}
		if len(pending) == 0 {
			return
		}
		select {
		case <-ctx.Done():
			for gvk := range pending {
				rm.logger.Warn("Discovery does not serve a kind whose CRD the bundle applied; its custom resources may fail to apply",
					"gvk", gvk.String())
			}
			return
		case <-time.After(crdDiscoveryPoll):
		}
		kinds := make([]schema.GroupKind, 0, len(pending))
		for gvk := range pending {
			kinds = append(kinds, gvk.GroupKind())
		}
		rm.forgetFallbacks(kinds...)
		rm.resetDiscovery()
	}
}

// crdGroupKind is the kind of a real CustomResourceDefinition document; a
// look-alike kind of another group defines nothing.
var crdGroupKind = schema.GroupKind{Group: "apiextensions.k8s.io", Kind: "CustomResourceDefinition"}

// namespaceGroupKind is the core Namespace; a look-alike kind of another group
// names no namespace.
var namespaceGroupKind = schema.GroupKind{Kind: "Namespace"}

// crdKinds returns the kinds the CustomResourceDefinition documents define.
func crdKinds(crds []*unstructured.Unstructured) []schema.GroupKind {
	var kinds []schema.GroupKind
	for _, crd := range crds {
		if crd.GroupVersionKind().GroupKind() != crdGroupKind {
			continue
		}
		group, _, _ := unstructured.NestedString(crd.Object, "spec", "group")
		kind, _, _ := unstructured.NestedString(crd.Object, "spec", "names", "kind")
		if group != "" && kind != "" {
			kinds = append(kinds, schema.GroupKind{Group: group, Kind: kind})
		}
	}
	return kinds
}

// crdServedVersions returns every kind and version the CustomResourceDefinition
// documents declare served.
func crdServedVersions(crds []*unstructured.Unstructured) map[schema.GroupVersionKind]bool {
	served := map[schema.GroupVersionKind]bool{}
	for _, crd := range crds {
		if crd.GroupVersionKind().GroupKind() != crdGroupKind {
			continue
		}
		group, _, _ := unstructured.NestedString(crd.Object, "spec", "group")
		kind, _, _ := unstructured.NestedString(crd.Object, "spec", "names", "kind")
		versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
		for _, v := range versions {
			version, _ := v.(map[string]any)
			name, _, _ := unstructured.NestedString(version, "name")
			isServed, _, _ := unstructured.NestedBool(version, "served")
			if group != "" && kind != "" && name != "" && isServed {
				served[schema.GroupVersionKind{Group: group, Version: name, Kind: kind}] = true
			}
		}
	}
	return served
}

func crdEstablished(crd *apiextv1.CustomResourceDefinition) bool {
	for _, c := range crd.Status.Conditions {
		if c.Type == apiextv1.Established && c.Status == apiextv1.ConditionTrue {
			return true
		}
	}
	return false
}

// applyConcurrency bounds parallel API-server requests during ApplyManifest.
// ponytail: fixed at 8; make it configurable if a customer apiserver chokes.
const applyConcurrency = 8

// sortByApplyPriority stably orders documents so Namespaces apply before CRDs
// before everything else — the dependency order a self-contained bundle needs.
func sortByApplyPriority(docs []*unstructured.Unstructured) {
	sort.SliceStable(docs, func(i, j int) bool { return applyPriority(docs[i]) < applyPriority(docs[j]) })
}

// Apply priority classes: a self-contained bundle's dependency order.
const (
	priorityNamespace = 0
	priorityCRD       = 1
	priorityRest      = 2
)

// applyPriority matches group and kind: a look-alike Namespace or
// CustomResourceDefinition of another group is an ordinary document.
func applyPriority(obj *unstructured.Unstructured) int {
	switch obj.GetObjectKind().GroupVersionKind().GroupKind() {
	case namespaceGroupKind:
		return priorityNamespace
	case crdGroupKind:
		return priorityCRD
	default:
		return priorityRest
	}
}

// decodeManifestDocuments splits a multi-document manifest into valid objects,
// returning a parallel list of human-readable errors for documents that are
// missing kind/name. It stops at the first document that cannot be decoded,
// and when ctx ends, with that error last: any error refuses the whole
// bundle, and the decoder may return the same error forever (encoding/json's
// is sticky once a JSON stream decoded two objects) (criterion 57).
func decodeManifestDocuments(ctx context.Context, manifest []byte) ([]*unstructured.Unstructured, []string) {
	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(manifest), 4096)
	docs := make([]*unstructured.Unstructured, 0)
	var errs []string
	for {
		if err := ctx.Err(); err != nil {
			return docs, append(errs, "manifest decoding stopped: "+err.Error())
		}
		obj := &unstructured.Unstructured{}
		if err := decoder.Decode(obj); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return docs, append(errs, "failed to decode document: "+err.Error())
		}
		if len(obj.Object) == 0 {
			continue
		}
		if obj.GetKind() == "List" {
			// A List is not one object, and the agent does not unpack its
			// items (docs/specs/kubernetes-writes.md, criterion 58).
			errs = append(errs, resourcepolicy.ErrListManifest.Error())
			continue
		}
		if obj.GetObjectKind().GroupVersionKind().Kind == "" || obj.GetName() == "" {
			errs = append(errs, "document missing kind or metadata.name")
			continue
		}
		docs = append(docs, obj)
	}
	return docs, errs
}

// bundleScopeHints inspects the bundle to learn which namespaces and CRDs it
// creates itself (so the dry-run can tolerate them not existing yet) and the
// default namespace to assign to namespaced documents that omit one (the single
// Namespace object the bundle prepends).
func (rm *ResourceManager) bundleScopeHints(docs []*unstructured.Unstructured) (namespaces map[string]bool, crdKinds map[schema.GroupKind]bool, defaultNS string) {
	namespaces = map[string]bool{}
	crdKinds = map[schema.GroupKind]bool{}
	nsCount := 0
	for _, obj := range docs {
		// Only a core Namespace names a namespace, and only an apiextensions
		// CustomResourceDefinition defines a kind: a look-alike custom kind must
		// never steer where namespace-less documents land, nor excuse an
		// unknown kind in the pre-flight (criteria 4 and 33).
		gk := obj.GetObjectKind().GroupVersionKind().GroupKind()
		if gk.Group == namespaceGroupKind.Group && strings.EqualFold(gk.Kind, namespaceGroupKind.Kind) {
			gk = namespaceGroupKind
		}
		switch gk {
		case namespaceGroupKind:
			namespaces[obj.GetName()] = true
			nsCount++
			if nsCount == 1 {
				defaultNS = obj.GetName()
			}
		case crdGroupKind:
			group, _, _ := unstructured.NestedString(obj.Object, "spec", "group")
			kind, _, _ := unstructured.NestedString(obj.Object, "spec", "names", "kind")
			if group != "" && kind != "" {
				crdKinds[schema.GroupKind{Group: group, Kind: kind}] = true
			}
		}
	}
	if nsCount != 1 {
		// Ambiguous (or none): don't guess a default namespace.
		defaultNS = ""
	}
	return namespaces, crdKinds, defaultNS
}

// applyDefaultNamespace sets a namespaced object's namespace to defaultNS when it
// is missing. Cluster-scoped objects and objects that already declare a
// namespace are left untouched. Unknown kinds (e.g. a CR whose CRD is in the
// same bundle) are skipped — those carry their own namespace in the bundle.
func (rm *ResourceManager) applyDefaultNamespace(obj *unstructured.Unstructured, defaultNS string) {
	if defaultNS == "" || obj.GetNamespace() != "" {
		return
	}
	mapping, err := rm.mapping(obj.GetObjectKind().GroupVersionKind())
	if err != nil {
		return
	}
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		obj.SetNamespace(defaultNS)
	}
}

// ownUpdateConflictPrefix starts the cause Kubernetes gives for a conflict with
// the agent's own Update ownership of the object itself: the quoted manager
// name, then "using <apiVersion>" (managedfields printManager). Ownership on a
// subresource reads `with subresource` before "using", an Apply manager has no
// "using", and %q quoting keeps another manager's name from spelling this.
const ownUpdateConflictPrefix = `conflict with "` + fieldManagerName + `" using `

// onlyOwnUpdateConflicts reports whether err is an apply conflict every cause
// of which is the agent's own Update ownership.
func onlyOwnUpdateConflicts(err error) bool {
	var apiStatus k8serrors.APIStatus
	if !errors.As(err, &apiStatus) {
		return false
	}
	status := apiStatus.Status()
	if status.Reason != metav1.StatusReasonConflict || status.Details == nil || len(status.Details.Causes) == 0 {
		return false
	}
	for _, cause := range status.Details.Causes {
		if cause.Type != metav1.CauseTypeFieldManagerConflict || !strings.HasPrefix(cause.Message, ownUpdateConflictPrefix) {
			return false
		}
	}
	return true
}

// migrateLiveOwnership reads the object a document names and migrates the
// agent's ownership of it, pinned to what it read (again after a lost race).
func (rm *ResourceManager) migrateLiveOwnership(ctx context.Context, obj *unstructured.Unstructured) error {
	dr, err := rm.getManifestObjectInterface(ctx, obj.GroupVersionKind(), obj.GetNamespace())
	if err != nil {
		return err
	}
	live, err := dr.Get(ctx, obj.GetName(), metav1.GetOptions{})
	if err != nil {
		return err
	}
	_, _, err = rm.migrateOwnershipRetrying(ctx, dr, live)
	return err
}

// ownershipMigrationAttempts bounds the ownership migrations of one object:
// after one whose pin lost a race with another writer, the object is read
// again and the migration retried pinned to what that read returned.
const ownershipMigrationAttempts = 3

// errOwnershipMigrationRaced is the migration's error once every attempt lost
// its race: the object kept changing, and a later retry may succeed.
var errOwnershipMigrationRaced = errors.New("the object changed during the ownership migration; retry")

// migrateOwnershipRetrying migrates the ownership of obj and, when another
// writer changed the object between the read and the pinned patch (409, or
// 422 from the failed test), reads it again and retries pinned to that read,
// up to ownershipMigrationAttempts in all. It never migrates another object:
// a read that returns another UID stops it. raced reports whether any attempt
// lost a race, so the object changed after obj was read.
func (rm *ResourceManager) migrateOwnershipRetrying(ctx context.Context, dr dynamic.ResourceInterface, obj *unstructured.Unstructured) (migrated *unstructured.Unstructured, raced bool, err error) {
	current := obj
	for attempt := 1; ; attempt++ {
		migrated, err = rm.migrateOwnership(ctx, dr, current)
		if err == nil || !ownershipPinLost(err) {
			return migrated, attempt > 1, err
		}
		if attempt == ownershipMigrationAttempts {
			// Raced classifies it; wrapping the last conflict too would read as one.
			return nil, true, fmt.Errorf("%s %s/%s: %w (%d attempts; last: %v)", obj.GetKind(), obj.GetNamespace(), obj.GetName(), errOwnershipMigrationRaced, attempt, err) //nolint:errorlint // see above
		}
		current, err = dr.Get(ctx, obj.GetName(), metav1.GetOptions{})
		if err != nil {
			return nil, true, fmt.Errorf("re-read %s %s/%s for the ownership migration: %w", obj.GetKind(), obj.GetNamespace(), obj.GetName(), err)
		}
		if current.GetUID() != obj.GetUID() {
			return nil, true, fmt.Errorf("%s %s/%s was replaced during the ownership migration; retry", obj.GetKind(), obj.GetNamespace(), obj.GetName())
		}
	}
}

// ownershipPinLost reports whether a migration patch failed because the
// object changed after it was read: a 409, or the 422 the API server answers
// when the patch's test of the resourceVersion fails.
func ownershipPinLost(err error) bool {
	return k8serrors.IsConflict(err) || k8serrors.IsInvalid(err)
}

// migrateOwnership moves the agent's own Update ownership of obj into its
// Apply manager with one JSON patch (csaupgrade). The patch tests obj's UID and
// resourceVersion, so it applies only to the object the caller created or
// read, and replaces nothing but managedFields: no field changes value, and
// another manager's entry is kept as it is. It returns the patched object, or
// obj when the agent holds no Update ownership of it.
func (rm *ResourceManager) migrateOwnership(ctx context.Context, dr dynamic.ResourceInterface, obj *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	upgrade, err := csaupgrade.UpgradeManagedFieldsPatch(obj, sets.New(fieldManagerName), fieldManagerName)
	if err != nil || upgrade == nil {
		return obj, err
	}
	if obj.GetUID() == "" || obj.GetResourceVersion() == "" {
		return nil, fmt.Errorf("%s %q has no UID or resourceVersion to pin the ownership migration to", obj.GetKind(), obj.GetName())
	}
	var ops []json.RawMessage
	if err := json.Unmarshal(upgrade, &ops); err != nil {
		return nil, err
	}
	patch, err := pinnedPatch(string(obj.GetUID()), obj.GetResourceVersion(), toAnySlice(ops)...)
	if err != nil {
		return nil, err
	}
	migrated, err := dr.Patch(ctx, obj.GetName(), types.JSONPatchType, patch, metav1.PatchOptions{FieldManager: fieldManagerName})
	if err != nil {
		return nil, fmt.Errorf("migrate field ownership of %s %s/%s: %w", obj.GetKind(), obj.GetNamespace(), obj.GetName(), err)
	}
	rm.logger.Info("Moved the agent's own update ownership to its apply manager",
		"kind", obj.GetKind(), "namespace", obj.GetNamespace(), "name", obj.GetName())
	return migrated, nil
}

// pinnedPatch encodes a JSON patch that first tests metadata.uid and
// metadata.resourceVersion and then applies ops, so the write fails when the
// object was replaced or changed since it was read. Every JSON patch that
// guards ownership, finalizer removal or CSI labels is built here.
func pinnedPatch(uid, resourceVersion string, ops ...any) ([]byte, error) {
	patch := make([]any, 0, len(ops)+2)
	patch = append(patch,
		map[string]any{"op": "test", "path": "/metadata/uid", "value": uid},
		map[string]any{"op": "test", "path": "/metadata/resourceVersion", "value": resourceVersion},
	)
	return json.Marshal(append(patch, ops...))
}

func toAnySlice(ops []json.RawMessage) []any {
	out := make([]any, len(ops))
	for i, op := range ops {
		out[i] = op
	}
	return out
}

// dryRunObject validates the same SSA operation used for real application
// (or Create in create-only mode), and tolerates the
// two ordering dependencies a bundle satisfies on its own: the target namespace
// not existing yet, and a CRD the bundle itself defines not being installed yet
// or not serving the document's version yet. It validates a copy: the apply
// writes the document as declared (criterion 4).
func (rm *ResourceManager) dryRunObject(ctx context.Context, obj *unstructured.Unstructured, bundleNS map[string]bool, bundleCRD map[schema.GroupKind]bool, mode manifestMode) error {
	gvk := obj.GetObjectKind().GroupVersionKind()
	ri, target, err := rm.manifestTarget(ctx, obj)
	if err != nil {
		// The kind is unknown to the cluster, or not served at the document's
		// version. Fine only if the bundle's own CRD defines it: the apply
		// judges the document once that CRD is applied and discovery serves it.
		var unmapped *unmappedKindError
		var notServed *VersionNotServedError
		switch {
		case bundleCRD[gvk.GroupKind()] && (errors.As(err, &unmapped) || errors.As(err, &notServed)):
			return nil
		case errors.As(err, &unmapped):
			refusal := fmt.Errorf("unknown resource kind (no CRD installed): %w", unmapped.err)
			var absent *KindNotInstalledError
			if errors.As(err, &absent) {
				return &KindNotInstalledError{GVK: absent.GVK, Err: refusal}
			}
			return refusal
		}
		return err
	}

	if mode.createOnly {
		_, err = ri.Create(ctx, target, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}, FieldManager: fieldManagerName, FieldValidation: metav1.FieldValidationStrict})
	} else {
		_, err = serverSideApply(ctx, ri, target, mode.manager, true)
	}
	if err == nil {
		return nil
	}
	// Namespace reuse is read-only. Every other pre-existing object remains a conflict.
	if mode.createOnly && gvk.Group == "" && gvk.Kind == "Namespace" && k8serrors.IsAlreadyExists(err) {
		return nil
	}
	// The bundle creates this namespace itself; it can't exist at dry-run time.
	if k8serrors.IsNotFound(err) && bundleNS[target.GetNamespace()] {
		return nil
	}
	return err
}

// applyObject uses server-side ownership without force, as manager. Conflicts
// with another controller are returned to the caller rather than taking over
// its fields.
func (rm *ResourceManager) applyObject(ctx context.Context, obj *unstructured.Unstructured, manager string) (*unstructured.Unstructured, error) {
	ri, target, err := rm.manifestTarget(ctx, obj)
	if err != nil {
		return nil, fmt.Errorf("apply: %w", err)
	}
	return serverSideApply(ctx, ri, target, manager, false)
}

// serverSideApply sends obj as a server-side apply under manager, without
// force. The body leaves out what the server owns (status, uid,
// resourceVersion, managedFields); obj itself is not modified.
func serverSideApply(ctx context.Context, ri dynamic.ResourceInterface, obj *unstructured.Unstructured, manager string, dryRun bool) (*unstructured.Unstructured, error) {
	body := maps.Clone(obj.Object)
	// Status is controller-owned and must never become part of desired spec.
	delete(body, "status")
	if metadata, ok := body["metadata"].(map[string]any); ok {
		metadata = maps.Clone(metadata)
		for _, field := range []string{"managedFields", "resourceVersion", "uid"} {
			delete(metadata, field)
		}
		body["metadata"] = metadata
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	opts := metav1.PatchOptions{FieldManager: manager}
	if dryRun {
		opts.DryRun = []string{metav1.DryRunAll}
	}
	applied, err := ri.Patch(ctx, obj.GetName(), types.ApplyPatchType, raw, opts)
	if err != nil {
		return nil, fmt.Errorf("server-side apply %s %s/%s: %w", obj.GetKind(), obj.GetNamespace(), obj.GetName(), err)
	}
	return applied, nil
}

// DeleteResource deletes by name with no precondition. It never forces: a
// forced delete requires DeleteResourceIfUID.
func (rm *ResourceManager) DeleteResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) error {
	return rm.deleteResourceWithIdentity(ctx, gvk, namespace, name, false, "", "")
}

// DeleteResourceIfUID pins deletion to the object observed by the caller: the
// UID always, and the resourceVersion when given, as server-side preconditions.
//
// With force it removes an object stuck in Terminating: it deletes with
// gracePeriodSeconds=0 and, if the object survives (held by finalizers), clears
// them. This skips finalizer protections (pvc-protection, Rook dependency
// checks), so it is refused for an object that is not already terminating.
func (rm *ResourceManager) DeleteResourceIfUID(ctx context.Context, gvk schema.GroupVersionKind, namespace, name, uid, version string, force bool) error {
	if uid == "" {
		return fmt.Errorf("expected UID is required")
	}
	return rm.deleteResourceWithIdentity(ctx, gvk, namespace, name, force, uid, version)
}

func (rm *ResourceManager) deleteResourceWithIdentity(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, force bool, expectedUID, expectedVersion string) error {
	// The "namespace is required" guard lives in getResourceInterface: it applies
	// to every single-object verb, not just delete.
	dr, err := rm.getResourceInterface(ctx, gvk, namespace)
	if err != nil {
		return fmt.Errorf("error getting interface for GVK %s for DeleteResource: %w", gvk.String(), err)
	}

	rm.logger.Info("Deleting resource", "gvk", gvk.String(), "namespace", namespace, "name", name, "force", force)

	opts := metav1.DeleteOptions{}
	if expectedUID != "" {
		uid := types.UID(expectedUID)
		opts.Preconditions = &metav1.Preconditions{UID: &uid}
		if expectedVersion != "" {
			opts.Preconditions.ResourceVersion = &expectedVersion
		}
	}
	if expectedUID != "" && gvk.Group == "ceph.rook.io" {
		// Defence in depth for docs/specs/rados-namespaces-and-subvolume-groups.md, criterion 72: the
		// API judged a stored copy; this reads the live object, and a Rook object that carries the
		// force annotation is not deleted (Rook would run the cascading cleanup Job).
		live, getErr := dr.Get(ctx, name, metav1.GetOptions{})
		switch {
		case k8serrors.IsNotFound(getErr):
			return nil // idempotent, as the delete below
		case getErr != nil:
			return fmt.Errorf("cannot read %s %s before deleting it: %w", gvk.Kind, name, getErr)
		case resourcepolicy.SetsRookForceDeletion(live.Object):
			// A Conflict on purpose: the handler answers precondition_failed and
			// not-started, which the API reads as "the object changed since the
			// inventory recorded it". That is what happened here: the API refuses
			// a stored copy that carries the annotation before it sends, so only an
			// annotation set after the last scan reaches this line.
			return k8serrors.NewConflict(schema.GroupResource{Group: gvk.Group, Resource: strings.ToLower(gvk.Kind)}, name,
				fmt.Errorf("the live object carries %s; remove the annotation first", resourcepolicy.RookForceDeletionAnnotation))
		case live.GetResourceVersion() == "" || (expectedVersion != "" && live.GetResourceVersion() != expectedVersion):
			return k8serrors.NewConflict(schema.GroupResource{Group: gvk.Group, Resource: strings.ToLower(gvk.Kind)}, name,
				fmt.Errorf("the live object has no resourceVersion or its version changed"))
		}
		// The annotation check applies only to this version. Carry it through
		// the delete and any subsequent force-delete read.
		expectedVersion = live.GetResourceVersion()
		opts.Preconditions.ResourceVersion = &expectedVersion
	}
	var forceUID types.UID
	if force {
		var forceErr error
		var alreadyGone bool
		forceUID, opts, alreadyGone, forceErr = rm.forceDeleteOptions(ctx, dr, gvk, name, expectedUID, expectedVersion)
		if forceErr != nil {
			return forceErr
		}
		if alreadyGone {
			return nil
		}
	}
	err = dr.Delete(ctx, name, opts)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			rm.logger.Warn("Resource to delete was not found, assuming success", "gvk", gvk.String(), "name", name)
			return nil // If not found, the operation is idempotent
		}
		return fmt.Errorf("failed to delete resource %s: %w", name, err)
	}

	if force {
		if err := rm.clearDeleteFinalizers(ctx, dr, gvk, name, forceUID); err != nil {
			return err
		}
	}

	rm.logger.Info("Resource deleted successfully", "name", name)
	return nil
}

func (rm *ResourceManager) forceDeleteOptions(ctx context.Context, resource dynamic.ResourceInterface, gvk schema.GroupVersionKind, name, expectedUID, expectedVersion string) (types.UID, metav1.DeleteOptions, bool, error) {
	obj, err := resource.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			rm.logger.Warn("Resource to force delete was not found, assuming success", "gvk", gvk.String(), "name", name)
			return "", metav1.DeleteOptions{}, true, nil
		}
		return "", metav1.DeleteOptions{}, false, fmt.Errorf("force delete: failed to read %s %q: %w", gvk.Kind, name, err)
	}
	if string(obj.GetUID()) != expectedUID || (expectedVersion != "" && obj.GetResourceVersion() != expectedVersion) {
		return "", metav1.DeleteOptions{}, false, k8serrors.NewConflict(schema.GroupResource{Group: gvk.Group, Resource: gvk.Kind}, name, fmt.Errorf("resource identity or version changed"))
	}
	if obj.GetDeletionTimestamp() == nil {
		return "", metav1.DeleteOptions{}, false, fmt.Errorf("force delete refused: %s %q is not terminating; delete it normally first", gvk.Kind, name)
	}
	uid, version := obj.GetUID(), obj.GetResourceVersion()
	if uid == "" || version == "" {
		return "", metav1.DeleteOptions{}, false, fmt.Errorf("force delete refused: %s %q has no UID or resourceVersion", gvk.Kind, name)
	}
	zero := int64(0)
	return uid, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version}, GracePeriodSeconds: &zero}, false, nil
}

func (rm *ResourceManager) clearDeleteFinalizers(ctx context.Context, resource dynamic.ResourceInterface, gvk schema.GroupVersionKind, name string, forceUID types.UID) error {
	current, err := resource.Get(ctx, name, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("force delete: failed to re-read %s %q to clear finalizers: %w", gvk.Kind, name, err)
	}
	if current.GetUID() != forceUID {
		// A name holds one object at a time: another UID proves the forced
		// object is gone. Its replacement (a StatefulSet's recreated Pod) is
		// never touched (docs/specs/kubernetes-writes.md, criterion 8).
		rm.logger.Info("Force-deleted resource was replaced under the same name; leaving the replacement alone",
			"gvk", gvk.String(), "name", name)
		return nil
	}
	if current.GetDeletionTimestamp() == nil || current.GetResourceVersion() == "" {
		return fmt.Errorf("force delete refused: %s %q changed deletion state", gvk.Kind, name)
	}
	if len(current.GetFinalizers()) == 0 {
		return nil
	}
	patch, err := pinnedPatch(string(forceUID), current.GetResourceVersion(),
		map[string]any{"op": "remove", "path": "/metadata/finalizers"})
	if err != nil {
		return fmt.Errorf("force delete: encode finalizer preconditions: %w", err)
	}
	// Like every patch the agent sends, it names the agent's field manager
	// (docs/specs/kubernetes-writes.md, criterion 29).
	if _, err = resource.Patch(ctx, name, types.JSONPatchType, patch, metav1.PatchOptions{FieldManager: fieldManagerName}); err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("force delete: failed to clear finalizers on %s: %w", name, err)
	}
	return nil
}

// ResourceExists reports whether the object is still present in the cluster. The
// delete call only *accepts* a deletion; objects held by a finalizer (a PVC's
// kubernetes.io/pvc-protection, a Rook dependency check) linger in Terminating.
// The delete handler uses this to tell the API the row shouldn't be pruned yet.
func (rm *ResourceManager) ResourceExists(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) (bool, error) {
	dr, err := rm.getResourceInterface(ctx, gvk, namespace)
	if err != nil {
		return false, err
	}
	if _, err := dr.Get(ctx, name, metav1.GetOptions{}); err != nil {
		if k8serrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (rm *ResourceManager) PatchResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType) (*unstructured.Unstructured, error) {
	return rm.patch(ctx, gvk, namespace, name, patchData, patchType, false, fieldManagerName)
}

// PatchResourceDryRun performs a server-side dry-run patch (k8s dryRun=All): the
// API server validates the change and returns the would-be object, but NOTHING
// is persisted. This is the primitive that powers preview/diff before apply — a
// user sees exactly what a mutation would do without touching the cluster.
func (rm *ResourceManager) PatchResourceDryRun(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType) (*unstructured.Unstructured, error) {
	return rm.patch(ctx, gvk, namespace, name, patchData, patchType, true, fieldManagerName)
}

// PatchEditorResource is PatchResource, or with dryRun PatchResourceDryRun,
// for the generic editor: Kubernetes records the patch under the editor's own
// field manager, never as the agent's Update ownership that a feature apply
// migrates (docs/specs/kubernetes-writes.md, criteria 29 and 51).
func (rm *ResourceManager) PatchEditorResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType, dryRun bool) (*unstructured.Unstructured, error) {
	return rm.patch(ctx, gvk, namespace, name, patchData, patchType, dryRun, editorFieldManagerName)
}

// patch is the single patch primitive shared by the real and dry-run paths
// (one implementation, not two — DRY). dryRun toggles k8s server-side dry-run;
// manager is the field manager Kubernetes records the patch under.
func (rm *ResourceManager) patch(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType, dryRun bool, manager string) (*unstructured.Unstructured, error) {
	dr, err := rm.getResourceInterface(ctx, gvk, namespace)
	if err != nil {
		return nil, fmt.Errorf("error getting interface for GVK %s for PatchResource: %w", gvk.String(), err)
	}

	rm.logger.Info("Patching resource", "gvk", gvk.String(), "namespace", namespace, "name", name, "patchType", patchType, "dryRun", dryRun, "fieldManager", manager)

	// The field manager is accepted for every patch type. Without it a merge or
	// JSON patch is recorded under the client's default manager, and the
	// ownership of the fields the agent set is lost between writes. Strict
	// field validation refuses a field the schema does not declare (422,
	// not started) instead of pruning it with only a warning (criterion 56).
	patchOptions := metav1.PatchOptions{FieldManager: manager, FieldValidation: metav1.FieldValidationStrict}
	if dryRun {
		patchOptions.DryRun = []string{metav1.DryRunAll}
	}

	patchedObj, err := dr.Patch(ctx, name, patchType, patchData, patchOptions)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil, fmt.Errorf("resource %s not found for patching: %w", name, err)
		}
		return nil, fmt.Errorf("failed to patch resource %s: %w", name, err)
	}

	rm.logger.Info("Resource patched successfully", "name", name, "resourceVersion", patchedObj.GetResourceVersion(), "dryRun", dryRun)
	return patchedObj, nil
}

func (rm *ResourceManager) createObject(ctx context.Context, obj *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	gvk := obj.GroupVersionKind()
	dr, target, err := rm.manifestTarget(ctx, obj)
	if err != nil {
		return nil, err
	}
	target.SetResourceVersion("")
	created, err := dr.Create(ctx, target, metav1.CreateOptions{FieldManager: fieldManagerName, FieldValidation: metav1.FieldValidationStrict})
	if gvk.Group == "" && gvk.Kind == "Namespace" && k8serrors.IsAlreadyExists(err) {
		return dr.Get(ctx, target.GetName(), metav1.GetOptions{})
	}
	if err != nil {
		return created, err
	}
	// Kubernetes records the Create as the agent's Update operation, which its
	// next apply of the object would conflict with (criterion 51). The object
	// stays as created if this fails: that apply migrates it then.
	migrated, raced, err := rm.migrateOwnershipRetrying(ctx, dr, created)
	if err != nil {
		log := rm.logger.Warn
		if errors.Is(err, errOwnershipMigrationRaced) {
			// Another writer kept changing it, such as the API server's own
			// status writer on a new CRD; harmless until that apply.
			log = rm.logger.Info
		}
		log("Created object keeps the agent's update ownership until its next apply",
			"kind", gvk.Kind, "namespace", created.GetNamespace(), "name", created.GetName(), "error", err)
		return created, nil
	}
	if raced {
		// Someone changed the object after its Create. The CSI ownership patch
		// copies the created metadata and must see that change and refuse
		// (criterion 6), so the caller keeps the object as created.
		return created, nil
	}
	return migrated, nil
}
