package handlers

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestHandleGetLogs_MissingFields(t *testing.T) {
	result := HandleGetLogs(context.Background(), "cmd-1", &pb.GetLogsRequest{}, nil, nsScope, slog.Default())
	resp := result.GetGetLogsResponse()
	require.NotNil(t, resp)
	assert.Contains(t, resp.GetError(), "namespace and pod_name are required")
}

// stubPodLogGetter answers every pod log read with logs, truncated and err,
// and lists pods, the reads a scope check makes, from pods.
type stubPodLogGetter struct {
	logs      string
	truncated bool
	err       error
	pods      []unstructured.Unstructured
}

type swappingLogPod struct {
	stubPodLogGetter
	changed bool
	alter   func(*unstructured.Unstructured)
}

func (s *swappingLogPod) GetPodLogs(context.Context, string, string, kube.PodLogOptions) (string, bool, error) {
	s.changed = true
	return "first partial line\nexample log\n", true, nil
}

func (s *swappingLogPod) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	list, err := s.stubPodLogGetter.ListResources(ctx, gvk, opts)
	if s.changed && s.alter != nil {
		s.alter(&list.Items[0])
	}
	return list, err
}

func TestOnDemandLogsRecheckPodAndScope(t *testing.T) {
	for _, tc := range []struct {
		name        string
		alter       func(*unstructured.Unstructured)
		revokeScope bool
	}{
		{name: "replacement", alter: func(p *unstructured.Unstructured) { p.SetUID("replacement-pod") }},
		{name: "component label removed", alter: func(p *unstructured.Unstructured) { p.SetLabels(nil) }},
		{name: "scope revoked", revokeScope: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &swappingLogPod{alter: tc.alter}
			scope := func() LogScope {
				if tc.revokeScope && source.changed {
					return LogScope{}
				}
				return nsScope()
			}
			out := HandleGetLogs(t.Context(), "id", &pb.GetLogsRequest{Namespace: "ns", PodName: "pod"}, source, scope, slog.Default()).GetGetLogsResponse()
			require.True(t, source.changed)
			require.Contains(t, out.GetError(), agentwire.LogScopeRefusal)
			require.Empty(t, out.GetLogs())
			require.False(t, out.GetTruncated())
		})
	}
}

func (s stubPodLogGetter) GetPodLogs(context.Context, string, string, kube.PodLogOptions) (string, bool, error) {
	return s.logs, s.truncated, s.err
}

// ListResources serves the pod a log read reads first: one of pods, or, when
// the stub has none, a Ceph daemon's pod by the requested name.
func (s stubPodLogGetter) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	list := &unstructured.UnstructuredList{}
	name := strings.TrimPrefix(opts.FieldSelector, "metadata.name=")
	if s.pods == nil && gvk.Kind == "Pod" {
		list.Items = append(list.Items, pod(opts.Namespace, name, map[string]interface{}{"rook_cluster": opts.Namespace}))
		return list, nil
	}
	for _, pod := range s.pods {
		if gvk.Kind == "Pod" && pod.GetNamespace() == opts.Namespace && pod.GetName() == name {
			list.Items = append(list.Items, pod)
		}
	}
	return list, nil
}

var _ PodLogSource = stubPodLogGetter{}

func TestHandleGetLogs_SuccessAndTailLines(t *testing.T) {
	// A truncated read's first line is partial; the answer starts after it.
	getter := stubPodLogGetter{logs: "rtial\nline1\n", truncated: true}
	req := &pb.GetLogsRequest{Namespace: "ns", PodName: "pod", TailLines: 10000}
	result := HandleGetLogs(context.Background(), "cmd-3", req, getter, nsScope, slog.Default())
	resp := result.GetGetLogsResponse()
	require.NotNil(t, resp)
	assert.Equal(t, "line1\n", resp.GetLogs())
	assert.True(t, resp.GetTruncated())
	assert.Empty(t, resp.GetError())
}

func TestHandleGetLogs_GetterError(t *testing.T) {
	getter := stubPodLogGetter{err: assert.AnError}
	req := &pb.GetLogsRequest{Namespace: "ns", PodName: "pod"}
	result := HandleGetLogs(context.Background(), "cmd-4", req, getter, nsScope, slog.Default())
	resp := result.GetGetLogsResponse()
	require.NotNil(t, resp)
	assert.Contains(t, resp.GetError(), assert.AnError.Error())
	assert.Empty(t, resp.GetLogs(), "a failed read answers no log text")
	assert.False(t, resp.GetTruncated())
}

// nsScope tracks the "ns" namespace the tests above read.
func nsScope() LogScope { return LogScope{Ceph: []string{"ns"}} }

// namespaces is a scope that reads the Ceph pods of namespaces.
func namespaces(names ...string) LogScopeSource {
	return func() LogScope { return LogScope{Ceph: names} }
}

// recordingLogGetter counts every Kubernetes log read.
type recordingLogGetter struct {
	stubPodLogGetter
	calls *int
}

func (r recordingLogGetter) GetPodLogs(ctx context.Context, ns, pod string, opts kube.PodLogOptions) (string, bool, error) {
	*r.calls++
	return r.stubPodLogGetter.GetPodLogs(ctx, ns, pod, opts)
}

// The agent reads logs only of the namespaces it tracks (the Ceph and
// operator namespaces logtail ships), never a system namespace, and refuses
// everything while that set is unknown, before any Kubernetes call.
func TestGetLogsRefusesNamespaceOutsideCephScope(t *testing.T) {
	calls := 0
	getter := recordingLogGetter{stubPodLogGetter{logs: "ok\n"}, &calls}
	tracked := namespaces("rook-ceph", "kube-system")
	for _, tc := range []struct {
		namespace string
		scope     LogScopeSource
	}{
		{"default", tracked},
		{"cefiro-storage-agent", tracked},
		{"kube-system", tracked}, // a system namespace stays refused even when tracked
		{"kube-public", tracked},
		{"kube-node-lease", tracked},
		{"rook-ceph", nil},
		{"rook-ceph", func() LogScope { return LogScope{} }},
	} {
		req := &pb.GetLogsRequest{Namespace: tc.namespace, PodName: "pod"}
		resp := HandleGetLogs(context.Background(), "cmd", req, getter, tc.scope, slog.Default()).GetGetLogsResponse()
		require.NotNil(t, resp)
		assert.Contains(t, resp.GetError(), agentwire.LogScopeRefusal, tc.namespace)
		assert.Empty(t, resp.GetLogs())
	}
	assert.Zero(t, calls, "a refused request must not reach Kubernetes")

	req := &pb.GetLogsRequest{Namespace: "rook-ceph", PodName: "pod"}
	resp := HandleGetLogs(context.Background(), "cmd", req, getter, tracked, slog.Default()).GetGetLogsResponse()
	assert.Empty(t, resp.GetError())
	assert.Equal(t, "ok\n", resp.GetLogs())
	assert.Equal(t, 1, calls)
}

// On-demand logs are redacted like shipped lines.
func TestGetLogsRedactsCephxKeys(t *testing.T) {
	const cephx = "AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw=="
	logs := "[client.admin]\n\tkey = " + cephx + "\nrgw: client_secret=s3cr3tvalue ok\nmon.a is_readable = 1\n"
	req := &pb.GetLogsRequest{Namespace: "rook-ceph", PodName: "rook-ceph-mon-a"}
	resp := HandleGetLogs(context.Background(), "cmd", req, stubPodLogGetter{logs: logs}, namespaces("rook-ceph"), slog.Default()).GetGetLogsResponse()
	require.NotNil(t, resp)
	assert.NotContains(t, resp.GetLogs(), cephx)
	assert.NotContains(t, resp.GetLogs(), "s3cr3tvalue")
	assert.Contains(t, resp.GetLogs(), "key = [REDACTED]")
	assert.Contains(t, resp.GetLogs(), "rgw: client_secret=[REDACTED] ok\n")
	assert.Contains(t, resp.GetLogs(), "mon.a is_readable = 1\n")
}

// readRecorder records the options every Kubernetes log read receives.
type readRecorder struct {
	stubPodLogGetter
	reads *[]kube.PodLogOptions
}

func (r readRecorder) GetPodLogs(ctx context.Context, ns, pod string, opts kube.PodLogOptions) (string, bool, error) {
	*r.reads = append(*r.reads, opts)
	return r.stubPodLogGetter.GetPodLogs(ctx, ns, pod, opts)
}

// Spec: docs/specs/agent-log-access.md criterion 12. tail_lines 0 (unset)
// reads 500 lines, above 5000 reads 5000, a negative value reads the whole
// log (0 to the Kubernetes read, which then sends no tailLines), and any
// other value is read as asked.
func TestHandleGetLogsTailMapping(t *testing.T) {
	for _, tc := range []struct{ requested, read int64 }{
		{-1, 0},
		{-5000, 0},
		{0, 500},
		{1, 1},
		{10, 10},
		{5000, 5000},
		{5001, 5000},
	} {
		var reads []kube.PodLogOptions
		getter := readRecorder{stubPodLogGetter{logs: "ok\n"}, &reads}
		res := HandleGetLogs(context.Background(), "c1", &pb.GetLogsRequest{
			Namespace: "ns", PodName: "p", TailLines: tc.requested,
		}, getter, nsScope, slog.New(slog.NewTextHandler(io.Discard, nil)))
		require.Empty(t, res.GetGetLogsResponse().GetError(), tc.requested)
		require.Len(t, reads, 1, tc.requested)
		assert.Equal(t, tc.read, reads[0].TailLines, "tail_lines %d", tc.requested)
	}
}

// Spec: docs/specs/agent-log-access.md criterion 25. since_time reaches the
// Kubernetes read as the instant it names; none reads the whole tail; an
// invalid one is refused before any Kubernetes call.
func TestHandleGetLogsSinceTime(t *testing.T) {
	since := time.Date(2026, 10, 8, 9, 30, 15, 123456789, time.UTC)
	for _, tc := range []struct {
		sinceTime string
		want      time.Time
		refused   bool
	}{
		{sinceTime: "2026-10-08T09:30:15.123456789Z", want: since},
		{sinceTime: "2026-10-08T11:30:15+02:00", want: since.Truncate(time.Second)},
		{sinceTime: ""},
		{sinceTime: "yesterday", refused: true},
		{sinceTime: "1728379815", refused: true},
	} {
		var reads []kube.PodLogOptions
		getter := readRecorder{stubPodLogGetter{logs: "ok\n"}, &reads}
		resp := HandleGetLogs(context.Background(), "c1", &pb.GetLogsRequest{
			Namespace: "ns", PodName: "p", SinceTime: tc.sinceTime, Timestamps: true,
		}, getter, nsScope, slog.New(slog.NewTextHandler(io.Discard, nil))).GetGetLogsResponse()
		require.NotNil(t, resp, tc.sinceTime)
		if tc.refused {
			assert.Contains(t, resp.GetError(), "since_time", tc.sinceTime)
			assert.Empty(t, reads, "%s: refused before Kubernetes", tc.sinceTime)
			continue
		}
		require.Empty(t, resp.GetError(), tc.sinceTime)
		require.Len(t, reads, 1, tc.sinceTime)
		assert.True(t, tc.want.Equal(reads[0].SinceTime), "%s: read since %v, want %v", tc.sinceTime, reads[0].SinceTime, tc.want)
		assert.True(t, reads[0].Timestamps, tc.sinceTime)
	}
}

// onDemandAnswerCap is the bound criterion 12 states for an on-demand answer.
const onDemandAnswerCap = 1 << 20

// Spec: docs/specs/agent-log-access.md criterion 12. A log whose oldest bytes
// the read cut inside its newest line (no line boundary in what was read)
// never starts inside a credential: what the cut left of the construct, a
// value without its name or a name fragment with its separator and value, or
// the rest of a quoted value up to its closing quote, is dropped after
// redaction. The rest of the line is kept.
func TestOnDemandTruncatedHeadNeverStartsMidCredential(t *testing.T) {
	for _, tc := range []struct{ head, secret string }{
		{"xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw== for osd.3", "Lw0oK6v8q7tZq3"},     // a CephX key without its "AQ"
		{"ord=hunter2 ok", "hunter2"},                                     // password=hunter2
		{"word: hunter2 ok", "hunter2"},                                   // password: hunter2
		{"ord = hunter2 ok", "hunter2"},                                   // password = hunter2
		{`cret": "hunter2 with spaces", "name": "rgw"`, "hunter2"},        // "client_secret": "…"
		{"word hunter2 --uid admin", "hunter2"},                           // --password hunter2
		{"ization: Basic dXNlcjpodW50ZXIy next", "dXNlcjpodW50ZXIy"},      // Authorization: Basic …
		{"ization:[Basic dXNlcjpodW50ZXIy] User-Agent:[x]", "dXNlcjpodW"}, // Go %v of http.Header
		{"ization: AWS AKIDEXAMPLE:frJIUN8DYpKDtOLCwo//yllqDzg= next", "frJIUN8DYp"},
		{"rer hvs.CAESIJlU9JMYEhOPYv4igdhm9PnZDrabYTob next", "hvs.CAESIJ"}, // Bearer …
		{"ps://admin:pa55word@rgw.local/bucket ok", "pa55word"},             // https://admin:…@
		{"nature=5d672d79c15b13162d9279b0855cfba6 HTTP/1.1", "5d672d79c15b"},
		{`nter2 and a few more words", "name": "rgw"`, "more words"}, // inside a quoted value
		{`ret aaa bbb ccc ddddddddd"; next`, "ddddddddd"},            // password="secret aaa bbb ccc ddddddddd";
		{`ret aaa bbb ccc ddddddddd' --uid admin`, "ddddddddd"},      // --password 'secret aaa bbb ccc ddddddddd'
		{`ret aaa bbb ccc ddddddddd") next`, "ddddddddd"},            // f(password="secret aaa bbb ccc ddddddddd")
		{`ss\"word123456789", "name": "rgw"`, "word123456789"},       // "password": "pass\"word123456789"
		// A complete credential right after the partial token: dropping its
		// name must not expose its value, so redaction runs first.
		{"ent Authorization: Basic dXNlcjpodW50ZXIy next", "dXNlcjpodW50ZXIy"},
		{"ent password: hunter2 next", "hunter2"},
	} {
		logs := tc.head + " " + strings.Repeat("filler ", 64) + "end\n"
		req := &pb.GetLogsRequest{Namespace: "ns", PodName: "pod"}
		resp := HandleGetLogs(context.Background(), "cmd", req, stubPodLogGetter{logs: logs, truncated: true}, nsScope, slog.Default()).GetGetLogsResponse()
		require.NotNil(t, resp)
		assert.NotContains(t, resp.GetLogs(), tc.secret, tc.head)
		assert.True(t, strings.HasSuffix(resp.GetLogs(), " filler end\n"), "the rest of the line is kept: %q", resp.GetLogs())
		assert.True(t, resp.GetTruncated())
	}

	// With a line boundary, the answer starts after it.
	logs := "ord=hunter2 partial line\nwhole line\n"
	resp := HandleGetLogs(context.Background(), "cmd", &pb.GetLogsRequest{Namespace: "ns", PodName: "pod"},
		stubPodLogGetter{logs: logs, truncated: true}, nsScope, slog.Default()).GetGetLogsResponse()
	assert.Equal(t, "whole line\n", resp.GetLogs())
}

// Spec: docs/specs/agent-log-access.md criterion 12. The 1 MiB bound holds
// after redaction: lines that grow when redacted (an empty quoted secret
// becomes "[REDACTED]") never take the answer past it. The answer keeps the
// newest whole lines, starts at a line boundary, is valid UTF-8 and is marked
// truncated, whether or not the read itself was cut.
func TestOnDemandAnswerAtMostOneMiBAfterRedaction(t *testing.T) {
	const grows = `{"password": "", "client_secret": ""} osd.3 heartbeat` + "\n"
	for _, readCut := range []bool{false, true} {
		var b strings.Builder
		b.WriteString("OLDEST\n")
		for b.Len() < onDemandAnswerCap-4096 {
			b.WriteString(grows)
		}
		b.WriteString("NEWEST fatal �\n")
		req := &pb.GetLogsRequest{Namespace: "ns", PodName: "pod"}
		resp := HandleGetLogs(context.Background(), "cmd", req, stubPodLogGetter{logs: b.String(), truncated: readCut}, nsScope, slog.Default()).GetGetLogsResponse()
		require.NotNil(t, resp)
		logs := resp.GetLogs()
		assert.LessOrEqual(t, len(logs), onDemandAnswerCap, "read cut: %v", readCut)
		assert.Greater(t, len(logs), onDemandAnswerCap-len(grows)-64, "only whole lines past the bound are cut")
		assert.True(t, resp.GetTruncated())
		assert.True(t, strings.HasSuffix(logs, "NEWEST fatal �\n"), "the newest line is kept")
		assert.True(t, strings.HasPrefix(logs, `{"password": "[REDACTED]"`), "the answer starts at a line boundary")
		assert.NotContains(t, logs, "OLDEST")
		assert.True(t, utf8.ValidString(logs))
	}
}

// pod is a Pod named name in namespace with labels.
func pod(namespace, name string, podLabels map[string]interface{}) unstructured.Unstructured {
	return unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]interface{}{"name": name, "namespace": namespace, "uid": namespace + "-" + name, "labels": podLabels}}}
}

// Spec: docs/specs/agent-log-access.md criterion 27; agent-data-scope
// criterion 12 (OD-H1). In a namespace only an operator makes tracked, an
// on-demand read reads the operator's pods (those its Deployment's selector
// selects) and refuses every other pod there, after one pod read and before
// any log read; a pod that cannot be found is an error, not a log read.
func TestGetLogsInOperatorOnlyNamespaceReadsOnlyOperatorPods(t *testing.T) {
	selector, err := labels.Parse("app=rook-ceph-operator")
	require.NoError(t, err)
	scope := func() LogScope {
		return LogScope{Ceph: []string{"rook-ceph"}, OperatorOnly: map[string][]labels.Selector{"rook-operator": {selector}}}
	}
	calls := 0
	getter := recordingLogGetter{stubPodLogGetter{logs: "ok\n", pods: []unstructured.Unstructured{
		pod("rook-operator", "rook-ceph-operator-7d9", map[string]interface{}{"app": "rook-ceph-operator", "pod-template-hash": "7d9"}),
		pod("rook-operator", "debug-shell", map[string]interface{}{"app": "debug"}),
		pod("rook-ceph", "rook-ceph-mgr-a", nil),
	}}, &calls}
	read := func(namespace, name string) *pb.GetLogsResponse {
		return HandleGetLogs(context.Background(), "cmd", &pb.GetLogsRequest{Namespace: namespace, PodName: name}, getter, scope, slog.Default()).GetGetLogsResponse()
	}

	resp := read("rook-operator", "rook-ceph-operator-7d9")
	assert.Empty(t, resp.GetError())
	assert.Equal(t, "ok\n", resp.GetLogs())
	assert.Equal(t, 1, calls)

	resp = read("rook-operator", "debug-shell")
	assert.Contains(t, resp.GetError(), agentwire.LogScopeRefusal, "another pod of an operator-only namespace")
	resp = read("rook-operator", "gone")
	assert.NotContains(t, resp.GetError(), agentwire.LogScopeRefusal)
	assert.NotEmpty(t, resp.GetError(), "a pod that cannot be read leaves the scope undecided")
	assert.Equal(t, 1, calls, "neither reached the log read")

	resp = read("rook-ceph", "rook-ceph-mgr-a")
	assert.Empty(t, resp.GetError(), "a Ceph namespace reads its Ceph pods")
	assert.Equal(t, 2, calls)
}

// Spec: docs/specs/agent-log-access.md criterion 28 (OD-P2). An on-demand
// read reads only a pod of the Ceph stack, or one that uses it: in a Ceph
// namespace a Ceph stack pod, in a namespace holding confirmed Ceph-backed
// claims a pod that mounts one of them. It reads the pod first; any other pod
// of those namespaces is refused with the log scope refusal and no log read.
func TestOnDemandLogsOnlyForCephPodsOrPodsMountingCephClaims(t *testing.T) {
	mounting := func(namespace, name, claim string) unstructured.Unstructured {
		p := pod(namespace, name, nil)
		p.Object["spec"] = map[string]interface{}{"volumes": []interface{}{
			map[string]interface{}{"name": "config", "configMap": map[string]interface{}{"name": "c"}},
			map[string]interface{}{"name": "data", "persistentVolumeClaim": map[string]interface{}{"claimName": claim}},
		}}
		return p
	}
	scope := func() LogScope {
		return LogScope{Ceph: []string{"rook-ceph"}, Claims: map[string][]string{"apps": {"data", "logs"}}}
	}
	calls := 0
	getter := recordingLogGetter{stubPodLogGetter{logs: "ok\n", pods: []unstructured.Unstructured{
		pod("rook-ceph", "rook-ceph-osd-0-x", map[string]interface{}{"rook_cluster": "rook-ceph"}),
		pod("rook-ceph", "csi-rbdplugin-abc", nil),
		pod("rook-ceph", "grafana-0", map[string]interface{}{"app": "grafana"}),
		mounting("apps", "db-0", "data"),
		mounting("apps", "web-1", "local-scratch"),
		pod("apps", "rook-ceph-tools", map[string]interface{}{"app": "rook-ceph-tools"}),
	}}, &calls}
	for _, tc := range []struct {
		namespace, pod string
		read           bool
	}{
		{"rook-ceph", "rook-ceph-osd-0-x", true},
		{"rook-ceph", "csi-rbdplugin-abc", true},
		{"rook-ceph", "grafana-0", false},  // another team's pod in a Ceph namespace
		{"apps", "db-0", true},             // mounts a Ceph-backed claim
		{"apps", "web-1", false},           // mounts another claim
		{"apps", "rook-ceph-tools", false}, // Ceph-named, but apps is no Ceph namespace
	} {
		before := calls
		resp := HandleGetLogs(context.Background(), "cmd", &pb.GetLogsRequest{Namespace: tc.namespace, PodName: tc.pod}, getter, scope, slog.Default()).GetGetLogsResponse()
		require.NotNil(t, resp)
		if tc.read {
			assert.Empty(t, resp.GetError(), "%s/%s", tc.namespace, tc.pod)
			assert.Equal(t, before+1, calls, "%s/%s is read", tc.namespace, tc.pod)
		} else {
			assert.Contains(t, resp.GetError(), agentwire.LogScopeRefusal, "%s/%s", tc.namespace, tc.pod)
			assert.Equal(t, before, calls, "%s/%s never reaches the log read", tc.namespace, tc.pod)
		}
	}
}
