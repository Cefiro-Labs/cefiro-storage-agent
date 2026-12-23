package rgwadmin

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// ---- fixtures ----

const rookDriver = "rook-ceph.ceph.objectstorage.k8s.io"

// addBucket adds a bucket of the double: owned by owner, holding objects objects and actual bytes.
func (e *env) addBucket(name, owner string, objects, actual int64) *fakeBucket {
	b := &fakeBucket{Name: name, Owner: owner, Main: &fakeUsage{Size: actual, SizeActual: actual, Objects: objects}}
	e.rgw.mu.Lock()
	e.rgw.buckets[name] = b
	e.rgw.mu.Unlock()
	return b
}

// claimOf is an ObjectBucket of the store (or of another) whose endpoint is the bucket.
func claimOf(bucket, store, cephUser string) unstructured.Unstructured {
	return obj("objectbucket.io/v1alpha1", "ObjectBucket", "", "obc-apps-"+bucket, map[string]any{
		"endpoint":        map[string]any{"bucketName": bucket},
		"additionalState": map[string]any{"objectStoreName": store, "objectStoreNamespace": testStoreNS, "cephUser": cephUser},
	})
}

// hostClaimOf is an ObjectBucket without additionalState (Rook before v1.11) that names its store by bucketHost.
func hostClaimOf(bucket, host string) unstructured.Unstructured {
	return obj("objectbucket.io/v1alpha1", "ObjectBucket", "", "obc-apps-"+bucket, map[string]any{
		"endpoint": map[string]any{"bucketName": bucket, "bucketHost": host},
	})
}

// cosiOf is a COSI Bucket whose status names the bucket and whose driver is named.
func cosiOf(bucket, driver string) unstructured.Unstructured {
	o := obj("objectstorage.k8s.io/v1alpha1", "Bucket", "", "bc-"+bucket, map[string]any{"driverName": driver})
	o.Object["status"] = map[string]any{"bucketID": bucket}
	return o
}

func gets(reqs []recorded) []recorded {
	var out []recorded
	for _, r := range reqs {
		if r.Method == http.MethodGet {
			out = append(out, r)
		}
	}
	return out
}

func q(kv ...string) url.Values {
	v := url.Values{"format": {"json"}}
	for i := 0; i+1 < len(kv); i += 2 {
		v.Set(kv[i], kv[i+1])
	}
	return v
}

func notStarted(err error) bool {
	var e *Error
	return asError(err, &e) && e.MutationNotStarted()
}

func asError(err error, target **Error) bool {
	e, ok := err.(*Error)
	*target = e
	return ok
}

var bucketWrites = map[string][]string{
	api.OpBucketQuotaSet:     {"bucket", "photos", "enabled", "true", "max_size", "-1", "max_objects", "-1"},
	api.OpBucketRateLimitSet: {"bucket", "photos", "enabled", "true", "max_read_ops", "10", "max_write_ops", "20", "max_read_bytes", "30", "max_write_bytes", "40"},
	api.OpBucketLink:         {"bucket", "photos", "uid", "bob"},
	api.OpBucketRemove:       {"bucket", "photos", "purge_objects", "true"},
}

// ---- criterion 2 ----

// TestBucketArgumentsAreRefusedBeforeAnyRead: criterion 2, the agent's half. An argument outside its form, a key the
// operation does not take, a missing key: refused as not started before the gateway or the admin Secret is read.
func TestBucketArgumentsAreRefusedBeforeAnyRead(t *testing.T) {
	good := map[string]map[string]string{
		api.OpBucketList:         {},
		api.OpBucketRateLimitGet: {"bucket": "photos"},
		api.OpBucketQuotaSet:     {"bucket": "photos", "enabled": "true", "max_size": "10", "max_objects": "-1"},
		api.OpBucketRateLimitSet: {"bucket": "photos", "enabled": "true", "max_read_ops": "1", "max_write_ops": "1", "max_read_bytes": "1", "max_write_bytes": "1"},
		api.OpBucketLink:         {"bucket": "photos", "uid": "bob"},
		api.OpBucketRemove:       {"bucket": "photos", "purge_objects": "false"},
	}
	bad := map[string][]map[string]string{
		api.OpBucketList:         {{"prefix": "Photos"}, {"prefix": strings.Repeat("a", 64)}, {"prefix": "a/b"}, {"bucket": "photos"}},
		api.OpBucketRateLimitGet: {{}, {"bucket": "Photos"}, {"bucket": "ab"}, {"bucket": "photos", "uid": "bob"}, {"bucket": "tenant/photos"}},
		api.OpBucketQuotaSet: {{"bucket": "photos", "enabled": "true", "max_size": "10"}, {"bucket": "photos", "enabled": "1", "max_size": "10", "max_objects": "1"},
			{"bucket": "photos", "enabled": "true", "max_size": "10", "max_objects": "1", "uid": "alice"}, {"bucket": "photos", "enabled": "true", "max_size": "-2", "max_objects": "1"},
			{"bucket": "photos", "enabled": "true", "max_size": "10", "max_objects": "1", "confirm_below_usage": "maybe"}},
		api.OpBucketRateLimitSet: {{"bucket": "photos", "enabled": "true", "max_read_ops": "1000000001", "max_write_ops": "1", "max_read_bytes": "1", "max_write_bytes": "1"},
			{"bucket": "photos", "enabled": "true", "max_read_ops": "1", "max_write_ops": "1", "max_read_bytes": "4611686018427387905", "max_write_bytes": "1"},
			{"bucket": "photos", "enabled": "true", "max_read_ops": "-1", "max_write_ops": "1", "max_read_bytes": "1", "max_write_bytes": "1"},
			{"bucket": "photos", "enabled": "true", "max_read_ops": "1", "max_write_ops": "1", "max_read_bytes": "1"}},
		api.OpBucketLink:   {{"bucket": "photos"}, {"bucket": "photos", "uid": "bob$x"}, {"bucket": "photos", "uid": "bob", "new_bucket_name": "x"}},
		api.OpBucketRemove: {{"bucket": "photos"}, {"bucket": "photos", "purge_objects": "yes"}, {"bucket": "photos", "purge_objects": "true", "bypass_gc": "true"}},
	}
	for op, cases := range bad {
		for i, args := range cases {
			t.Run(fmt.Sprintf("%s/%d", op, i), func(t *testing.T) {
				e := newEnv(t)
				full := baseArgs()
				for k, v := range args {
					full[k] = v
				}
				_, status, err := e.exec.Execute(context.Background(), testStoreNS, op, full)
				wantCode(t, err, api.CodeInvalidArguments)
				assert.Equal(t, api.Status(api.CodeInvalidArguments), status)
				assert.True(t, notStarted(err))
				assert.Empty(t, e.rgw.seen(), "no gateway request")
				assert.Empty(t, e.kube.secretGets, "no Secret read")
			})
		}
	}
	// The same maps with the good forms reach the gateway: the table above fails for its argument, not for the shape.
	for op, args := range good {
		full := baseArgs()
		for k, v := range args {
			full[k] = v
		}
		require.NoError(t, api.Validate(op, full), op)
	}
}

// ---- criterion 5 ----

// TestBucketWritesRefuseManagedBucketsFromLiveLists: criterion 5. The class is judged after the guard read and before
// any write request, from live lists: a claim of this store, a COSI Bucket of a Rook driver, Rook's own names and
// users, Cefiro's admin user. Quota, link and removal need native; the rate limit set is refused only for Rook's and
// Cefiro's own buckets; reads are never refused; a list that cannot be read is managed_unchecked.
func TestBucketWritesRefuseManagedBucketsFromLiveLists(t *testing.T) {
	type setup struct {
		name    string
		bucket  string
		owner   string
		kube    func(k *fakeKube)
		refused map[string]bool // op -> refused
	}
	all := func(rate bool) map[string]bool {
		return map[string]bool{api.OpBucketQuotaSet: true, api.OpBucketLink: true, api.OpBucketRemove: true, api.OpBucketRateLimitSet: rate}
	}
	none := map[string]bool{}
	cases := []setup{
		{"native", "photos", "alice", nil, none},
		{"claim of this store", "photos", "alice", func(k *fakeKube) {
			k.objects["ObjectBucket"] = append(k.objects["ObjectBucket"], claimOf("photos", testStore, "obc-x"))
		}, all(false)},
		{"claim of another store", "photos", "alice", func(k *fakeKube) {
			k.objects["ObjectBucket"] = append(k.objects["ObjectBucket"], claimOf("photos", "other", "obc-x"))
		}, none},
		{"claim of another bucket", "photos", "alice", func(k *fakeKube) {
			k.objects["ObjectBucket"] = append(k.objects["ObjectBucket"], claimOf("videos", testStore, "obc-x"))
		}, none},
		{"claim of this store named by its bucketHost only", "photos", "alice", func(k *fakeKube) {
			k.objects["ObjectBucket"] = append(k.objects["ObjectBucket"], hostClaimOf("photos", "rook-ceph-rgw-"+testStore+"."+testStoreNS+".svc.cluster.local."))
		}, all(false)},
		{"claim of another store named by its bucketHost only", "photos", "alice", func(k *fakeKube) {
			k.objects["ObjectBucket"] = append(k.objects["ObjectBucket"], hostClaimOf("photos", "rook-ceph-rgw-other."+testStoreNS+".svc"))
		}, none},
		{"claim whose host only starts like the store's", "photos", "alice", func(k *fakeKube) {
			k.objects["ObjectBucket"] = append(k.objects["ObjectBucket"], hostClaimOf("photos", "rook-ceph-rgw-"+testStore+"."+testStoreNS+".svcx"))
		}, none},
		{"COSI bucket of the Rook driver", "photos", "alice", func(k *fakeKube) { k.objects["Bucket"] = append(k.objects["Bucket"], cosiOf("photos", rookDriver)) }, all(false)},
		{"COSI bucket of the bare driver name", "photos", "alice", func(k *fakeKube) {
			k.objects["Bucket"] = append(k.objects["Bucket"], cosiOf("photos", "ceph.objectstorage.k8s.io"))
		}, all(false)},
		{"COSI bucket of another driver", "photos", "alice", func(k *fakeKube) {
			k.objects["Bucket"] = append(k.objects["Bucket"], cosiOf("photos", "minio.objectstorage.k8s.io"))
		}, none},
		{"COSI bucket of a look-alike driver", "photos", "alice", func(k *fakeKube) {
			k.objects["Bucket"] = append(k.objects["Bucket"], cosiOf("photos", "evilceph.objectstorage.k8s.io"))
		}, none},
		{"Rook's health checker", "rook-ceph-bucket-checker-1a2b", "alice", nil, all(true)},
		{"Rook's admin user", "photos", api.RookAdminUser, nil, all(true)},
		{"the dashboard user", "photos", api.RookDashboardUser, nil, all(true)},
		{"Cefiro's admin user", "photos", "my-store-cefiro-admin", nil, all(true)},
	}
	for _, tc := range cases {
		for op, args := range bucketWrites {
			t.Run(tc.name+"/"+op, func(t *testing.T) {
				e := newEnv(t)
				e.rgw.add(&fakeUser{ID: "bob"})
				e.rgw.buckets[tc.bucket] = &fakeBucket{Name: tc.bucket, Owner: tc.owner, Main: &fakeUsage{Size: 0, SizeActual: 0, Objects: 0}}
				if tc.kube != nil {
					tc.kube(e.kube)
				}
				args = append([]string{}, args...)
				args[1] = tc.bucket
				res, err := e.run(op, args...)
				if tc.refused[op] {
					wantCode(t, err, api.CodeManagedBucket)
					assert.True(t, notStarted(err))
					assert.Empty(t, e.rgw.writes(), "no write request")
					require.NotNil(t, res.Before, "the refusal carries the guard read")
					assert.Equal(t, tc.owner, res.Before.Owner)
					return
				}
				// Whatever it answers, it is not the class that refused it.
				if err != nil {
					code, _ := CodeOf(err)
					assert.NotEqual(t, api.CodeManagedBucket, code)
				}
				assert.NotEmpty(t, e.rgw.writes(), "the write was sent")
			})
		}
	}
	t.Run("a refusal is judged after the guard read and before any other request", func(t *testing.T) {
		e := newEnv(t)
		e.kube.objects["ObjectBucket"] = []unstructured.Unstructured{claimOf("photos", testStore, "obc-x")}
		_, err := e.run(api.OpBucketRemove, "bucket", "photos", "purge_objects", "false")
		wantCode(t, err, api.CodeManagedBucket)
		reqs := e.rgw.seen()
		require.Len(t, reqs, 1)
		assert.Equal(t, recorded{http.MethodGet, "/admin/bucket", q("bucket", "photos")}, reqs[0])
	})
	t.Run("a live list that cannot be read is managed_unchecked, not started", func(t *testing.T) {
		for _, kind := range []string{"ObjectBucket", "Bucket"} {
			for op, args := range bucketWrites {
				e := newEnv(t)
				e.kube.listErr[kind] = fmt.Errorf("list failed")
				_, err := e.run(op, args...)
				wantCode(t, err, api.CodeManagedUnchecked)
				assert.True(t, notStarted(err), kind+" "+op)
				assert.Empty(t, e.rgw.writes())
			}
		}
	})
	t.Run("reads are never refused", func(t *testing.T) {
		e := newEnv(t)
		e.kube.objects["ObjectBucket"] = []unstructured.Unstructured{claimOf("photos", testStore, "obc-x")}
		e.kube.objects["Bucket"] = []unstructured.Unstructured{cosiOf("photos", rookDriver)}
		e.kube.listErr["ObjectBucket"] = fmt.Errorf("list failed")
		for op, args := range map[string][]string{api.OpBucketStats: {"bucket", "photos"}, api.OpBucketRateLimitGet: {"bucket", "photos"}, api.OpBucketList: nil} {
			_, err := e.run(op, args...)
			require.NoError(t, err, op)
		}
	})
}

// ---- criterion 6 ----

func manyBuckets(e *env, prefix string, n int) {
	for i := 0; i < n; i++ {
		e.addBucket(fmt.Sprintf("%s-%04d", prefix, i), "alice", 1, 100)
	}
}

// TestBucketListPagesBoundsAndUnread: criterion 6.
func TestBucketListPagesBoundsAndUnread(t *testing.T) {
	t.Run("one page, the prefix, sorted, and the guard read of each", func(t *testing.T) {
		e := newEnv(t)
		manyBuckets(e, "app", 3)
		e.addBucket("zzz", "bob", 0, 0)
		res, err := e.run(api.OpBucketList, "prefix", "app")
		require.NoError(t, err)
		l := res.BucketList
		assert.Equal(t, 3, l.Total)
		assert.False(t, l.Truncated)
		assert.Empty(t, l.Unread)
		require.Len(t, l.Buckets, 3)
		assert.Equal(t, "app-0000", l.Buckets[0].Bucket)
		assert.Equal(t, "app-0002", l.Buckets[2].Bucket)
		assert.Equal(t, "alice", l.Buckets[0].Owner)
		assert.EqualValues(t, 100, l.Buckets[0].SizeActualBytes)
		assert.EqualValues(t, 1, l.Buckets[0].Objects)
		meta := 0
		for _, r := range e.rgw.seen() {
			if r.Path == "/admin/metadata/bucket" {
				meta++
				assert.Equal(t, q("max-entries", "1000"), r.Query)
			}
		}
		assert.Equal(t, 1, meta)
		checkRequests(t, api.OpBucketList, e.rgw.seen())
	})
	t.Run("more than 200 names are cut and say so", func(t *testing.T) {
		e := newEnv(t)
		manyBuckets(e, "app", 250)
		res, err := e.run(api.OpBucketList, "prefix", "app")
		require.NoError(t, err)
		assert.Equal(t, 250, res.BucketList.Total)
		assert.True(t, res.BucketList.Truncated)
		assert.Len(t, res.BucketList.Buckets, api.BucketListReads)
		assert.Equal(t, "app-0199", res.BucketList.Buckets[199].Bucket, "the first 200 of the sorted names")
		reads := 0
		for _, r := range e.rgw.seen() {
			if r.Path == "/admin/bucket" {
				reads++
			}
		}
		assert.Equal(t, api.BucketListReads, reads)
	})
	t.Run("ten pages at most, the marker moves on, and a tenth page still truncated says so", func(t *testing.T) {
		e := newEnv(t)
		delete(e.rgw.buckets, "photos")
		for i := 0; i < 10_500; i++ {
			e.rgw.ghosts = append(e.rgw.ghosts, fmt.Sprintf("zz-%05d", i))
		}
		res, err := e.run(api.OpBucketList, "prefix", "zz-")
		require.NoError(t, err)
		assert.True(t, res.BucketList.Truncated)
		assert.Equal(t, api.BucketListNames, res.BucketList.Total)
		var markers []string
		for _, r := range e.rgw.seen() {
			if r.Path == "/admin/metadata/bucket" {
				markers = append(markers, r.Query.Get("marker"))
			}
		}
		require.Len(t, markers, 10)
		assert.Equal(t, "", markers[0])
		assert.Equal(t, "zz-00999", markers[1])
		assert.Equal(t, "zz-08999", markers[9])
		assert.Len(t, res.BucketList.Unread, api.BucketListReads, "the names the gateway no longer holds are unread, never dropped")
	})
	t.Run("exactly ten full pages with nothing more is not truncated", func(t *testing.T) {
		e := newEnv(t)
		delete(e.rgw.buckets, "photos")
		// 10,000 names fill ten pages exactly; only 150 match the prefix, so the 200-read limit cannot mask the flag.
		for i := 0; i < 10_000; i++ {
			prefix := "aa-"
			if i >= 9_850 {
				prefix = "zz-"
			}
			e.rgw.ghosts = append(e.rgw.ghosts, fmt.Sprintf("%s%05d", prefix, i))
		}
		res, err := e.run(api.OpBucketList, "prefix", "zz-")
		require.NoError(t, err)
		assert.Equal(t, 150, res.BucketList.Total)
		assert.False(t, res.BucketList.Truncated, "the tenth page was the last one")
		pages := 0
		for _, r := range e.rgw.seen() {
			if r.Path == "/admin/metadata/bucket" {
				pages++
			}
		}
		assert.Equal(t, 10, pages)
	})
	t.Run("more matches than the 200 reads are cut and say so, apart from the page limit", func(t *testing.T) {
		e := newEnv(t)
		for i := 0; i < 2500; i++ {
			e.rgw.ghosts = append(e.rgw.ghosts, fmt.Sprintf("zz-%05d", i))
		}
		res, err := e.run(api.OpBucketList, "prefix", "zz-")
		require.NoError(t, err)
		assert.Equal(t, 2500, res.BucketList.Total)
		assert.True(t, res.BucketList.Truncated, "more than 200 matched")
	})
	t.Run("a name outside the bucket form is not read and is unread", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.ghosts = []string{"tenant/bucket", "UPPER", "ab"}
		e.addBucket("good-one", "alice", 0, 0)
		res, err := e.run(api.OpBucketList)
		require.NoError(t, err)
		assert.Equal(t, 5, res.BucketList.Total) // photos, good-one and the three
		assert.ElementsMatch(t, []string{"tenant/bucket", "UPPER", "ab"}, res.BucketList.Unread)
		for _, r := range e.rgw.seen() {
			if r.Path == "/admin/bucket" {
				assert.True(t, api.ValidBucket(r.Query.Get("bucket")), "read %q", r.Query.Get("bucket"))
			}
		}
	})
	t.Run("a bare array is one complete page", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.listBare = true
		res, err := e.run(api.OpBucketList)
		require.NoError(t, err)
		assert.False(t, res.BucketList.Truncated)
		assert.Equal(t, 1, res.BucketList.Total)
	})
	for _, format := range []string{"bare array", "paged object", "oversized final page"} {
		for _, size := range []int{api.BucketListNames, api.BucketListNames + 1} {
			t.Run(fmt.Sprintf("%s with %d names before the prefix filter", format, size), func(t *testing.T) {
				e := newEnv(t)
				// photos is the 10,000th name. Only it and the optional 10,001st match.
				for i := 0; i < api.BucketListNames-1; i++ {
					e.rgw.ghosts = append(e.rgw.ghosts, fmt.Sprintf("aa-%05d", i))
				}
				if size > api.BucketListNames {
					e.rgw.ghosts = append(e.rgw.ghosts, "photos-overflow")
				}
				e.rgw.listBare = format == "bare array"
				if format == "oversized final page" {
					e.rgw.override = func(r *http.Request) (int, string) {
						if r.URL.Path == "/admin/metadata/bucket" && r.URL.Query().Get("marker") != "" {
							q := r.URL.Query()
							q.Set("max-entries", "10000")
							return e.rgw.bucketNames(q)
						}
						return 0, ""
					}
				}
				res, err := e.run(api.OpBucketList, "prefix", "photos")
				require.NoError(t, err)
				assert.Equal(t, size > api.BucketListNames, res.BucketList.Truncated)
				assert.Equal(t, 1, res.BucketList.Total)
				require.Len(t, res.BucketList.Buckets, 1)
				assert.Equal(t, "photos", res.BucketList.Buckets[0].Bucket)
				assert.Empty(t, res.BucketList.Unread)
			})
		}
	}
	t.Run("an empty store is an empty list", func(t *testing.T) {
		e := newEnv(t)
		delete(e.rgw.buckets, "photos")
		res, err := e.run(api.OpBucketList)
		require.NoError(t, err)
		assert.Equal(t, &api.BucketList{Buckets: []api.BucketStats{}, Unread: []string{}}, res.BucketList)
	})
	t.Run("at most four reads at a time", func(t *testing.T) {
		e := newEnv(t)
		manyBuckets(e, "app", 30)
		var inFlight, peak atomic.Int32
		e.rgw.onRequest = func(r *http.Request) {
			if r.URL.Path != "/admin/bucket" {
				return
			}
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			pause(r, 20*time.Millisecond)
		}
		res, err := e.run(api.OpBucketList, "prefix", "app")
		require.NoError(t, err)
		assert.Len(t, res.BucketList.Buckets, 30)
		assert.LessOrEqual(t, peak.Load(), int32(4))
		assert.Greater(t, peak.Load(), int32(1))
	})
	t.Run("a spent budget leaves the rest unread", func(t *testing.T) {
		short := &timeouts{dial: time.Second, handshake: time.Second, header: time.Second, call: time.Second, list: 150 * time.Millisecond}
		e := newEnv(t, func(e *env, c *Config) { c.Timeouts = short })
		manyBuckets(e, "app", 40)
		e.rgw.onRequest = func(r *http.Request) {
			if r.URL.Path == "/admin/bucket" {
				pause(r, 60*time.Millisecond)
			}
		}
		res, err := e.run(api.OpBucketList, "prefix", "app")
		require.NoError(t, err)
		assert.NotEmpty(t, res.BucketList.Unread)
		assert.Equal(t, res.BucketList.Total, len(res.BucketList.Buckets)+len(res.BucketList.Unread))
	})
	t.Run("a failed read is unread, never dropped", func(t *testing.T) {
		e := newEnv(t)
		manyBuckets(e, "app", 3)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/bucket" && r.URL.Query().Get("bucket") == "app-0001" {
				return 500, "boom " + adminSecret
			}
			return 0, ""
		}
		res, err := e.run(api.OpBucketList, "prefix", "app")
		require.NoError(t, err)
		assert.Equal(t, []string{"app-0001"}, res.BucketList.Unread)
		assert.Len(t, res.BucketList.Buckets, 2)
	})
	t.Run("a list that cannot be read is the operation's refusal, never an empty list", func(t *testing.T) {
		for status, want := range map[int]api.Code{403: api.CodeAdminRefused, 500: api.CodeGatewayError} {
			e := newEnv(t)
			e.rgw.override = func(r *http.Request) (int, string) {
				if r.URL.Path == "/admin/metadata/bucket" {
					if status == 500 {
						return gwErr(500, "InternalError")
					}
					return gwErr(status, "AccessDenied")
				}
				return 0, ""
			}
			_, err := e.run(api.OpBucketList)
			wantCode(t, err, want)
			assert.False(t, notStarted(err) && want == api.CodeGatewayError)
		}
		e := newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/metadata/bucket" {
				return 200, `{"keys": 7}`
			}
			return 0, ""
		}
		_, err := e.run(api.OpBucketList)
		wantCode(t, err, api.CodeInvalidResponse)
	})
}

// ---- criteria 11 to 13 ----

func removeArgs(purge string) []string { return []string{"bucket", "photos", "purge_objects", purge} }

// TestBucketRemovalRefusesWhatItCannotPurge: criterion 11.
func TestBucketRemovalRefusesWhatItCannotPurge(t *testing.T) {
	for _, tc := range []struct {
		name    string
		objects int64
		lock    bool
		noField bool
		purge   string
		want    api.Code // "" is a removal
	}{
		{"objects, no purge", 2, false, false, "false", api.CodeBucketNotEmpty},
		{"one object, no purge", 1, false, false, "false", api.CodeBucketNotEmpty},
		{"empty, no purge", 0, false, false, "false", ""},
		{"purge at the bound", api.PurgeBound, false, false, "true", ""},
		{"purge one above the bound", api.PurgeBound + 1, false, false, "true", api.CodeBucketTooLarge},
		{"purge far above the bound", 5_000_000, false, false, "true", api.CodeBucketTooLarge},
		{"purge with object lock", 2, true, false, "true", api.CodeBucketLocked},
		{"purge of an empty locked bucket", 0, true, false, "true", api.CodeBucketLocked},
		{"purge of a bucket that does not say", 2, false, true, "true", api.CodeBucketLocked},
		{"empty locked bucket, no purge", 0, true, false, "false", ""},
		{"empty bucket that does not say, no purge", 0, false, true, "false", ""},
		{"purge without object lock", 3, false, false, "true", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			b := e.addBucket("photos", "alice", tc.objects, 4096)
			b.Lock, b.NoLockField = tc.lock, tc.noField
			res, err := e.run(api.OpBucketRemove, removeArgs(tc.purge)...)
			require.NotNil(t, res.Before, "the guard read is carried either way, for the audit")
			assert.Equal(t, "alice", res.Before.Owner)
			assert.Equal(t, tc.objects, res.Before.Objects)
			if tc.want == "" {
				require.NoError(t, err)
				assert.Len(t, e.rgw.writes(), 1)
				assert.NotContains(t, e.rgw.buckets, "photos")
				return
			}
			wantCode(t, err, tc.want)
			assert.True(t, notStarted(err))
			assert.Empty(t, e.rgw.writes(), "no DELETE")
			assert.Contains(t, e.rgw.buckets, "photos")
		})
	}
}

// TestBucketRemovalRefusesWhatIsTooLargeInBytes: the purge bound counts bytes as well as objects (D4).
func TestBucketRemovalRefusesWhatIsTooLargeInBytes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bytes int64
		want  api.Code
	}{
		{"at the byte bound", api.PurgeBoundBytes, ""},
		{"one byte above the bound", api.PurgeBoundBytes + 1, api.CodeBucketTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.addBucket("photos", "alice", 10, tc.bytes)
			_, err := e.run(api.OpBucketRemove, removeArgs("true")...)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			wantCode(t, err, tc.want)
			assert.True(t, notStarted(err))
			assert.Empty(t, e.rgw.writes(), "no DELETE")
		})
	}
	t.Run("a purge whose size is unreadable is not started", func(t *testing.T) {
		e := newEnv(t)
		e.addBucket("photos", "alice", 10, 4096)
		e.rgw.override = func(r *http.Request) (int, string) {
			if isBucketRead(r) {
				return 200, `{"bucket":"photos","owner":"alice","id":"bucket-id","object_lock_enabled":false,"usage":{"rgw.main":{"num_objects":10}}}`
			}
			return 0, ""
		}
		_, err := e.run(api.OpBucketRemove, removeArgs("true")...)
		wantCode(t, err, api.CodeInvalidResponse)
		assert.True(t, notStarted(err))
		assert.Empty(t, e.rgw.writes())
	})
}

// TestBucketRemovalReadsTheBucketAgainWhenTheGatewayGivesNoOutcome: D4. One more GET of the same bucket follows a
// removal that timed out or failed, and its figures leave as `after`; the code stays the original one.
func TestBucketRemovalReadsTheBucketAgainWhenTheGatewayGivesNoOutcome(t *testing.T) {
	timesOut := func(e *env) {
		e.rgw.onRequest = func(r *http.Request) {
			if r.Method == http.MethodDelete {
				pause(r, 3*time.Second)
			}
		}
	}
	t.Run("a bucket the settle read does not find is reported gone", func(t *testing.T) {
		e := newEnv(t, shortRemove(time.Second))
		e.addBucket("photos", "alice", 10, 4096)
		e.rgw.onRequest = func(r *http.Request) {
			if r.Method == http.MethodDelete {
				e.rgw.mu.Lock()
				delete(e.rgw.buckets, "photos")
				e.rgw.mu.Unlock()
				pause(r, 3*time.Second)
			}
		}
		res, err := e.run(api.OpBucketRemove, removeArgs("true")...)
		wantCode(t, err, api.CodeTimeout)
		assert.False(t, notStarted(err))
		require.NotNil(t, res.After)
		assert.Equal(t, api.RemovalRead{}, *res.After)
	})
	t.Run("a bucket that remains is reported with its figures", func(t *testing.T) {
		e := newEnv(t, shortRemove(time.Second))
		e.addBucket("photos", "alice", 10, 4096)
		timesOut(e)
		res, err := e.run(api.OpBucketRemove, removeArgs("true")...)
		wantCode(t, err, api.CodeTimeout)
		require.NotNil(t, res.After)
		assert.Equal(t, api.RemovalRead{Present: true, SameInstance: true, Objects: 10, SizeActualBytes: 4096}, *res.After)
		var gets int
		for _, r := range e.rgw.seen() {
			if r.Method == http.MethodGet && r.Path == "/admin/bucket" {
				gets++
				assert.Equal(t, q("bucket", "photos"), r.Query)
			}
		}
		assert.Equal(t, 2, gets, "the guard read and exactly one settle read")
	})
	// The settle read is the second GET of the bucket; the DELETE times out. Whatever the settle answer is, unless it is
	// a complete answer for a bucket with an id, the verdict must stay unknown (After == nil).
	for name, answer := range map[string]func() (int, string){
		"a settle read that fails":       func() (int, string) { return 500, `{"Code":"InternalError"}` },
		"a settle read that is not JSON": func() (int, string) { return 200, `<html>` },
		"a settle answer without the bucket's id": func() (int, string) {
			return 200, `{"bucket":"photos","owner":"alice","usage":{"rgw.main":{"num_objects":10,"size_actual":4096}}}`
		},
		"a settle answer without its size_actual": func() (int, string) {
			return 200, `{"bucket":"photos","owner":"alice","id":"bucket-id","usage":{"rgw.main":{"num_objects":10}}}`
		},
		"a settle answer for another bucket's name": func() (int, string) { return 200, `{"bucket":"other","owner":"alice","id":"bucket-id","usage":{}}` },
	} {
		t.Run(name+" gives no outcome", func(t *testing.T) {
			e := newEnv(t, shortRemove(time.Second))
			e.addBucket("photos", "alice", 10, 4096)
			var gets atomic.Int32
			e.rgw.onRequest = func(r *http.Request) {
				if r.Method == http.MethodDelete {
					pause(r, 3*time.Second)
				}
			}
			e.rgw.override = func(r *http.Request) (int, string) {
				if isBucketRead(r) && gets.Add(1) == 2 {
					return answer()
				}
				return 0, ""
			}
			res, err := e.run(api.OpBucketRemove, removeArgs("true")...)
			wantCode(t, err, api.CodeTimeout)
			assert.Nil(t, res.After)
		})
	}
	t.Run("a gateway error is an answered removal", func(t *testing.T) {
		e := newEnv(t)
		e.addBucket("photos", "alice", 10, 4096)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.Method == http.MethodDelete {
				return 500, `{"Code":"ObjectRemovalFailed"}`
			}
			return 0, ""
		}
		res, err := e.run(api.OpBucketRemove, removeArgs("true")...)
		wantCode(t, err, api.CodeGatewayError)
		require.NotNil(t, res.After)
		assert.True(t, res.After.Answered)
		assert.True(t, res.After.Present)
	})
}

// TestBucketRemovalSendsNoSettleReadWhenTheOutcomeIsKnown: success and the refusals leave nothing to settle.
func TestBucketRemovalSendsNoSettleReadWhenTheOutcomeIsKnown(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"success", 0, ""},
		{"BucketNotEmpty", 409, `{"Code":"BucketNotEmpty"}`},
		{"NoSuchBucket", 404, `{"Code":"NoSuchBucket"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.addBucket("photos", "alice", 0, 0)
			e.rgw.override = func(r *http.Request) (int, string) {
				if r.Method == http.MethodDelete && tc.status != 0 {
					return tc.status, tc.body
				}
				return 0, ""
			}
			res, _ := e.run(api.OpBucketRemove, removeArgs("false")...)
			assert.Nil(t, res.After)
			for i, r := range e.rgw.seen() {
				if r.Method == http.MethodDelete {
					assert.Equal(t, len(e.rgw.seen())-1, i, "no request after the DELETE")
				}
			}
		})
	}
}

// shortRemove shortens the bounds: half a second for an ordinary call, which leaves a
// loaded machine time for the TLS handshake, and remove for the removal.
func shortRemove(remove time.Duration) envOption {
	return func(e *env, c *Config) {
		c.Timeouts = &timeouts{dial: time.Second, handshake: time.Second, header: 500 * time.Millisecond, call: 500 * time.Millisecond, list: time.Second, remove: remove}
	}
}

// TestBucketRemovalSendsExactlyItsRequest: criterion 12.
func TestBucketRemovalSendsExactlyItsRequest(t *testing.T) {
	for _, purge := range []string{"true", "false"} {
		t.Run("purge "+purge, func(t *testing.T) {
			e := newEnv(t)
			e.addBucket("photos", "alice", 0, 0)
			_, err := e.run(api.OpBucketRemove, removeArgs(purge)...)
			require.NoError(t, err)
			reqs := e.rgw.seen()
			require.Len(t, reqs, 2)
			assert.Equal(t, recorded{http.MethodGet, "/admin/bucket", q("bucket", "photos")}, reqs[0], "the guard read first")
			assert.Equal(t, recorded{http.MethodDelete, "/admin/bucket", q("bucket", "photos", "purge-objects", purge)}, reqs[1])
			checkRequests(t, api.OpBucketRemove, reqs)
		})
	}
	t.Run("the removal has 60 s beyond the 15 s of every other call, as call and as response header", func(t *testing.T) {
		e := newEnv(t, shortRemove(3*time.Second))
		e.addBucket("photos", "alice", 0, 0)
		e.rgw.onRequest = func(r *http.Request) {
			if r.Method == http.MethodDelete {
				pause(r, 1500*time.Millisecond)
			}
		}
		_, err := e.run(api.OpBucketRemove, removeArgs("false")...)
		require.NoError(t, err, "a removal slower than an ordinary call is not cut at the ordinary bound")
		assert.NotContains(t, e.rgw.buckets, "photos")
	})
	t.Run("every other call keeps its own bound", func(t *testing.T) {
		e := newEnv(t, shortRemove(3*time.Second))
		e.addBucket("photos", "alice", 0, 0)
		e.rgw.onRequest = func(r *http.Request) {
			if r.Method == http.MethodGet {
				pause(r, 1500*time.Millisecond)
			}
		}
		_, err := e.run(api.OpBucketRemove, removeArgs("false")...)
		wantCode(t, err, api.CodeTimeout)
		assert.True(t, notStarted(err), "a guard read that timed out changed nothing")
		assert.Empty(t, e.rgw.writes())
	})
	t.Run("past its own bound the removal is an unknown outcome", func(t *testing.T) {
		e := newEnv(t, shortRemove(time.Second))
		e.addBucket("photos", "alice", 0, 0)
		e.rgw.onRequest = func(r *http.Request) {
			if r.Method == http.MethodDelete {
				pause(r, 3*time.Second)
			}
		}
		res, err := e.run(api.OpBucketRemove, removeArgs("false")...)
		wantCode(t, err, api.CodeTimeout)
		assert.False(t, notStarted(err))
		require.NotNil(t, res.Before)
	})
}

// TestBucketRemovalOutcomes: criterion 13.
func TestBucketRemovalOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		body       string
		want       api.Code
		notStarted bool
	}{
		{"BucketNotEmpty", 409, `{"Code":"BucketNotEmpty"}`, api.CodeBucketNotEmpty, true},
		{"NoSuchBucket", 404, `{"Code":"NoSuchBucket"}`, api.CodeNoSuchBucket, true},
		{"ObjectRemovalFailed", 500, `{"Code":"ObjectRemovalFailed"}`, api.CodeGatewayError, false},
		{"another error", 400, `{"Code":"SomethingNew"}`, api.CodeGatewayError, false},
		{"internal error", 500, `{"Code":"InternalError"}`, api.CodeGatewayError, false},
		{"a 502 with no document", 502, "bad gateway", api.CodeGatewayError, false},
		{"a 503", 503, `{"Code":"ServiceUnavailable"}`, api.CodeGatewayError, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.addBucket("photos", "alice", 0, 0)
			e.rgw.override = func(r *http.Request) (int, string) {
				if r.Method == http.MethodDelete {
					return tc.status, tc.body
				}
				return 0, ""
			}
			res, err := e.run(api.OpBucketRemove, removeArgs("false")...)
			wantCode(t, err, tc.want)
			assert.Equal(t, tc.notStarted, notStarted(err))
			require.NotNil(t, res.Before, "the audit names what the bucket held")
			if !tc.notStarted {
				assert.Contains(t, api.TextFor(api.OpBucketRemove, tc.want, true), "Outcome unknown: some of the bucket's objects may have been removed")
				assert.NotContains(t, err.Error(), "ObjectRemovalFailed", "never the gateway's text")
			}
		})
	}
	t.Run("a gateway that is gone after the request was sent is an unknown outcome", func(t *testing.T) {
		e := newEnv(t, shortRemove(time.Second))
		e.addBucket("photos", "alice", 0, 0)
		e.rgw.onRequest = func(r *http.Request) {
			if r.Method == http.MethodDelete {
				pause(r, 2*time.Second)
			}
		}
		_, err := e.run(api.OpBucketRemove, removeArgs("false")...)
		assert.False(t, notStarted(err))
	})
	t.Run("a bucket that is not there is refused at the guard read", func(t *testing.T) {
		e := newEnv(t)
		_, err := e.run(api.OpBucketRemove, "bucket", "nothere", "purge_objects", "false")
		wantCode(t, err, api.CodeNoSuchBucket)
		assert.True(t, notStarted(err))
		assert.Empty(t, e.rgw.writes())
	})
}

// ---- criteria 16 and 17 ----

// TestBucketLinkRefusesTargets: criterion 16.
func TestBucketLinkRefusesTargets(t *testing.T) {
	for _, tc := range []struct {
		name  string
		uid   string
		setup func(e *env)
		want  api.Code
	}{
		{"a user the gateway does not hold", "ghost", nil, api.CodeNoSuchUser},
		{"a system user", "sys", func(e *env) { e.rgw.add(&fakeUser{ID: "sys", System: true}) }, api.CodePrivilegedUser},
		{"an admin user", "adm", func(e *env) { e.rgw.add(&fakeUser{ID: "adm", Admin: true}) }, api.CodePrivilegedUser},
		{"a user of an account", "acct", func(e *env) { e.rgw.add(&fakeUser{ID: "acct", AccountID: "RGW111"}) }, api.CodePrivilegedUser},
		{"a claim's user by its name", "obc-apps-x", func(e *env) { e.rgw.add(&fakeUser{ID: "obc-apps-x"}) }, api.CodeManagedUser},
		{"the dashboard user", api.RookDashboardUser, func(e *env) { e.rgw.add(&fakeUser{ID: api.RookDashboardUser}) }, api.CodeManagedUser},
		{"another admin user", "x-cefiro-admin", func(e *env) { e.rgw.add(&fakeUser{ID: "x-cefiro-admin"}) }, api.CodeManagedUser},
		{"a CephObjectStoreUser of the store", "svc", func(e *env) {
			e.rgw.add(&fakeUser{ID: "svc"})
			e.kube.objects["CephObjectStoreUser"] = append(e.kube.objects["CephObjectStoreUser"], obj("ceph.rook.io/v1", "CephObjectStoreUser", "apps", "svc", map[string]any{"store": testStore, "clusterNamespace": testStoreNS}))
		}, api.CodeManagedUser},
		{"a user an ObjectBucket names", "carol", func(e *env) {
			e.rgw.add(&fakeUser{ID: "carol"})
			e.kube.objects["ObjectBucket"] = append(e.kube.objects["ObjectBucket"], claimOf("videos", testStore, "carol"))
		}, api.CodeManagedUser},
		{"a list that cannot be read", "bob", func(e *env) { e.kube.listErr["ObjectBucket"] = fmt.Errorf("x") }, api.CodeManagedUnchecked},
		{"the bucket's owner", "alice", nil, api.CodeAlreadyOwner},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.rgw.add(&fakeUser{ID: "bob"})
			if tc.setup != nil {
				tc.setup(e)
			}
			res, err := e.run(api.OpBucketLink, "bucket", "photos", "uid", tc.uid)
			wantCode(t, err, tc.want)
			assert.True(t, notStarted(err))
			assert.Empty(t, e.rgw.writes(), "no PUT")
			assert.Equal(t, "alice", e.rgw.buckets["photos"].Owner)
			require.NotNil(t, res.Before)
			assert.Equal(t, gets(e.rgw.seen()), e.rgw.seen(), "reads only")
			assert.Equal(t, "/admin/bucket", e.rgw.seen()[0].Path, "the guard read comes first")
		})
	}
	t.Run("a target the gateway fails to read is not started, with the read's text", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.add(&fakeUser{ID: "bob"})
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/user" {
				return gwErr(500, "InternalError")
			}
			return 0, ""
		}
		_, err := e.run(api.OpBucketLink, "bucket", "photos", "uid", "bob")
		wantCode(t, err, api.CodeGatewayError)
		assert.True(t, notStarted(err))
		assert.Empty(t, e.rgw.writes())
	})
}

// TestBucketLinkSendsTheGuardReadsID: criterion 17.
func TestBucketLinkSendsTheGuardReadsID(t *testing.T) {
	t.Run("exactly its request", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.add(&fakeUser{ID: "bob"})
		e.rgw.buckets["photos"].ID = "7f3a9c.1234.5"
		res, err := e.run(api.OpBucketLink, "bucket", "photos", "uid", "bob")
		require.NoError(t, err)
		reqs := e.rgw.seen()
		require.Len(t, reqs, 3)
		assert.Equal(t, recorded{http.MethodGet, "/admin/bucket", q("bucket", "photos")}, reqs[0])
		assert.Equal(t, recorded{http.MethodGet, "/admin/user", q("uid", "bob")}, reqs[1])
		assert.Equal(t, recorded{http.MethodPut, "/admin/bucket", q("bucket", "photos", "bucket-id", "7f3a9c.1234.5", "uid", "bob")}, reqs[2])
		assert.Equal(t, "bob", e.rgw.buckets["photos"].Owner)
		assert.Equal(t, "alice", res.Before.Owner, "the previous owner is the result's, for the audit")
		checkRequests(t, api.OpBucketLink, reqs)
	})
	for _, tc := range []struct {
		name   string
		status int
		body   string
		pause  bool
	}{
		{"BucketLinkFailed", 500, `{"Code":"BucketLinkFailed"}`, false},
		{"BucketUnlinkFailed", 500, `{"Code":"BucketUnlinkFailed"}`, false},
		{"another error", 400, `{"Code":"Weird"}`, false},
		{"a 503", 503, `{"Code":"ServiceUnavailable"}`, false},
		{"a timeout", 0, "", true},
	} {
		t.Run("unknown outcome: "+tc.name, func(t *testing.T) {
			e := newEnv(t, shortRemove(time.Second))
			e.rgw.add(&fakeUser{ID: "bob"})
			e.rgw.override = func(r *http.Request) (int, string) {
				if r.Method == http.MethodPut {
					if tc.pause {
						pause(r, 3*time.Second)
					}
					if tc.status != 0 {
						return tc.status, tc.body
					}
				}
				return 0, ""
			}
			res, err := e.run(api.OpBucketLink, "bucket", "photos", "uid", "bob")
			require.Error(t, err)
			assert.False(t, notStarted(err), "the bucket may have left its owner")
			code, _ := CodeOf(err)
			assert.Equal(t, "Outcome unknown: read the bucket's owner before retrying", api.TextFor(api.OpBucketLink, code, true))
			require.NotNil(t, res.Before)
			assert.Equal(t, "alice", res.Before.Owner)
		})
	}
}

// ---- criterion 18 ----

// TestBucketQuotaUsesTheGuardReadsOwner: criterion 18.
func TestBucketQuotaUsesTheGuardReadsOwner(t *testing.T) {
	quotaArgs := func(enabled, size, objects string, extra ...string) []string {
		return append([]string{"bucket", "photos", "enabled", enabled, "max_size", size, "max_objects", objects}, extra...)
	}
	t.Run("exactly its request, with the read's owner", func(t *testing.T) {
		e := newEnv(t)
		res, err := e.run(api.OpBucketQuotaSet, quotaArgs("true", "1073741824", "1000")...)
		require.NoError(t, err)
		reqs := e.rgw.seen()
		require.Len(t, reqs, 2)
		assert.Equal(t, recorded{http.MethodGet, "/admin/bucket", q("bucket", "photos")}, reqs[0])
		assert.Equal(t, recorded{http.MethodPut, "/admin/bucket", q("quota", "", "uid", "alice", "bucket", "photos", "enabled", "true", "max-size", "1073741824", "max-objects", "1000")}, reqs[1])
		assert.Equal(t, "alice", res.Before.Owner)
		checkRequests(t, api.OpBucketQuotaSet, reqs)
	})
	t.Run("the owner follows the read, and the request cannot name one", func(t *testing.T) {
		e := newEnv(t)
		e.addBucket("photos", "someone.else-2", 0, 0)
		_, err := e.run(api.OpBucketQuotaSet, quotaArgs("true", "10", "10")...)
		require.NoError(t, err)
		assert.Equal(t, "someone.else-2", e.rgw.seen()[1].Query.Get("uid"))
		full := baseArgs(quotaArgs("true", "10", "10", "uid", "mallory")...)
		_, _, err = e.exec.Execute(context.Background(), testStoreNS, api.OpBucketQuotaSet, full)
		wantCode(t, err, api.CodeInvalidArguments)
	})
	t.Run("an owner outside the user id form is not sent", func(t *testing.T) {
		for _, owner := range []string{"", "bad owner", "a&uid=root", "ten/ant", "-lead"} {
			e := newEnv(t)
			e.addBucket("photos", owner, 0, 0)
			_, err := e.run(api.OpBucketQuotaSet, quotaArgs("true", "10", "10")...)
			wantCode(t, err, api.CodeInvalidResponse)
			assert.True(t, notStarted(err), owner)
			assert.Empty(t, e.rgw.writes())
		}
	})
	for _, tc := range []struct {
		name                  string
		enabled, size, object string
		extra                 []string
		want                  api.Code
	}{
		{"size below the usage", "true", "4095", "-1", nil, api.CodeQuotaBelowUsage},
		{"objects below the usage", "true", "-1", "1", nil, api.CodeQuotaBelowUsage},
		{"zero is below the usage", "true", "0", "-1", nil, api.CodeQuotaBelowUsage},
		{"size at the usage", "true", "4096", "2", nil, ""},
		{"unlimited", "true", "-1", "-1", nil, ""},
		{"below the usage, disabled", "false", "10", "0", nil, ""},
		{"below the usage, confirmed", "true", "10", "0", []string{"confirm_below_usage", "true"}, ""},
		{"below the usage, confirm false", "true", "10", "0", []string{"confirm_below_usage", "false"}, api.CodeQuotaBelowUsage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			res, err := e.run(api.OpBucketQuotaSet, quotaArgs(tc.enabled, tc.size, tc.object, tc.extra...)...)
			if tc.want == "" {
				require.NoError(t, err)
				assert.Len(t, e.rgw.writes(), 1)
				return
			}
			wantCode(t, err, tc.want)
			assert.True(t, notStarted(err))
			assert.Empty(t, e.rgw.writes())
			require.NotNil(t, res.Before)
			assert.EqualValues(t, 4096, res.Before.SizeActualBytes)
		})
	}
}

// ---- criteria 19 and 20 ----

func withRateLimit(e *env, limit map[string]any) { e.rgw.buckets["photos"].RateLimit = limit }

// TestBucketRateLimitSetSendsOnlyTheBucketScope: criterion 19.
func TestBucketRateLimitSetSendsOnlyTheBucketScope(t *testing.T) {
	args := bucketWrites[api.OpBucketRateLimitSet]
	t.Run("the guard read, the previous values, and the one POST", func(t *testing.T) {
		e := newEnv(t)
		withRateLimit(e, map[string]any{"max_read_ops": 5, "max_write_ops": 6, "max_read_bytes": 7, "max_write_bytes": 8, "enabled": true})
		var auth []string
		var mu sync.Mutex
		e.rgw.onRequest = func(r *http.Request) {
			if r.URL.Path == "/admin/ratelimit" {
				mu.Lock()
				auth = append(auth, r.Header.Get("Authorization"))
				mu.Unlock()
			}
		}
		res, err := e.run(api.OpBucketRateLimitSet, args...)
		require.NoError(t, err)
		reqs := e.rgw.seen()
		require.Len(t, reqs, 3)
		assert.Equal(t, recorded{http.MethodGet, "/admin/bucket", q("bucket", "photos")}, reqs[0])
		assert.Equal(t, recorded{http.MethodGet, "/admin/ratelimit", q("ratelimit-scope", "bucket", "bucket", "photos")}, reqs[1])
		assert.Equal(t, recorded{http.MethodPost, "/admin/ratelimit", q("ratelimit-scope", "bucket", "bucket", "photos", "enabled", "true",
			"max-read-ops", "10", "max-write-ops", "20", "max-read-bytes", "30", "max-write-bytes", "40")}, reqs[2])
		assert.Equal(t, &api.RateLimit{Enabled: true, MaxReadOps: 5, MaxWriteOps: 6, MaxReadBytes: 7, MaxWriteBytes: 8}, res.RateLimitBefore)
		require.NotNil(t, res.Before)
		assert.Equal(t, "alice", res.Before.Owner)
		require.Len(t, auth, 2)
		for _, a := range auth {
			assert.Contains(t, a, "AWS4-HMAC-SHA256")
			assert.Contains(t, a, "Credential="+adminAccess+"/", "signed with the admin user's keys")
			assert.NotContains(t, a, adminSecret)
		}
		for _, r := range reqs {
			for _, never := range []string{"uid", "tenant", "global", "max-list-ops", "max-delete-ops"} {
				assert.False(t, r.Query.Has(never), never)
			}
			if r.Path == "/admin/ratelimit" {
				assert.Equal(t, "bucket", r.Query.Get("ratelimit-scope"))
			}
		}
		checkRequests(t, api.OpBucketRateLimitSet, reqs)
	})
	t.Run("a rate limit that cannot be read stops the write, not started", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/ratelimit" {
				return gwErr(500, "InternalError")
			}
			return 0, ""
		}
		res, err := e.run(api.OpBucketRateLimitSet, args...)
		require.Error(t, err)
		assert.True(t, notStarted(err))
		assert.Empty(t, e.rgw.writes())
		require.NotNil(t, res.Before)
		assert.Nil(t, res.RateLimitBefore)
	})
	t.Run("a POST that fails is an unknown outcome carrying both reads", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.Method == http.MethodPost {
				return gwErr(500, "InternalError")
			}
			return 0, ""
		}
		res, err := e.run(api.OpBucketRateLimitSet, args...)
		wantCode(t, err, api.CodeGatewayError)
		assert.False(t, notStarted(err))
		require.NotNil(t, res.Before)
		require.NotNil(t, res.RateLimitBefore)
	})
	t.Run("a bucket the gateway does not hold is refused at the guard read", func(t *testing.T) {
		e := newEnv(t)
		_, err := e.run(api.OpBucketRateLimitSet, append([]string{}, "bucket", "nothere", "enabled", "true", "max_read_ops", "1", "max_write_ops", "1", "max_read_bytes", "1", "max_write_bytes", "1")...)
		wantCode(t, err, api.CodeNoSuchBucket)
		assert.True(t, notStarted(err))
	})
}

// TestBucketRateLimitGetProjectsFiveFields: criterion 20.
func TestBucketRateLimitGetProjectsFiveFields(t *testing.T) {
	t.Run("one GET, five fields and nothing else of the answer", func(t *testing.T) {
		e := newEnv(t)
		withRateLimit(e, map[string]any{"max_read_ops": "11", "max_write_ops": 12, "max_read_bytes": 13, "max_write_bytes": "14", "enabled": true})
		out, _, err := e.exec.Execute(context.Background(), testStoreNS, api.OpBucketRateLimitGet, baseArgs("bucket", "photos"))
		require.NoError(t, err)
		reqs := e.rgw.seen()
		require.Len(t, reqs, 1)
		assert.Equal(t, recorded{http.MethodGet, "/admin/ratelimit", q("ratelimit-scope", "bucket", "bucket", "photos")}, reqs[0])
		var res api.Result
		require.NoError(t, json.Unmarshal([]byte(out), &res))
		assert.Equal(t, &api.RateLimit{Enabled: true, MaxReadOps: 11, MaxWriteOps: 12, MaxReadBytes: 13, MaxWriteBytes: 14}, res.RateLimit)
		var doc map[string]map[string]any
		require.NoError(t, json.Unmarshal([]byte(out), &doc))
		assert.Len(t, doc, 1, "only rate_limit")
		assert.ElementsMatch(t, []string{"enabled", "max_read_ops", "max_write_ops", "max_read_bytes", "max_write_bytes"}, keysOf(doc["rate_limit"]))
		assert.NotContains(t, out, canaryPrefix)
	})
	t.Run("a bare document reads the same, an absent member is zero", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/ratelimit" {
				return 200, `{"max_read_ops": 3, "enabled": true, "max_write_ops": -5}`
			}
			return 0, ""
		}
		res, err := e.run(api.OpBucketRateLimitGet, "bucket", "photos")
		require.NoError(t, err)
		assert.Equal(t, &api.RateLimit{Enabled: true, MaxReadOps: 3}, res.RateLimit)
	})
	t.Run("the gateway's refusals", func(t *testing.T) {
		e := newEnv(t)
		_, err := e.run(api.OpBucketRateLimitGet, "bucket", "nothere")
		wantCode(t, err, api.CodeNoSuchBucket)
		e = newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/ratelimit" {
				return gwErr(403, "AccessDenied")
			}
			return 0, ""
		}
		_, err = e.run(api.OpBucketRateLimitGet, "bucket", "photos")
		wantCode(t, err, api.CodeAdminRefused)
		assert.Contains(t, api.TextFor(api.OpBucketRateLimitGet, api.CodeAdminRefused, false), "ratelimit read")
		e = newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/ratelimit" {
				return 200, `not json ` + adminSecret
			}
			return 0, ""
		}
		_, err = e.run(api.OpBucketRateLimitGet, "bucket", "photos")
		wantCode(t, err, api.CodeInvalidResponse)
		assert.NotContains(t, err.Error(), "CANARY")
	})
}

func keysOf(m map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

// TestSignedRequestsAreClosedToTheirOperation: a signed request outside the operation's (method, path) list is never
// sent.
func TestSignedRequestsAreClosedToTheirOperation(t *testing.T) {
	for _, tc := range []struct{ op, method, path string }{
		{api.OpBucketList, http.MethodPost, pathRateLimit},
		{api.OpBucketList, http.MethodGet, pathRateLimit},
		{api.OpBucketRateLimitGet, http.MethodPost, pathRateLimit},
		{api.OpBucketRateLimitGet, http.MethodGet, pathMetadataBucket},
		{api.OpBucketRateLimitSet, http.MethodDelete, pathRateLimit},
		{api.OpBucketRateLimitSet, http.MethodGet, "/admin/config"},
		{api.OpBucketRemove, http.MethodGet, pathRateLimit},
		{api.OpMultisiteGet, http.MethodGet, pathMetadataBucket},
		{api.OpMultisiteGet, http.MethodGet, "/admin/config"},
		{api.OpUserList, http.MethodGet, pathRealm},
	} {
		t.Run(tc.op+" "+tc.method+" "+tc.path, func(t *testing.T) {
			e := newEnv(t)
			ctx := context.Background()
			target, err := e.exec.resolveStore(ctx, testStoreNS, baseArgs(), false)
			require.NoError(t, err)
			s := e.exec.newSession(target, credentials{accessKey: adminAccess, secretKey: adminSecret}, tc.op)
			_, err = s.signed(ctx, tc.method, tc.path, url.Values{})
			wantCode(t, err, api.CodeInvalidArguments)
			assert.Empty(t, e.rgw.seen())
		})
	}
}

// TestClusterKubeReadsAConfirmedAbsentKindAsEmpty: a cluster without COSI has no COSI Bucket, so the class check
// does not refuse every write; an absence that is not confirmed, like any other failure, fails the list.
func TestClusterKubeReadsAConfirmedAbsentKindAsEmpty(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		confirmed bool
		wantErr   bool
	}{{"confirmed absent", true, false}, {"unconfirmed", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKube(absentLister{confirmed: tc.confirmed}, nil)
			items, err := k.List(ctx, gvkCOSIBucket, "", "")
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Empty(t, items)
		})
	}
}

// ---- audit 2026-11-19: decoders that refuse what they cannot read (AG-03, A05, R06) ----

func TestBucketListRefusesAPageWithoutKeys(t *testing.T) {
	for _, body := range []string{`{"keys":[]}`, `{"keys":["a"],"truncated":null}`, `{"keys":[],"truncated":"null"}`} {
		_, ok := decodeKeyPage([]byte(body))
		require.False(t, ok, body)
	}
	for _, body := range []string{`null`, `{}`, `{"keys":null}`, `{"keys":[],"truncated":"x"}`, `{"keys":["a"],"truncated":true}`, `{"keys":["a"],"truncated":true,"marker":7}`} {
		_, ok := decodeKeyPage([]byte(body))
		assert.False(t, ok, body)
	}
	for _, body := range []string{`[]`, `{"keys":[],"truncated":false}`, `{"keys":[],"truncated":"false"}`, `{"keys":["a"],"truncated":true,"marker":"a"}`, `["a","b"]`} {
		_, ok := decodeKeyPage([]byte(body))
		assert.True(t, ok, body)
	}
	e := newEnv(t)
	e.rgw.override = func(r *http.Request) (int, string) {
		if r.URL.Path == "/admin/metadata/bucket" {
			return 200, `{}`
		}
		return 0, ""
	}
	_, err := e.run(api.OpBucketList)
	wantCode(t, err, api.CodeInvalidResponse)
}

func TestIncompleteBucketUsageCannotAuthorizeRemovalOrQuota(t *testing.T) {
	for _, main := range []string{`{}`, `null`, `{"num_objects":9223372036854775808,"size_actual":8}`} {
		for _, op := range []string{api.OpBucketRemove, api.OpBucketQuotaSet} {
			e := newEnv(t)
			e.addBucket("photos", "alice", 3, 8)
			e.rgw.override = func(r *http.Request) (int, string) {
				if isBucketRead(r) {
					return 200, `{"bucket":"photos","owner":"alice","id":"bucket-id","object_lock_enabled":false,"usage":{"rgw.main":` + main + `}}`
				}
				return 0, ""
			}
			args := removeArgs("true")
			if op == api.OpBucketQuotaSet {
				args = []string{api.ArgBucket, "photos", api.ArgEnabled, "true", api.ArgMaxSize, "50", api.ArgMaxObjects, "50"}
			}
			_, err := e.run(op, args...)
			wantCode(t, err, api.CodeInvalidResponse)
			require.True(t, notStarted(err))
			require.Empty(t, e.rgw.writes())
		}
	}
}

func TestRateLimitRefusesAnUnreadableBound(t *testing.T) {
	read := func(t *testing.T, limit string) (*api.RateLimit, error) {
		e := newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/ratelimit" && r.Method == http.MethodGet {
				return 200, `{"bucket_ratelimit":` + limit + `}`
			}
			return 0, ""
		}
		res, err := e.run(api.OpBucketRateLimitGet, "bucket", "photos")
		return res.RateLimit, err
	}
	_, err := read(t, `{"max_read_ops":"unknown","enabled":true}`)
	wantCode(t, err, api.CodeInvalidResponse)
	_, err = read(t, `{"max_read_ops":{"a":1}}`)
	wantCode(t, err, api.CodeInvalidResponse)
	_, err = read(t, `{"max_read_ops":1,"enabled":"maybe"}`)
	wantCode(t, err, api.CodeInvalidResponse)
	got, err := read(t, `{"max_read_ops":"10","enabled":"true"}`)
	require.NoError(t, err)
	assert.Equal(t, int64(10), got.MaxReadOps)
	assert.True(t, got.Enabled)
	got, err = read(t, `{"enabled":false}`)
	require.NoError(t, err)
	assert.Equal(t, int64(0), got.MaxReadOps, "an absent member stays zero")
}

func TestObjectLockUnreadableIsUnknown(t *testing.T) {
	_, known := objectLock([]byte(`{"object_lock_enabled":"maybe"}`))
	assert.False(t, known)
	on, known := objectLock([]byte(`{"object_lock_enabled":"true"}`))
	assert.True(t, known)
	assert.True(t, on)
}
