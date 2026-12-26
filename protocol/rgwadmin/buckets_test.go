package rgwadmin_test

import (
	"sort"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var bucketOps = []string{
	rgwadmin.OpBucketLink, rgwadmin.OpBucketList, rgwadmin.OpBucketQuotaSet,
	rgwadmin.OpBucketRateLimitGet, rgwadmin.OpBucketRateLimitSet, rgwadmin.OpBucketRemove,
}

// TestBucketOperationsCatalog: docs/specs/object-buckets.md, criterion 1. The six operations sit in the canonical
// catalog beside the sixteen of RGW admin operations, sorted and unique; no other bucket operation exists; the two
// reads are view and read-only, the four writes edit; every one is gated from the generic admin route.
func TestBucketOperationsCatalog(t *testing.T) {
	require.True(t, sort.StringsAreSorted(cephadmin.Operations))
	var buckets []string
	for _, op := range cephadmin.Operations {
		if strings.HasPrefix(op, "rgw_bucket_") {
			buckets = append(buckets, op)
		}
	}
	want := append(append([]string{}, bucketOps...), rgwadmin.OpBucketStats, rgwadmin.OpBucketTraffic)
	sort.Strings(want)
	assert.Equal(t, want, buckets, "no other bucket operation: no bare unlink, index check, reshard or rename")
	for _, op := range []string{"rgw_bucket_unlink", "rgw_bucket_check", "rgw_bucket_reshard", "rgw_bucket_rename"} {
		assert.False(t, cephadmin.IsAllowed(op), op)
	}
	reads := map[string]bool{rgwadmin.OpBucketList: true, rgwadmin.OpBucketRateLimitGet: true}
	for _, op := range bucketOps {
		assert.True(t, rgwadmin.IsOperation(op), op)
		assert.True(t, cephadmin.IsGated(op), "%s is gated from the generic admin route", op)
		assert.Equal(t, cephadmin.ExecutorHTTP, cephadmin.Executor(op), op)
		assert.Equal(t, reads[op], cephadmin.IsReadOnly(op), op)
		assert.Equal(t, reads[op], rgwadmin.IsReadOnly(op), op)
		assert.Equal(t, !reads[op], rgwadmin.IsBucketWrite(op), op)
		want := "edit"
		if reads[op] {
			want = "view"
		}
		assert.Equal(t, want, cephadmin.RequiredPermission(op), op)
		assert.False(t, cephadmin.IsIrreversible(op), "%s binds no FSID: the store UID binds it", op)
	}
	assert.True(t, rgwadmin.IsNativeOnly(rgwadmin.OpBucketQuotaSet))
	assert.True(t, rgwadmin.IsNativeOnly(rgwadmin.OpBucketLink))
	assert.True(t, rgwadmin.IsNativeOnly(rgwadmin.OpBucketRemove))
	assert.False(t, rgwadmin.IsNativeOnly(rgwadmin.OpBucketRateLimitSet), "a rate limit is admitted on claim and COSI buckets")
	assert.True(t, rgwadmin.NeedsConfirm(rgwadmin.OpBucketRemove))
	assert.True(t, rgwadmin.NeedsConfirm(rgwadmin.OpBucketLink))
	assert.False(t, rgwadmin.NeedsConfirm(rgwadmin.OpBucketQuotaSet))
	args := map[string]string{rgwadmin.ArgBucket: "my-bucket"}
	assert.Equal(t, "my-bucket", rgwadmin.ConfirmPhrase(rgwadmin.OpBucketRemove, args))
	assert.Equal(t, "my-bucket", rgwadmin.ConfirmPhrase(rgwadmin.OpBucketLink, args))
}

// TestBucketArgumentForms: docs/specs/object-buckets.md, criterion 2. Each new argument holds its form, the same
// function on both sides; any other key or value is refused.
func TestBucketArgumentForms(t *testing.T) {
	const uid = "5f0c8a1e-2b3d-4e5f-8a9b-0c1d2e3f4a5b"
	with := func(op string, kv ...string) error {
		m := map[string]string{"store": "my-store", "store_uid": uid}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return rgwadmin.Validate(op, m)
	}
	cases := []struct {
		name string
		op   string
		kv   []string
		ok   bool
	}{
		{"list without prefix", rgwadmin.OpBucketList, nil, true},
		{"list empty prefix", rgwadmin.OpBucketList, []string{"prefix", ""}, true},
		{"list bucket prefix", rgwadmin.OpBucketList, []string{"prefix", "logs.2026-"}, true},
		{"list uppercase prefix", rgwadmin.OpBucketList, []string{"prefix", "Logs"}, false},
		{"list underscore prefix", rgwadmin.OpBucketList, []string{"prefix", "my_bucket"}, false},
		{"list tenant prefix", rgwadmin.OpBucketList, []string{"prefix", "tenant/b"}, false},
		{"list 64 byte prefix", rgwadmin.OpBucketList, []string{"prefix", strings.Repeat("a", 64)}, false},
		{"list 63 byte prefix", rgwadmin.OpBucketList, []string{"prefix", strings.Repeat("a", 63)}, true},
		{"list with bucket", rgwadmin.OpBucketList, []string{"bucket", "my-bucket"}, false},
		{"ratelimit get", rgwadmin.OpBucketRateLimitGet, []string{"bucket", "my-bucket"}, true},
		{"ratelimit get tenant bucket", rgwadmin.OpBucketRateLimitGet, []string{"bucket", "t/my-bucket"}, false},
		{"remove purge", rgwadmin.OpBucketRemove, []string{"bucket", "my-bucket", "purge_objects", "true"}, true},
		{"remove purge missing", rgwadmin.OpBucketRemove, []string{"bucket", "my-bucket"}, false},
		{"remove purge yes", rgwadmin.OpBucketRemove, []string{"bucket", "my-bucket", "purge_objects", "yes"}, false},
		{"remove bypass-gc", rgwadmin.OpBucketRemove, []string{"bucket", "my-bucket", "purge_objects", "true", "bypass_gc", "true"}, false},
		{"link", rgwadmin.OpBucketLink, []string{"bucket", "my-bucket", "uid", "alice"}, true},
		{"link tenant uid", rgwadmin.OpBucketLink, []string{"bucket", "my-bucket", "uid", "t$alice"}, false},
		{"link bucket id", rgwadmin.OpBucketLink, []string{"bucket", "my-bucket", "uid", "alice", "bucket_id", "x"}, false},
		{"quota", rgwadmin.OpBucketQuotaSet, []string{"bucket", "b-1", "enabled", "true", "max_size", "-1", "max_objects", "0"}, true},
		{"quota confirm", rgwadmin.OpBucketQuotaSet, []string{"bucket", "b-1", "enabled", "true", "max_size", "1", "max_objects", "1", "confirm_below_usage", "true"}, true},
		{"quota confirm bad", rgwadmin.OpBucketQuotaSet, []string{"bucket", "b-1", "enabled", "true", "max_size", "1", "max_objects", "1", "confirm_below_usage", "1"}, false},
		{"quota max_size -2", rgwadmin.OpBucketQuotaSet, []string{"bucket", "b-1", "enabled", "true", "max_size", "-2", "max_objects", "1"}, false},
		{"quota uid", rgwadmin.OpBucketQuotaSet, []string{"bucket", "b-1", "enabled", "true", "max_size", "1", "max_objects", "1", "uid", "alice"}, false},
		{"ratelimit set", rgwadmin.OpBucketRateLimitSet, []string{"bucket", "b-1", "enabled", "true", "max_read_ops", "1000000000", "max_write_ops", "0", "max_read_bytes", "4611686018427387904", "max_write_bytes", "0"}, true},
		{"ratelimit ops over", rgwadmin.OpBucketRateLimitSet, []string{"bucket", "b-1", "enabled", "true", "max_read_ops", "1000000001", "max_write_ops", "0", "max_read_bytes", "0", "max_write_bytes", "0"}, false},
		{"ratelimit bytes over", rgwadmin.OpBucketRateLimitSet, []string{"bucket", "b-1", "enabled", "true", "max_read_ops", "0", "max_write_ops", "0", "max_read_bytes", "4611686018427387905", "max_write_bytes", "0"}, false},
		{"ratelimit negative", rgwadmin.OpBucketRateLimitSet, []string{"bucket", "b-1", "enabled", "true", "max_read_ops", "-1", "max_write_ops", "0", "max_read_bytes", "0", "max_write_bytes", "0"}, false},
		{"ratelimit leading zero", rgwadmin.OpBucketRateLimitSet, []string{"bucket", "b-1", "enabled", "true", "max_read_ops", "01", "max_write_ops", "0", "max_read_bytes", "0", "max_write_bytes", "0"}, false},
		{"ratelimit missing one", rgwadmin.OpBucketRateLimitSet, []string{"bucket", "b-1", "enabled", "true", "max_read_ops", "0", "max_write_ops", "0", "max_read_bytes", "0"}, false},
		{"ratelimit global", rgwadmin.OpBucketRateLimitSet, []string{"bucket", "b-1", "enabled", "true", "max_read_ops", "0", "max_write_ops", "0", "max_read_bytes", "0", "max_write_bytes", "0", "global", "true"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := with(tc.op, tc.kv...)
			if tc.ok {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, rgwadmin.ErrInvalidArguments)
			}
		})
	}
}

// TestBucketRefusalCodes: docs/specs/object-buckets.md, criterion 27. The six new codes are not started and carry
// their fixed texts; an unknown outcome of a removal or a link names the bucket.
func TestBucketRefusalCodes(t *testing.T) {
	texts := map[rgwadmin.Code]string{
		rgwadmin.CodeBucketNotEmpty:  "The bucket holds objects: remove them, or remove the bucket with its objects",
		rgwadmin.CodeBucketTooLarge:  "The bucket holds more than 1,000 objects or 10 GiB, too much for Cefiro to purge: empty it with an S3 client or radosgw-admin first",
		rgwadmin.CodeBucketLocked:    "The bucket has object lock: Cefiro does not purge it",
		rgwadmin.CodeAlreadyOwner:    "This user already owns the bucket",
		rgwadmin.CodeQuotaBelowUsage: "This quota is below what the bucket already holds: the gateway will refuse every write to it. Confirm to set it anyway",
		rgwadmin.CodeManagedBucket:   "Rook, a COSI driver or Cefiro manages this bucket; nothing was changed",
	}
	for code, text := range texts {
		assert.True(t, rgwadmin.NotStarted(code), code)
		assert.Equal(t, text, rgwadmin.Text(code, true), code)
	}
	assert.Equal(t, 1_000, rgwadmin.PurgeBound)
	assert.Equal(t, int64(10<<30), rgwadmin.PurgeBoundBytes)
	for _, code := range []rgwadmin.Code{rgwadmin.CodeTimeout, rgwadmin.CodeGatewayError, rgwadmin.CodeInvalidResponse} {
		assert.Equal(t, "Outcome unknown: some of the bucket's objects may have been removed. Read the bucket again after a few minutes: Cefiro settles the removal from that read",
			rgwadmin.TextFor(rgwadmin.OpBucketRemove, code, true), code)
		assert.Equal(t, "Outcome unknown: read the bucket's owner before retrying", rgwadmin.TextFor(rgwadmin.OpBucketLink, code, true), code)
		assert.NotContains(t, rgwadmin.TextFor(rgwadmin.OpBucketQuotaSet, code, true), "user", code)
		assert.Equal(t, rgwadmin.Text(code, true), rgwadmin.TextFor(rgwadmin.OpUserRemove, code, true), "user operations keep their texts")
	}
	assert.Equal(t, rgwadmin.Text(rgwadmin.CodeNoSuchBucket, true), rgwadmin.TextFor(rgwadmin.OpBucketRemove, rgwadmin.CodeNoSuchBucket, true))
	assert.Contains(t, rgwadmin.Text(rgwadmin.CodeAdminRefused, false), "ratelimit read", "criterion 20")
}
