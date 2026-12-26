package native

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// go-ceph v0.41.0's GetMirrorUUID returns the UUID with the NUL librbd counts
// in its size (the lab's relocate of 2026-11-15 stalled on it): the pool's
// mirror UUID is read without it, so it is the 36 characters Ceph prints and
// the ones the standby's copy names by primary_mirror_uuid
// (docs/specs/mirroring-failover.md, criteria 21 and 22).
func TestCStringDropsTheTerminatorGoCephKeeps(t *testing.T) {
	const uuid = "0a0a0a0a-1111-4111-8111-111111111111"
	fromGoCeph := string(append([]byte(uuid), 0))
	assert.Equal(t, uuid, cString(fromGoCeph))
	assert.Len(t, cString(fromGoCeph), 36)
	assert.Equal(t, uuid, cString(uuid), "a binding that already dropped it")
	assert.Equal(t, uuid, cString(uuid+"\x00garbage"), "C reads up to the first NUL")
	assert.Empty(t, cString("\x00"))
	assert.Empty(t, cString(""))
}

// Every read of a pool's mirror UUID goes through poolMirrorUUID: a direct
// call of go-ceph's GetMirrorUUID would bring the NUL back.
func TestNoDirectGetMirrorUUIDCall(t *testing.T) {
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == "rbd_mirror_uuid.go" {
			continue
		}
		src, err := os.ReadFile(name)
		require.NoError(t, err)
		assert.NotContains(t, string(src), "rbd.GetMirrorUUID(", "%s reads the mirror UUID without poolMirrorUUID", name)
	}
}
