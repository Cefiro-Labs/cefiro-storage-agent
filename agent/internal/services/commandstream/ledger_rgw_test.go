package commandstream

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

const ledgerCanary = "CANARY-SECRET-LEDGER"

func rgwResult(id, output string) *v1.CommandResult {
	return &v1.CommandResult{CommandId: id, Payload: &v1.CommandResult_CephAdminCommandResponse{CephAdminCommandResponse: &v1.CephAdminCommandResponse{JsonOutput: output}}}
}

// TestLedgerReplaysRGWResultsWithoutTheSecret: criterion 21. The first delivery
// carries the secret; a duplicate delivery of the same command ID is answered
// the outcome, with the secret removed and secret_withheld set.
func TestLedgerReplaysRGWResultsWithoutTheSecret(t *testing.T) {
	out := `{"user":{"user_id":"alice","keys":[{"user":"alice","access_key":"AK"}]},"secret":{"kind":"s3","user":"alice","access_key":"AK","secret_key":"` + ledgerCanary + `"}}`
	cmd := cephOperation("rgw_key_create", 0)
	cmd.Id = "rgw-1"
	ledger := &commandLedger{}
	runs := 0
	exec := func() *v1.CommandResult { runs++; return rgwResult("rgw-1", out) }

	first := ledger.run(context.Background(), cmd, func() {}, exec)
	assert.Contains(t, first.GetCephAdminCommandResponse().GetJsonOutput(), ledgerCanary, "the first delivery's answer carries the secret")

	replay := ledger.run(context.Background(), cmd, func() {}, exec)
	require.Equal(t, 1, runs, "the duplicate did not run again")
	replayed := replay.GetCephAdminCommandResponse().GetJsonOutput()
	assert.NotContains(t, replayed, ledgerCanary)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(replayed), &doc))
	assert.NotContains(t, doc, "secret")
	assert.JSONEq(t, "true", string(doc["secret_withheld"]))
	assert.Contains(t, replayed, `"user_id":"alice"`, "the outcome is kept")

	// The ledger's own copy never held it.
	assert.NotContains(t, ledger.entries["rgw-1"].result.GetCephAdminCommandResponse().GetJsonOutput(), ledgerCanary)

	// A result that does not parse loses its output; a RADOS result is kept whole.
	bad := cephOperation("rgw_key_create", 0)
	bad.Id = "rgw-2"
	replayBad := &commandLedger{}
	replayBad.run(context.Background(), bad, func() {}, func() *v1.CommandResult { return rgwResult("rgw-2", "not json "+ledgerCanary) })
	got := replayBad.run(context.Background(), bad, func() {}, func() *v1.CommandResult { return nil })
	assert.Empty(t, got.GetCephAdminCommandResponse().GetJsonOutput())

	rados := cephOperation("osd_out", 0)
	rados.Id = "rados-1"
	radosLedger := &commandLedger{}
	radosLedger.run(context.Background(), rados, func() {}, func() *v1.CommandResult { return rgwResult("rados-1", "plain text output") })
	got = radosLedger.run(context.Background(), rados, func() {}, func() *v1.CommandResult { return nil })
	assert.Equal(t, "plain text output", got.GetCephAdminCommandResponse().GetJsonOutput())
}
