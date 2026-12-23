package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

func inspectCephxKeys(ctx context.Context, client CephAdminClient, _ map[string]any) (string, error) {
	keys, _, err := client.MonCommand(ctx, []byte(`{"prefix":"auth dump-keys","format":"json"}`))
	if err != nil {
		return "", cephxQueryError("ceph key inventory (auth dump-keys)", err)
	}
	health, _, err := client.MonCommand(ctx, []byte(`{"prefix":"health","detail":"detail","format":"json"}`))
	if err != nil {
		return "", cephxQueryError("ceph health verification", err)
	}
	inventory, err := parseCephxInventory(keys, health)
	if err != nil {
		return "", err
	}
	out, err := json.Marshal(inventory)
	return string(out), err
}

// cephxQueryError says why a cephx_inspect query failed from the error code
// alone. The native error text and any reply body are never repeated: they can
// carry key material.
func cephxQueryError(what string, err error) error {
	code, coded := cephcontract.ErrorCode(err)
	switch {
	case errors.Is(err, context.DeadlineExceeded) || cephcontract.HasErrno(err, cephcontract.ErrnoETIMEDOUT):
		return fmt.Errorf("%s timed out before the Ceph monitors replied; try again once they respond", what)
	case errors.Is(err, context.Canceled):
		// The caller went away (agent shutdown): the monitors did not time out.
		return fmt.Errorf("%s was cancelled before the Ceph monitors replied", what)
	case cephcontract.HasErrno(err, cephcontract.ErrnoENOENT) || cephcontract.HasErrno(err, cephcontract.ErrnoEINVAL):
		return fmt.Errorf("%s is unavailable: this Ceph release does not support it (code %d)", what, code)
	case cephcontract.HasErrno(err, cephcontract.ErrnoEACCES) || cephcontract.HasErrno(err, cephcontract.ErrnoEPERM):
		return cephcontract.Answered(fmt.Errorf("%s was refused: the agent's cephx user lacks the capability for it (code %d)", what, code))
	case coded:
		return fmt.Errorf("%s failed (code %d)", what, code)
	default:
		return fmt.Errorf("%s failed", what)
	}
}
