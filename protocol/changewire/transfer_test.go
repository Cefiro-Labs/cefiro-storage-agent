package changewire

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"os"
	"testing"
)

func TestInvalidTransferRemovesStaging(t *testing.T) {
	a := &Assembler{}
	f := &v1.ChangeSet{Fragment: &v1.ChangeFragment{TransferId: "id", Index: 0, Count: 2, TotalBytes: 2, Sha256: make([]byte, 32), Payload: []byte("x")}}
	if _, err := a.Accept(f); err != nil {
		t.Fatal(err)
	}
	path := a.file.Name()
	if _, err := a.Accept(f); err == nil {
		t.Fatal("duplicate fragment accepted")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("staging leaked")
	}
}
func TestUnfinishedTransferIsRemovedOnDisconnect(t *testing.T) {
	a := &Assembler{}
	_, err := a.Accept(&v1.ChangeSet{Fragment: &v1.ChangeFragment{TransferId: "id", Count: 2, TotalBytes: 2, Sha256: make([]byte, 32), Payload: []byte("x")}})
	if err != nil {
		t.Fatal(err)
	}
	path := a.file.Name()
	a.Close()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("staging leaked")
	}
}
