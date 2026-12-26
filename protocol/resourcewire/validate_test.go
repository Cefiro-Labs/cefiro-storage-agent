package resourcewire

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Validate answers what Decode answers, with the same error.
func FuzzValidateRefusesWhatDecodeRefuses(f *testing.F) {
	for _, seed := range []string{``, `{}`, `[]`, `1`, `"x"`, `{"a":1e999}`, `{"a":1}{}`, `{"a":1} x`, `{"a":1}]`, "{}\n ", "\ufeff{}",
		`{"a":"\u0000"}`, "{\"a\":\"\xff\"}", `{"a":1,"a":2}`, `{"a":01}`, `nul`,
		strings.Repeat("[", 9999) + strings.Repeat("]", 9999), strings.Repeat("[", 10001) + strings.Repeat("]", 10001)} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		_, want := Decode(raw)
		got := Validate(raw)
		if want == nil {
			require.NoError(t, got)
			return
		}
		require.EqualError(t, got, want.Error())
	})
}
