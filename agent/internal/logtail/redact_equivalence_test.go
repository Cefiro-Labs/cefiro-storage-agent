package logtail

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func bruteForceApply(patterns []pattern, line string) string {
	for _, p := range patterns {
		line = p.re.ReplaceAllString(line, p.with)
	}
	return line
}

func TestRedactPrefilterMatchesBruteForceRegexes(t *testing.T) {
	cases := []string{
		"osd.3 pg_epoch: 1203 pg[2.1f] omap_setkeys key=osd_pool_default_size",
		"key=123456789012345",  // 15 base64 chars -> not matched
		"key=1234567890123456", // 16 base64 chars -> matched
		`key="1234567890123456"`,
		`KEY : 'AbCdEf0123456789+/=='`,
		"omap_setkeys key=short_val other_key=AbCdEf0123456789+/==",
		"osd_key = AQBkA2Vm1B2xKhAAm2Lw0oK6v8q7tZq3wQ9Yxw==",
		"api_key=abcdef123456",
		"API-KEY: secret1234",
		"ACCESS.KEY=abcd1234",
		"private_key = 'my private value'",
		"authkey=myauthvalue",
		"--api-key secretval",
		"PASSWORD=hunter2",
		"Passwd: hunter2",
		"passphrase=myphrase",
		"client_secret=s3cr3tvalue",
		"token=tok123456",
		"Authorization: Basic dXNlcjpodW50ZXIy",
		"PROXY-AUTHORIZATION: AWS AKID:signature1234",
		"Bearer abcdefgh12345678",
		"Basic dXNlcjpodW50ZXIy",
		"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZ2VudCJ9.c2lnbmF0dXJl",
		"https://admin:pa55word@rgw.local/bucket",
		"GET /o?X-Amz-Signature=5d672d79c15b1316 HTTP/1.1",
		"GET /o?sig=da39a3ee5e6b HTTP/1.1",
		"s3 auth: signature mismatch, SignedHeaders=host",
		// Non-ASCII UTF-8 including Kelvin sign U+212A (folds to 'k' in strings.ToLower)
		"café \u212aey=AbCdEf0123456789+/== done",
		"héllo password=mysecretvalue 🚀",
		"日本語 key=osd_pool_default_size",
	}
	for _, line := range cases {
		require.Equal(t, bruteForceApply(credentialPatterns, line), RedactCredentials(line), "RedactCredentials mismatch for %q", line)
		require.Equal(t, bruteForceApply(cutTailPatterns, line), redactCutTail(line), "redactCutTail mismatch for %q", line)
	}
}

func FuzzRedactPrefilterMatchesBruteForce(f *testing.F) {
	for _, seed := range []string{
		"omap_setkeys key=osd_pool_default_size",
		"key=AbCdEf0123456789+/==",
		"api_key=12345678",
		"acceſs_key=abcdefgh",
		"key=123456789012345ſ",
		"Authorization: Basic dXNlcjpwYXNz",
		"https://u:p@host/path",
		"GET /?Signature=abcdef1234",
		"café \u212aey=AbCdEf0123456789",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, line string) {
		require.Equal(t, bruteForceApply(credentialPatterns, line), RedactCredentials(line))
		require.Equal(t, bruteForceApply(cutTailPatterns, line), redactCutTail(line))
	})
}
