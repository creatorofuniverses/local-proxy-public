package keys

import (
	"strings"
	"testing"
)

func TestGenerateProducesParseableKeyAndStoresOnlyHash(t *testing.T) {
	full, k, err := Generate("evolution", []string{"openrouter"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if !strings.HasPrefix(full, "lp_") || strings.Count(full, "_") != 2 {
		t.Fatalf("full key %q must look like lp_<keyid>_<secret>", full)
	}
	keyid, secret, ok := Parse(full)
	if !ok || keyid != k.KeyID {
		t.Fatalf("Parse(%q) = %q,%v", full, keyid, ok)
	}
	if len(keyid) != 8 {
		t.Errorf("keyid length = %d, want 8", len(keyid))
	}
	if len(secret) != 32 {
		t.Errorf("secret length = %d, want 32", len(secret))
	}
	if strings.Contains(string(k.SecretSHA256), secret) {
		t.Error("stored material must be a hash, never the secret itself")
	}
	if !equalHash(k.SecretSHA256, HashSecret(secret)) {
		t.Error("HashSecret must reproduce the stored hash")
	}
}

func TestGenerateIsUnique(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 200; i++ {
		_, k, err := Generate("p", nil)
		if err != nil {
			t.Fatal(err)
		}
		if seen[k.KeyID] {
			t.Fatalf("duplicate keyid %q", k.KeyID)
		}
		seen[k.KeyID] = true
	}
}

func TestParseRejectsMalformed(t *testing.T) {
	for _, bad := range []string{"", "lp_", "lp_abc", "sk-openai-style", "lp_a_b_c"} {
		if _, _, ok := Parse(bad); ok {
			t.Errorf("Parse(%q) accepted a malformed key", bad)
		}
	}
}

func equalHash(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
