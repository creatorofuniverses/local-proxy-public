// Package keys implements the virtual-key model: generation, hashed
// storage, and the CRUD used by the CLI and the hot-path resolver.
//
// The secret half of a key is never stored — only its SHA-256 goes to the
// database. `issue` prints the full key exactly once; after that it is
// unrecoverable.
package keys

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"
)

// alphabet avoids visually similar characters (no 0/o, 1/l, etc.) so a key
// read aloud or transcribed by hand is less error-prone.
const alphabet = "abcdefghijkmnopqrstuvwxyz23456789"

// Key is the record stored for one virtual key. SecretSHA256 is the only
// trace of the secret that ever reaches the database or this struct after
// Generate returns.
type Key struct {
	KeyID        string
	SecretSHA256 []byte
	Project      string
	Providers    []string
	Note         string
	CreatedAt    time.Time
	ExpiresAt    *time.Time
	RevokedAt    *time.Time
	LastUsedAt   *time.Time
}

func randomString(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	out := make([]byte, n)
	for i, b := range buf {
		out[i] = alphabet[int(b)%len(alphabet)]
	}
	return string(out), nil
}

// HashSecret is deliberately a fast hash: the secret is 32 random
// characters drawn from a 33-symbol alphabet, so brute force is not a
// realistic threat, and a slow hash (bcrypt/argon2) would add tens of
// milliseconds to the hot path of every proxied request. Do not "improve"
// this to a slow hash.
func HashSecret(secret string) []byte {
	sum := sha256.Sum256([]byte(secret))
	return sum[:]
}

// Generate creates a new key for project, restricted to providers (nil or
// empty means unrestricted). It returns the full presentable secret
// (lp_<keyid>_<secret>) alongside the Key record that should be persisted —
// note the record only ever holds the secret's hash.
func Generate(project string, providers []string) (string, Key, error) {
	keyid, err := randomString(8)
	if err != nil {
		return "", Key{}, err
	}
	secret, err := randomString(32)
	if err != nil {
		return "", Key{}, err
	}
	k := Key{
		KeyID:        keyid,
		SecretSHA256: HashSecret(secret),
		Project:      project,
		Providers:    providers,
		CreatedAt:    time.Now().UTC(),
	}
	return fmt.Sprintf("lp_%s_%s", keyid, secret), k, nil
}

// Parse splits a presented key into its keyid and secret. It rejects
// anything that does not match the lp_<8 chars>_<32 chars> shape outright
// rather than guessing at a looser format.
func Parse(presented string) (keyid, secret string, ok bool) {
	parts := strings.Split(presented, "_")
	if len(parts) != 3 || parts[0] != "lp" || len(parts[1]) != 8 || len(parts[2]) != 32 {
		return "", "", false
	}
	return parts[1], parts[2], true
}
