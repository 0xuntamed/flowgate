// Package tenant holds tenants, their API keys, model aliases and prices:
// the Postgres store the admin API writes to, and the in-memory directory
// the data plane reads on every request.
package tenant

import (
	"crypto/rand"
	"crypto/sha256"
	"strings"
)

// Tenant keys look like fg_<id>_<secret>: an 8-character ID that is safe to
// show, and a 43-character secret. Both are base62. The secret carries 256
// bits of randomness, so a fast hash (SHA-256) is enough to store it: there
// is nothing to brute-force, and every request verifies a key (FR-EDG-04).
const (
	keyPrefix    = "fg_"
	keyIDLen     = 8
	keySecretLen = 43
	keyLen       = len(keyPrefix) + keyIDLen + 1 + keySecretLen
)

// NewKey returns a new key, its display prefix and its hash.
func NewKey() (key, prefix string, hash [32]byte) {
	id, secret := randomBase62(keyIDLen), randomBase62(keySecretLen)
	prefix = keyPrefix + id
	key = prefix + "_" + secret
	return key, prefix, HashKey(key)
}

// HashKey is how keys are stored and looked up.
func HashKey(key string) [32]byte { return sha256.Sum256([]byte(key)) }

// Prefix returns the display prefix of a well-formed key. Logs carry at most
// this, never the key.
func Prefix(key string) (string, bool) {
	if len(key) != keyLen || !strings.HasPrefix(key, keyPrefix) || key[len(keyPrefix)+keyIDLen] != '_' {
		return "", false
	}
	for _, c := range key[len(keyPrefix):] {
		if c != '_' && !isBase62(c) {
			return "", false
		}
	}
	return key[:len(keyPrefix)+keyIDLen], true
}

// NewAdminKey returns a new admin key, fga_ followed by 43 base62 characters.
// The gateway is configured with its SHA-256 only (FR-CFG-05).
func NewAdminKey() string { return "fga_" + randomBase62(keySecretLen) }

const base62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

func isBase62(c rune) bool { return strings.ContainsRune(base62, c) }

// randomBase62 draws n characters without modulo bias: bytes of 248 and above
// (4 × 62) are thrown away.
func randomBase62(n int) string {
	out := make([]byte, 0, n)
	buf := make([]byte, 64)
	for len(out) < n {
		_, _ = rand.Read(buf) // crypto/rand.Read never fails
		for _, b := range buf {
			if b < 248 && len(out) < n {
				out = append(out, base62[b%62])
			}
		}
	}
	return string(out)
}
