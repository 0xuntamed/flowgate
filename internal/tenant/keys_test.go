package tenant

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// T2-01: key format, prefix and hash.
func TestNewKey(t *testing.T) {
	key, prefix, hash := NewKey()
	assert.Len(t, key, keyLen)
	assert.True(t, strings.HasPrefix(key, prefix+"_"))
	assert.Regexp(t, `^fg_[0-9A-Za-z]{8}_[0-9A-Za-z]{43}$`, key)
	assert.Equal(t, HashKey(key), hash)

	got, ok := Prefix(key)
	require.True(t, ok)
	assert.Equal(t, prefix, got)

	seen := map[string]bool{}
	for range 1000 {
		k, _, _ := NewKey()
		require.False(t, seen[k], "keys are unique")
		seen[k] = true
	}
}

func TestPrefixRejectsMalformedKeys(t *testing.T) {
	key, _, _ := NewKey()
	for _, bad := range []string{
		"", "sk-abc", key[:len(key)-1], key + "x",
		"fx" + key[2:],            // wrong prefix
		key[:11] + "-" + key[12:], // wrong separator
		key[:20] + "!" + key[21:], // not base62
		"Bearer " + key,           // header, not key
	} {
		_, ok := Prefix(bad)
		assert.False(t, ok, "%q", bad)
	}
}

func TestNewAdminKey(t *testing.T) {
	assert.Regexp(t, `^fga_[0-9A-Za-z]{43}$`, NewAdminKey())
	assert.NotEqual(t, NewAdminKey(), NewAdminKey())
}
