package tokens

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// T2-12: the calibrated chars ÷ k estimator.
func TestText(t *testing.T) {
	def := Estimator{}
	assert.Equal(t, int64(0), def.Text(""))
	assert.Equal(t, int64(1), def.Text("abcd"))
	assert.Equal(t, int64(2), def.Text("abcde"), "rounds up")
	assert.Equal(t, int64(1), def.Text("日本語!"), "counts characters, not bytes")

	dense := Estimator{CharsPerTokenMilli: 2500}
	assert.Equal(t, int64(4), dense.Text("abcdefghij"), "k = 2.5")
	assert.Equal(t, int64(0), dense.Chars(-3))
}

func TestPrompt(t *testing.T) {
	e := Estimator{CharsPerTokenMilli: 4000}
	assert.Equal(t, int64(0), e.Prompt(nil))
	assert.Equal(t, int64(4+3), e.Prompt([]string{"hello world"}))
	assert.Equal(t, int64((4+3)+4), e.Prompt([]string{"hello world", ""}), "an empty message still costs the overhead")
}

func TestRelativeError(t *testing.T) {
	r, ok := RelativeError(110, 100)
	assert.True(t, ok)
	assert.InDelta(t, 0.1, r, 1e-12)
	r, _ = RelativeError(50, 100)
	assert.InDelta(t, -0.5, r, 1e-12)
	_, ok = RelativeError(5, 0)
	assert.False(t, ok)
}
