// Package tokens estimates token counts: before the backend reports them
// (FR-TOK-01), and when it never does (FR-EDG-09).
package tokens

import "unicode/utf8"

// MessageOverhead is the tokens a chat template adds around each message.
const MessageOverhead = 4

// DefaultCharsPerTokenMilli is k when an alias sets none: 4.0 characters per
// token, about right for English text on common BPE tokenizers.
const DefaultCharsPerTokenMilli = 4000

// Estimator is a calibrated chars ÷ k rule. k is per model alias, in
// thousandths, and is tuned with the estimation error metric (FR-TOK-05,
// risk R-2).
type Estimator struct{ CharsPerTokenMilli int }

// Text estimates the tokens in s: ⌈characters × 1000 ÷ k⌉.
func (e Estimator) Text(s string) int64 { return e.Chars(int64(utf8.RuneCountInString(s))) }

// Chars estimates the tokens in n characters.
func (e Estimator) Chars(n int64) int64 {
	if n <= 0 {
		return 0
	}
	k := int64(e.CharsPerTokenMilli)
	if k <= 0 {
		k = DefaultCharsPerTokenMilli
	}
	return (n*1000 + k - 1) / k
}

// Prompt estimates the prompt tokens of a chat request from its messages'
// text.
func (e Estimator) Prompt(messages []string) int64 {
	var n int64
	for _, m := range messages {
		n += MessageOverhead + e.Text(m)
	}
	return n
}

// RelativeError is (estimate − actual) ÷ actual, the estimation error metric.
// It is undefined when actual is not positive.
func RelativeError(estimate, actual int64) (float64, bool) {
	if actual <= 0 {
		return 0, false
	}
	return float64(estimate-actual) / float64(actual), true
}
