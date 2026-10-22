package edge

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func readAll(t *testing.T, stream string, max int) ([]event, error) {
	t.Helper()
	er := newEventReader(strings.NewReader(stream), max)
	var evs []event
	for {
		ev, err := er.next()
		if err != nil {
			return evs, err
		}
		ev.raw, ev.data = append([]byte(nil), ev.raw...), append([]byte(nil), ev.data...)
		evs = append(evs, ev)
	}
}

func TestEventReader(t *testing.T) {
	stream := ": keep-alive\n\n" +
		"data: {\"a\":1}\n\n" +
		"\n" + // a stray blank line
		"event: message\r\ndata: line one\r\ndata:line two\r\n\r\n" +
		"data: [DONE]\n\n"
	evs, err := readAll(t, stream, 1<<10)
	assert.ErrorIs(t, err, io.EOF)
	require.Len(t, evs, 4)

	assert.False(t, evs[0].hasData, "a comment-only event")
	assert.Equal(t, ": keep-alive\n\n", string(evs[0].raw))
	assert.Equal(t, `{"a":1}`, string(evs[1].data))
	assert.Equal(t, "data: {\"a\":1}\n\n", string(evs[1].raw))
	assert.Equal(t, "line one\nline two", string(evs[2].data), "data lines join with \\n")
	assert.Equal(t, "event: message\r\ndata: line one\r\ndata:line two\r\n\r\n", string(evs[2].raw), "bytes are kept, CRLF included")
	assert.True(t, evs[3].done)
}

func TestEventReaderBrokenStreams(t *testing.T) {
	_, err := readAll(t, "data: {\"a\":1}\n\ndata: {\"b\"", 1<<10)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF, "ends inside an event")

	_, err = readAll(t, "data: {\"a\":1}\n", 1<<10)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF, "ends before the blank line")

	_, err = readAll(t, "data: "+strings.Repeat("x", 100<<10)+"\n\n", 64<<10)
	assert.ErrorIs(t, err, errEventTooLarge, "a long line over the limit")

	_, err = readAll(t, strings.Repeat("data: x\n", 100)+"\n", 256)
	assert.ErrorIs(t, err, errEventTooLarge, "many short lines over the limit")
}
