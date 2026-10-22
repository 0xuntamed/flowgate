package edge

import (
	"bufio"
	"bytes"
	"errors"
	"io"
)

var errEventTooLarge = errors.New("SSE event larger than the limit")

var doneMarker = []byte("[DONE]")

// event is one server-sent event.
type event struct {
	raw     []byte // every byte of the event, up to and including the blank line that ends it
	data    []byte // the values of its data lines, joined with \n
	hasData bool
	done    bool // the data is [DONE]
}

// eventReader splits an SSE stream into events without changing their bytes,
// holding at most one event in memory (spec 16.2).
type eventReader struct {
	br   *bufio.Reader
	max  int
	raw  []byte
	data []byte
}

func newEventReader(r io.Reader, max int) *eventReader {
	return &eventReader{br: bufio.NewReaderSize(r, 32<<10), max: max}
}

// next returns the next event. Its slices are valid until the next call. A
// stream that ends between events returns io.EOF; one that ends inside an
// event returns io.ErrUnexpectedEOF.
func (er *eventReader) next() (event, error) {
	er.raw, er.data = er.raw[:0], er.data[:0]
	var ev event
	for {
		empty := len(er.raw) == 0
		line, err := er.readLine()
		if err != nil {
			if errors.Is(err, io.EOF) && !empty {
				err = io.ErrUnexpectedEOF
			}
			return event{}, err
		}
		content := bytes.TrimRight(line, "\r\n")
		if len(content) == 0 {
			if empty {
				er.raw = er.raw[:0] // a stray blank line between events
				continue
			}
			ev.raw, ev.data = er.raw, er.data
			ev.done = ev.hasData && bytes.Equal(er.data, doneMarker)
			return ev, nil
		}
		if v, ok := bytes.CutPrefix(content, []byte("data:")); ok {
			if ev.hasData {
				er.data = append(er.data, '\n')
			}
			er.data = append(er.data, bytes.TrimPrefix(v, []byte(" "))...)
			ev.hasData = true
		}
	}
}

// readLine appends the next line, with its line ending, to er.raw and returns
// it.
func (er *eventReader) readLine() ([]byte, error) {
	start := len(er.raw)
	for {
		chunk, err := er.br.ReadSlice('\n')
		if len(er.raw)+len(chunk) > er.max {
			return nil, errEventTooLarge
		}
		er.raw = append(er.raw, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err == nil || (errors.Is(err, io.EOF) && len(er.raw) > start) {
			if err != nil {
				return er.raw[start:], io.ErrUnexpectedEOF
			}
			return er.raw[start:], nil
		}
		return nil, err
	}
}
