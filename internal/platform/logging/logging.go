// Package logging sets up structured logs with log/slog.
//
// Request and response bodies are never logged (NFR-10). Callers add a
// component attribute: log.With("component", "mockbackend").
package logging

import (
	"fmt"
	"io"
	"log/slog"
)

// Settings are the log options every binary shares.
type Settings struct {
	Level  string `env:"LOG_LEVEL" default:"info" usage:"debug, info, warn or error"`
	Format string `env:"LOG_FORMAT" default:"json" usage:"json or text"`
}

// Validate reports a bad level or format.
func (s Settings) Validate() error {
	_, err := s.New(io.Discard)
	return err
}

// New returns a logger that writes to w.
func (s Settings) New(w io.Writer) (*slog.Logger, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(s.Level)); err != nil {
		return nil, fmt.Errorf("log level %q: want debug, info, warn or error", s.Level)
	}
	opts := &slog.HandlerOptions{Level: level}
	switch s.Format {
	case "json":
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	case "text":
		return slog.New(slog.NewTextHandler(w, opts)), nil
	}
	return nil, fmt.Errorf("log format %q: want json or text", s.Format)
}
