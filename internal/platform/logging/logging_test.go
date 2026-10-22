package logging

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJSONHasRequiredFields(t *testing.T) {
	var buf bytes.Buffer
	log, err := Settings{Level: "info", Format: "json"}.New(&buf)
	require.NoError(t, err)

	log.With("component", "test").Info("started", "port", 8080)
	log.Debug("hidden")

	var line map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &line), "exactly one JSON line: %s", buf.String())
	for _, key := range []string{"time", "level", "msg", "component"} {
		assert.Contains(t, line, key)
	}
	assert.Equal(t, "INFO", line["level"])
	assert.Equal(t, "test", line["component"])
}

func TestValidate(t *testing.T) {
	assert.NoError(t, Settings{Level: "WARN", Format: "text"}.Validate())
	assert.ErrorContains(t, Settings{Level: "loud", Format: "json"}.Validate(), "log level")
	assert.ErrorContains(t, Settings{Level: "info", Format: "xml"}.Validate(), "log format")
}
