package edge

import (
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// T1-09: GET /v1/models lists the aliases in the OpenAI list format.
func TestModels(t *testing.T) {
	g := startGateway(t, "http://127.0.0.1:1", func(_ *Config, _ *string, aliases *[]string) {
		*aliases = []string{"chat-small=model-v1", "chat-large=model-v1"}
	})
	resp, err := http.Get(g.url + "/v1/models")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.NotEmpty(t, resp.Header.Get("X-Flowgate-Request-Id"))

	body := must(io.ReadAll(resp.Body))
	assert.Equal(t, "list", gjson.GetBytes(body, "object").Str)
	var ids []string
	for _, m := range gjson.GetBytes(body, "data").Array() {
		assert.Equal(t, "model", m.Get("object").Str)
		ids = append(ids, m.Get("id").Str)
	}
	assert.Equal(t, []string{"chat-large", "chat-small"}, ids, "aliases, sorted; never backend names")
}
