package edge

import (
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// T1-09 and T2-05: GET /v1/models lists the aliases the tenant may use, in
// the OpenAI list format.
func TestModels(t *testing.T) {
	g := startGateway(t, "http://127.0.0.1:1")
	list := func(key string) []string {
		resp := get(t, g.url+"/v1/models", key)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		assert.NotEmpty(t, resp.Header.Get("X-Flowgate-Request-Id"))
		body := must(io.ReadAll(resp.Body))
		assert.Equal(t, "list", gjson.GetBytes(body, "object").Str)
		var ids []string
		for _, m := range gjson.GetBytes(body, "data").Array() {
			assert.Equal(t, "model", m.Get("object").Str)
			ids = append(ids, m.Get("id").Str)
		}
		return ids
	}
	assert.Equal(t, []string{"chat-large", "chat-small"}, list(keyA), "every alias, sorted; never backend names")
	assert.Equal(t, []string{"chat-small"}, list(keyB), "only the allow-listed alias")
	assert.Equal(t, http.StatusUnauthorized, get(t, g.url+"/v1/models", "").StatusCode)
}
