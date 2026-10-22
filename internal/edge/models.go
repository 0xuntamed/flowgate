package edge

import (
	"net/http"

	"github.com/0xuntamed/flowgate/internal/platform/httpserver"
)

// models serves GET /v1/models: the aliases this tenant may use, never
// backend names (FR-EDG-02, FR-TEN-05).
func (h *Handler) models(w http.ResponseWriter, r *http.Request) {
	rec := recordOf(r)
	type model struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	data := []model{}
	for _, a := range rec.dir.AllowedAliases(rec.tenant) {
		data = append(data, model{ID: a, Object: "model", OwnedBy: "flowgate"})
	}
	httpserver.WriteJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}
