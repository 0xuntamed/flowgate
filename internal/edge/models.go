package edge

import (
	"net/http"

	"github.com/0xuntamed/flowgate/internal/platform/httpserver"
)

// models serves GET /v1/models: the aliases, never backend names (FR-EDG-02).
// Every alias is listed until Phase 2 adds per-tenant allow-lists.
func (h *Handler) models(w http.ResponseWriter, _ *http.Request) {
	type model struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	data := []model{}
	for _, a := range h.backends.Aliases() {
		data = append(data, model{ID: a, Object: "model", OwnedBy: "flowgate"})
	}
	httpserver.WriteJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}
