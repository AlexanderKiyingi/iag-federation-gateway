package handlers

import (
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/iag/federation-gateway/internal/config"
)

// A PUT that does not say what the scope is must not be read as "clear the
// scope": that would silently cut a site off. Clearing takes an explicit [].
func TestSetNodeScopeNeedsAnExplicitList(t *testing.T) {
	gin.SetMode(gin.TestMode)
	api := &API{Cfg: config.Config{}}
	r := gin.New()
	r.PUT("/v1/nodes/:nodeId/scope", api.SetNodeScope)
	for _, body := range []string{`{}`, `{"scope":null}`, `not json`} {
		if w := do(r, http.MethodPut, "/v1/nodes/node-a/scope", body); w.Code != http.StatusBadRequest {
			t.Errorf("body %s: status %d, want 400", body, w.Code)
		}
	}
}

// The seq endpoint refuses a body that does not state the seq, and a
// negative one, before touching the store.
func TestSetNodeSeqValidatesBody(t *testing.T) {
	gin.SetMode(gin.TestMode)
	api := &API{Cfg: config.Config{}}
	r := gin.New()
	r.PUT("/v1/nodes/:nodeId/seq", api.SetNodeSeq)
	for _, body := range []string{`{}`, `{"lastPushSeq":null}`, `{"lastPushSeq":-1}`, `{"lastPushSeq":"7"}`, `not json`} {
		if w := do(r, http.MethodPut, "/v1/nodes/node-a/seq", body); w.Code != http.StatusBadRequest {
			t.Errorf("body %s: status %d, want 400", body, w.Code)
		}
	}
}
