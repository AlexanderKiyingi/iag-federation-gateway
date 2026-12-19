package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/iag/federation-gateway/internal/config"
	"github.com/iag/federation-gateway/internal/middleware"
	"github.com/iag/federation-gateway/internal/models"
	"github.com/iag/federation-gateway/internal/platformauth"
	"github.com/iag/federation-gateway/internal/store"
)

func nodeClaimRouter(clientID string, nc platformauth.NodeClaims) *gin.Engine {
	gin.SetMode(gin.TestMode)
	api := apiForBinding()
	r := gin.New()
	r.Use(func(c *gin.Context) {
		middleware.SetClaims(c, serviceClaims(clientID))
		middleware.SetNodeClaims(c, nc)
		c.Next()
	})
	r.POST("/v1/sync/push", api.Push)
	r.GET("/v1/sync/pull", api.Pull)
	r.POST("/v1/sync/ack", api.Ack)
	r.POST("/v1/nodes/register", api.RegisterNode)
	return r
}

// A site-node token is pinned to its node_id, even for a node its own
// principal owns.
func TestNodeClaimPinsEveryNodeCall(t *testing.T) {
	r := nodeClaimRouter("edge-a", platformauth.NodeClaims{NodeID: "DEPOT-1", Site: "KAM-01"})
	calls := append(syncCalls("node-a"), struct{ method, path, body string }{
		http.MethodPost, "/v1/nodes/register", `{"nodeId":"node-a"}`,
	})
	for _, tc := range calls {
		w := do(r, tc.method, tc.path, tc.body)
		if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "DEPOT-1") {
			t.Errorf("%s %s = %d %s, want 403", tc.method, tc.path, w.Code, w.Body)
		}
	}
}

func TestNodeClaimForItsOwnNodePassesTheGate(t *testing.T) {
	gin.SetMode(gin.TestMode)
	api := apiForBinding()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/sync/ack", nil)
	middleware.SetClaims(c, serviceClaims("edge-a"))
	middleware.SetNodeClaims(c, platformauth.NodeClaims{NodeID: "node-a", Site: "KAM-01"})
	if !api.authorizeNode(c, "node-a") {
		t.Fatalf("own node refused: %d %s", w.Code, w.Body)
	}
	// The claim does not replace the binding: node-a's owner is edge-a.
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/sync/ack", nil)
	middleware.SetClaims(c, serviceClaims("edge-b"))
	middleware.SetNodeClaims(c, platformauth.NodeClaims{NodeID: "node-a"})
	if api.authorizeNode(c, "node-a") || w.Code != http.StatusForbidden {
		t.Fatalf("claim for node-a under another principal = %d, want 403", w.Code)
	}
}

func apiForBinding() *API {
	return &API{
		Cfg: config.Config{MaxPushBatch: 10, MaxPullBatch: 10},
		getNode: func(_ context.Context, id string) (models.Node, error) {
			n, ok := testNodes[id]
			if !ok {
				return models.Node{}, store.ErrNotFound
			}
			return n, nil
		},
	}
}
