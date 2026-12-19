package router

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/iag/federation-gateway/internal/config"
	"github.com/iag/federation-gateway/internal/handlers"
	"github.com/iag/federation-gateway/internal/middleware"
	"github.com/iag/federation-gateway/internal/platformauth"
	"github.com/iag/federation-gateway/internal/platformauth/platformauthtest"
)

// A real signed site-node token, through the real middleware and routes: the
// node_id claim pins every node call to that node before any lookup.
func TestSiteNodeTokenCannotActAsAnotherNode(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg := config.Config{ServiceName: "federation-gateway", Audience: "iag.federation-gateway", MaxPushBatch: 10, MaxPullBatch: 10}
	iss := platformauthtest.New(t, cfg.Audience)
	v := platformauth.NewVerifier(iss.JWKSURL, iss.Issuer, cfg.Audience)
	if err := v.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	r := New(Options{Cfg: cfg, API: &handlers.API{Cfg: cfg}, PlatformAuth: middleware.NewPlatformAuth(v)})
	tok := iss.Sign(t, map[string]any{
		"principal_type": "service", "client_id": "site-node-depot-1",
		"node_id": "DEPOT-1", "site": "KAM-01", "permissions": []string{"federation.sync"},
	})

	calls := []struct{ method, path, body string }{
		{http.MethodPost, "/v1/nodes/register", `{"nodeId":"DEPOT-2"}`},
		{http.MethodPost, "/v1/sync/push", `{"nodeId":"DEPOT-2","changes":[{"changeId":"c1","resourceType":"note","resourceId":"r","op":"upsert"}]}`},
		{http.MethodGet, "/v1/sync/pull?nodeId=DEPOT-2", ""},
		{http.MethodPost, "/v1/sync/ack", `{"nodeId":"DEPOT-2","cursor":1}`},
	}
	for _, tc := range calls {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "DEPOT-1") {
			t.Errorf("%s %s as DEPOT-1 = %d %s, want 403 naming the token's node", tc.method, tc.path, w.Code, w.Body)
		}
	}
}
