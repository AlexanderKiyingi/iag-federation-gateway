package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"

	"github.com/iag/federation-gateway/internal/config"
	"github.com/iag/federation-gateway/internal/middleware"
	"github.com/iag/federation-gateway/internal/models"
	"github.com/iag/federation-gateway/internal/platformauth"
	"github.com/iag/federation-gateway/internal/store"
)

// These tests pin the rule that nodeId in a sync request is a claim, not an
// identity: the caller may only push, pull or ack as a node bound to its own
// principal. They stop before the store is touched, so no database is needed.

var testNodes = map[string]models.Node{
	"node-a": {NodeID: "node-a", Status: models.NodeActive, OwnerPrincipal: "client:edge-a"},
	"legacy": {NodeID: "legacy", Status: models.NodeActive, OwnerPrincipal: ""},
}

func bindingRouter(claims *platformauth.Claims) *gin.Engine {
	gin.SetMode(gin.TestMode)
	api := &API{
		Cfg: config.Config{MaxPushBatch: 10, MaxPullBatch: 10},
		getNode: func(_ context.Context, id string) (models.Node, error) {
			n, ok := testNodes[id]
			if !ok {
				return models.Node{}, store.ErrNotFound
			}
			return n, nil
		},
	}
	r := gin.New()
	r.Use(func(c *gin.Context) {
		if claims != nil {
			middleware.SetClaims(c, claims)
		}
		c.Next()
	})
	r.POST("/v1/sync/push", api.Push)
	r.GET("/v1/sync/pull", api.Pull)
	r.POST("/v1/sync/ack", api.Ack)
	r.POST("/v1/nodes/register", api.RegisterNode)
	return r
}

func serviceClaims(clientID string) *platformauth.Claims {
	return &platformauth.Claims{
		PrincipalType: "service",
		ClientID:      clientID,
		Permissions:   []string{models.PermSync},
	}
}

const pushBody = `{"nodeId":"%s","changes":[{"changeId":"c1","resourceType":"t","resourceId":"r1","op":"upsert"}]}`

func do(r *gin.Engine, method, path, body string) *httptest.ResponseRecorder {
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, path, nil)
	} else {
		req = httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func syncCalls(nodeID string) []struct{ method, path, body string } {
	return []struct{ method, path, body string }{
		{http.MethodPost, "/v1/sync/push", strings.Replace(pushBody, "%s", nodeID, 1)},
		{http.MethodGet, "/v1/sync/pull?cursor=0&nodeId=" + nodeID, ""},
		{http.MethodPost, "/v1/sync/ack", `{"nodeId":"` + nodeID + `","cursor":1}`},
	}
}

// The bug this guards against: a token with federation.sync naming a node that
// belongs to someone else.
func TestSyncAsAnotherPrincipalsNodeIsForbidden(t *testing.T) {
	r := bindingRouter(serviceClaims("edge-b"))
	for _, tc := range syncCalls("node-a") {
		w := do(r, tc.method, tc.path, tc.body)
		if w.Code != http.StatusForbidden {
			t.Errorf("%s %s as edge-b on node-a = %d, want 403 (%s)", tc.method, tc.path, w.Code, w.Body)
		}
	}
}

// Elevated flags are not an identity: staff/superuser must not act as a node
// they do not own either.
func TestSuperuserCannotSyncAsAnotherNode(t *testing.T) {
	claims := serviceClaims("ops")
	claims.IsSuperuser, claims.IsStaff = true, true
	claims.Permissions = []string{"*"}
	r := bindingRouter(claims)
	for _, tc := range syncCalls("node-a") {
		if w := do(r, tc.method, tc.path, tc.body); w.Code != http.StatusForbidden {
			t.Errorf("%s %s as superuser = %d, want 403", tc.method, tc.path, w.Code)
		}
	}
}

// A user token whose subject equals the owning client id must not match: the
// two namespaces are kept apart.
func TestUserSubjectDoesNotMatchClientBinding(t *testing.T) {
	claims := &platformauth.Claims{PrincipalType: "user"}
	claims.RegisteredClaims = jwt.RegisteredClaims{Subject: "edge-a"}
	r := bindingRouter(claims)
	for _, tc := range syncCalls("node-a") {
		if w := do(r, tc.method, tc.path, tc.body); w.Code != http.StatusForbidden {
			t.Errorf("%s %s as sub:edge-a = %d, want 403", tc.method, tc.path, w.Code)
		}
	}
}

// Rows from before binding existed have no owner and must be re-registered
// before anyone can sync as them.
func TestSyncAsUnboundNodeIsForbidden(t *testing.T) {
	r := bindingRouter(serviceClaims("edge-a"))
	for _, tc := range syncCalls("legacy") {
		w := do(r, tc.method, tc.path, tc.body)
		if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "register") {
			t.Errorf("%s %s on unbound node = %d %s, want 403 telling it to register", tc.method, tc.path, w.Code, w.Body)
		}
	}
}

func TestSyncAsUnknownNodeIsNotFound(t *testing.T) {
	r := bindingRouter(serviceClaims("edge-a"))
	for _, tc := range syncCalls("node-zzz") {
		if w := do(r, tc.method, tc.path, tc.body); w.Code != http.StatusNotFound {
			t.Errorf("%s %s on unknown node = %d, want 404", tc.method, tc.path, w.Code)
		}
	}
}

// A verified token that names no subject and no client id has nothing to bind
// a node to, so every node-scoped call is refused - registration included.
func TestTokenWithoutIdentityIsForbidden(t *testing.T) {
	r := bindingRouter(&platformauth.Claims{Permissions: []string{models.PermSync}})
	calls := append(syncCalls("node-a"), struct{ method, path, body string }{
		http.MethodPost, "/v1/nodes/register", `{"nodeId":"node-new"}`,
	})
	for _, tc := range calls {
		if w := do(r, tc.method, tc.path, tc.body); w.Code != http.StatusForbidden {
			t.Errorf("%s %s without identity = %d, want 403", tc.method, tc.path, w.Code)
		}
	}
}

// Pull used to accept a missing nodeId and return every node's writes; it now
// has to name the caller's node.
func TestPullRequiresNodeID(t *testing.T) {
	r := bindingRouter(serviceClaims("edge-a"))
	if w := do(r, http.MethodGet, "/v1/sync/pull?cursor=0", ""); w.Code != http.StatusBadRequest {
		t.Fatalf("pull without nodeId = %d, want 400", w.Code)
	}
}

func TestPrincipalID(t *testing.T) {
	gin.SetMode(gin.TestMode)
	sub := func(c *platformauth.Claims, s string) *platformauth.Claims {
		c.RegisteredClaims = jwt.RegisteredClaims{Subject: s}
		return c
	}
	cases := []struct {
		name   string
		claims *platformauth.Claims
		want   string
	}{
		{"none", nil, ""},
		{"service with client id", sub(&platformauth.Claims{PrincipalType: "service", ClientID: "edge-a"}, "x"), "client:edge-a"},
		{"user subject", sub(&platformauth.Claims{PrincipalType: "user", ClientID: "frontend"}, "u-1"), "sub:u-1"},
		{"client id only", &platformauth.Claims{ClientID: "edge-a"}, "client:edge-a"},
		{"empty", &platformauth.Claims{Name: "Display Name", Email: "a@b"}, ""},
	}
	for _, tc := range cases {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		if tc.claims != nil {
			middleware.SetClaims(c, tc.claims)
		}
		if got := middleware.PrincipalID(c); got != tc.want {
			t.Errorf("%s: PrincipalID = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestCheckOwner(t *testing.T) {
	bound := models.Node{OwnerPrincipal: "client:edge-a"}
	if err := store.CheckOwner(bound, "client:edge-a"); err != nil {
		t.Errorf("owner rejected: %v", err)
	}
	if err := store.CheckOwner(bound, "client:edge-b"); err != store.ErrNodeOwnedByOther {
		t.Errorf("other principal: %v, want ErrNodeOwnedByOther", err)
	}
	if err := store.CheckOwner(bound, ""); err != store.ErrNodeOwnedByOther {
		t.Errorf("empty principal: %v, want ErrNodeOwnedByOther", err)
	}
	if err := store.CheckOwner(models.Node{}, ""); err != store.ErrNodeUnbound {
		t.Errorf("unbound node, empty principal: %v, want ErrNodeUnbound", err)
	}
}

// The owner itself gets through the gate (the store calls past it are covered
// by the database tests).
func TestOwnerPassesNodeGate(t *testing.T) {
	gin.SetMode(gin.TestMode)
	api := &API{getNode: func(_ context.Context, id string) (models.Node, error) { return testNodes[id], nil }}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/sync/ack", nil)
	middleware.SetClaims(c, serviceClaims("edge-a"))
	if !api.authorizeNode(c, "node-a") {
		t.Fatalf("owner refused: %d %s", w.Code, w.Body)
	}
}
