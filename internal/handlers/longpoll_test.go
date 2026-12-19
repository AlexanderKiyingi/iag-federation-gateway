package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestPullRejectsABadWait(t *testing.T) {
	r := bindingRouter(serviceClaims("edge-a"))
	for _, q := range []string{"wait=-1", "wait=abc", "wait=1.5"} {
		w := do(r, http.MethodGet, "/v1/sync/pull?nodeId=node-a&"+q, "")
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", q, w.Code)
		}
	}
}

func TestParseWaitClampsToTheMaximum(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for q, want := range map[string]time.Duration{
		"":         0,
		"wait=0":   0,
		"wait=15":  15 * time.Second,
		"wait=60":  MaxPullWait,
		"wait=600": MaxPullWait,
	} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/sync/pull?"+q, nil)
		got, ok := parseWait(c)
		if !ok || got != want {
			t.Errorf("%q: got %s %v, want %s", q, got, ok, want)
		}
	}
}
