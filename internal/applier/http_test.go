package applier

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/iag/federation-gateway/internal/models"
)

type staticToken string

func (s staticToken) AuthorizeRequest(_ context.Context, req *http.Request) error {
	req.Header.Set("Authorization", "Bearer "+string(s))
	return nil
}

type failingToken struct{}

func (failingToken) AuthorizeRequest(context.Context, *http.Request) error {
	return errors.New("token endpoint 503")
}

var grnSpec = Spec{
	Service: "warehouse", BaseURLEnv: "WAREHOUSE_API_URL", Audience: "iag.warehouse",
	Path: "/v1/sites/{resourceType}/grns/{resourceId}", NumberField: "grnNumber",
}

func change() models.Change {
	return models.Change{
		ChangeID: "chg-1", ResourceType: "grn", ResourceID: "id with/slash",
		Op: models.OpUpsert, Payload: json.RawMessage(`{"qty":5}`),
		UserID: "user-42", NodeID: "depot-kam-01",
	}
}

func TestHTTPApplierSendsTheRequestAndParsesTheResult(t *testing.T) {
	var got *http.Request
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		b, _ := io.ReadAll(r.Body)
		body = string(b)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"wh-9","grnNumber":"GRN-2027-000123","qty":5}`))
	}))
	defer srv.Close()

	res, err := NewHTTP(grnSpec, srv.URL+"/", staticToken("svc-token"), nil).Apply(context.Background(), change())
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res.ServerID != "wh-9" || res.Number != "GRN-2027-000123" || !strings.Contains(string(res.Data), `"qty":5`) {
		t.Fatalf("result = %+v", res)
	}
	if got.Method != http.MethodPost || got.URL.EscapedPath() != "/v1/sites/grn/grns/id%20with%2Fslash" {
		t.Fatalf("request = %s %s", got.Method, got.URL.EscapedPath())
	}
	for h, want := range map[string]string{
		"Authorization":   "Bearer svc-token",
		HeaderOnBehalfOf:  "user-42",
		HeaderIdempotency: "chg-1",
		HeaderNodeID:      "depot-kam-01",
		"Content-Type":    "application/json",
	} {
		if got.Header.Get(h) != want {
			t.Errorf("%s = %q, want %q", h, got.Header.Get(h), want)
		}
	}
	if body != `{"qty":5}` {
		t.Errorf("body = %s", body)
	}
}

func TestParseReadsADataEnvelopeAndNumbers(t *testing.T) {
	h := NewHTTP(Spec{NumberField: "number"}, "", nil, nil)
	res := h.parse([]byte(`{"data":{"id":"x-1","number":1042}}`))
	if res.ServerID != "x-1" || res.Number != "1042" {
		t.Fatalf("got %+v", res)
	}
	h = NewHTTP(Spec{IDField: "record.uuid"}, "", nil, nil)
	if res := h.parse([]byte(`{"record":{"uuid":"u-1"}}`)); res.ServerID != "u-1" || res.Number != "" {
		t.Fatalf("got %+v", res)
	}
	// Not JSON: still a success, just without the values.
	if res := h.parse([]byte(`ok`)); res.ServerID != "" || res.Data != nil {
		t.Fatalf("got %+v", res)
	}
}

func TestClassify(t *testing.T) {
	structured := func(code, msg string) []byte {
		b, _ := json.Marshal(map[string]any{"error": map[string]string{"code": code, "message": msg}})
		return b
	}
	cases := []struct {
		name      string
		status    int
		body      []byte
		final     bool
		code, msg string
	}{
		{"500", 500, structured("INTERNAL", "pq: relation does not exist"), false, "", ""},
		{"503", 503, nil, false, "", ""},
		{"401", 401, structured("UNAUTHORIZED", "bad token"), false, "", ""},
		{"403", 403, structured("FORBIDDEN", "no"), false, "", ""},
		{"429", 429, nil, false, "", ""},
		{"409 in progress", 409, structured("IDEMPOTENCY_IN_PROGRESS", "still running"), false, "", ""},
		{"404 bare", 404, []byte("404 page not found"), false, "", ""},
		{"404 structured", 404, structured("NOT_FOUND", "supplier not found"), true, "NOT_FOUND", "supplier not found"},
		{"409 business", 409, structured("CONFLICT", "PO already closed"), true, "CONFLICT", "PO already closed"},
		{"422", 422, structured("VALIDATION_ERROR", "qty must be positive"), true, "VALIDATION_ERROR", "qty must be positive"},
		{"400 bare", 400, []byte("<html>stack trace here</html>"), true, "HTTP_400", "the warehouse service refused the change (HTTP 400)"},
	}
	for _, tc := range cases {
		err := Classify("warehouse", tc.status, tc.body)
		rej, final := AsRejection(err)
		if final != tc.final {
			t.Errorf("%s: final = %v, want %v (%v)", tc.name, final, tc.final, err)
			continue
		}
		if final && (rej.Code != tc.code || rej.Message != tc.msg || rej.Status != tc.status) {
			t.Errorf("%s: rejection = %+v", tc.name, rej)
		}
		if !final {
			var r *Retryable
			if !errors.As(err, &r) {
				t.Errorf("%s: retryable error has type %T", tc.name, err)
			}
		}
	}
	long := strings.Repeat("é", 2*maxMessage)
	rej, _ := AsRejection(Classify("w", 422, structured("V", long)))
	if n := len([]rune(rej.Message)); n != maxMessage+1 {
		t.Errorf("long message not capped: %d runes", n)
	}
}

func TestNetworkAndTokenFailuresAreRetryable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // nothing listening now
	_, err := NewHTTP(grnSpec, url, staticToken("t"), nil).Apply(context.Background(), change())
	if _, final := AsRejection(err); final || err == nil {
		t.Fatalf("closed port: %v, want retryable", err)
	}
	_, err = NewHTTP(grnSpec, url, failingToken{}, nil).Apply(context.Background(), change())
	if _, final := AsRejection(err); final || err == nil {
		t.Fatalf("token failure: %v, want retryable", err)
	}
}

func TestBuild(t *testing.T) {
	env := map[string]string{"WAREHOUSE_API_URL": "http://wh.internal"}
	audiences := []string{}
	tokens := func(aud string) (RequestAuthorizer, error) {
		audiences = append(audiences, aud)
		return staticToken(aud), nil
	}
	two := map[string]Spec{"grn": grnSpec, "stock_issue": {BaseURLEnv: "WAREHOUSE_API_URL", Audience: "iag.warehouse", Path: "/v1/issues"}}
	reg, err := Build(two, func(k string) string { return env[k] }, tokens, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := reg.For("GRN"); !ok || len(reg) != 2 {
		t.Fatalf("registry = %v", reg)
	}
	if len(audiences) != 1 {
		t.Fatalf("one token client per audience, got %v", audiences)
	}
	if _, err := Build(two, func(string) string { return "" }, tokens, 0); err == nil ||
		!strings.Contains(err.Error(), "WAREHOUSE_API_URL") {
		t.Fatalf("missing base URL: %v", err)
	}
	if reg, err := Build(nil, nil, nil, 0); err != nil || len(reg) != 0 {
		t.Fatalf("no specs: %v %v", reg, err)
	}
	bad := map[string]Spec{"x": {BaseURLEnv: "A", Audience: "a", Path: "/p", Method: "DELETE"}}
	if _, err := Build(bad, func(string) string { return "http://a" }, tokens, 0); err == nil {
		t.Fatal("DELETE method should be refused")
	}
}

func TestNilRegistryHasNoAppliers(t *testing.T) {
	var r Registry
	if _, ok := r.For("grn"); ok {
		t.Fatal("nil registry returned an applier")
	}
}
