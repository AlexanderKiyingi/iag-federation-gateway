package applier

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iag/federation-gateway/internal/models"
)

// Headers the HTTP applier sends with every call.
const (
	HeaderOnBehalfOf  = "X-On-Behalf-Of"
	HeaderIdempotency = "Idempotency-Key"
	HeaderNodeID      = "X-Node-Id"
)

// codeIdempotencyInProgress is platform-go idempotency's 409 code for a key
// whose first request is still running.
const codeIdempotencyInProgress = "IDEMPOTENCY_IN_PROGRESS"

// Spec declares how a resource type is applied over HTTP. It sits on the
// type's entry in the policy table; the base URL comes from the environment
// at boot, so the same table serves every environment.
type Spec struct {
	// Service names the owning service in reasons and logs, e.g. "warehouse".
	Service string
	// BaseURLEnv is the environment variable holding the service's base URL,
	// e.g. WAREHOUSE_API_URL=http://iag-warehouse.railway.internal:8080.
	BaseURLEnv string
	// Audience is the token audience the service accepts, e.g. iag.warehouse.
	Audience string
	// Method defaults to POST.
	Method string
	// Path is appended to the base URL. {resourceId} and {resourceType} are
	// replaced (path-escaped), e.g. /v1/work-orders/{resourceId}/status.
	Path string
	// IDField names the response field holding the service's id. Default
	// "id". A dotted path ("data.id") reaches into nested objects; a plain
	// name is also looked up under a top-level "data" envelope.
	IDField string
	// NumberField names the response field holding the official number, e.g.
	// "grnNumber". Empty means the service allocates none.
	NumberField string
}

// Validate checks a spec's static fields.
func (s Spec) Validate() error {
	if strings.TrimSpace(s.BaseURLEnv) == "" {
		return fmt.Errorf("applier: BaseURLEnv is required")
	}
	if strings.TrimSpace(s.Audience) == "" {
		return fmt.Errorf("applier: Audience is required")
	}
	if !strings.HasPrefix(s.Path, "/") {
		return fmt.Errorf("applier: Path must start with /")
	}
	switch strings.ToUpper(s.method()) {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
	default:
		return fmt.Errorf("applier: Method must be POST, PUT or PATCH")
	}
	return nil
}

func (s Spec) method() string {
	if s.Method == "" {
		return http.MethodPost
	}
	return strings.ToUpper(s.Method)
}

func (s Spec) service() string {
	if s.Service == "" {
		return "owning"
	}
	return s.Service
}

// RequestAuthorizer adds the gateway's own service token to a request.
// *serviceauth.Client satisfies it.
type RequestAuthorizer interface {
	AuthorizeRequest(ctx context.Context, req *http.Request) error
}

// HTTP applies changes by calling the owning service's API.
type HTTP struct {
	spec    Spec
	baseURL string
	auth    RequestAuthorizer
	client  *http.Client
}

// NewHTTP returns an applier for spec against baseURL. client may be nil
// (a 15 s timeout client is used).
func NewHTTP(spec Spec, baseURL string, auth RequestAuthorizer, client *http.Client) *HTTP {
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	return &HTTP{spec: spec, baseURL: strings.TrimRight(baseURL, "/"), auth: auth, client: client}
}

// maxResponse bounds how much of a service response is read.
const maxResponse = 1 << 20

// Apply sends the change's payload to the service.
//
// The request carries the gateway's service token, X-On-Behalf-Of with the
// change's user, Idempotency-Key with its changeId (so a resend after a lost
// answer replays rather than repeats) and X-Node-Id with the pushing node.
func (h *HTTP) Apply(ctx context.Context, ch models.Change) (Result, error) {
	path := strings.NewReplacer(
		"{resourceId}", url.PathEscape(ch.ResourceID),
		"{resourceType}", url.PathEscape(ch.ResourceType),
	).Replace(h.spec.Path)
	body := []byte(ch.Payload)
	if len(body) == 0 {
		body = []byte(`{}`)
	}
	req, err := http.NewRequestWithContext(ctx, h.spec.method(), h.baseURL+path, bytes.NewReader(body))
	if err != nil {
		// A malformed base URL is configuration, not the change's fault.
		return Result{}, &Retryable{Reason: "build request", Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set(HeaderOnBehalfOf, ch.UserID)
	req.Header.Set(HeaderIdempotency, ch.ChangeID)
	req.Header.Set(HeaderNodeID, ch.NodeID)
	if h.auth != nil {
		if err := h.auth.AuthorizeRequest(ctx, req); err != nil {
			return Result{}, &Retryable{Reason: "get service token", Err: err}
		}
	}

	resp, err := h.client.Do(req)
	if err != nil {
		return Result{}, &Retryable{Reason: "call " + h.spec.service() + " service", Err: err}
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse))
	if err != nil {
		return Result{}, &Retryable{Status: resp.StatusCode, Reason: "read " + h.spec.service() + " response", Err: err}
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return h.parse(raw), nil
	}
	return Result{}, Classify(h.spec.service(), resp.StatusCode, raw)
}

// parse picks the id and number out of a success response. A response the
// gateway cannot read is still a success: the service has saved the record,
// and treating it as a failure would only make the node resend it.
func (h *HTTP) parse(raw []byte) Result {
	res := Result{}
	if json.Valid(raw) && len(bytes.TrimSpace(raw)) > 0 {
		res.Data = json.RawMessage(raw)
	}
	var doc any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return res
	}
	idField := h.spec.IDField
	if idField == "" {
		idField = "id"
	}
	res.ServerID = lookupString(doc, idField)
	if h.spec.NumberField != "" {
		res.Number = lookupString(doc, h.spec.NumberField)
	}
	return res
}

// lookupString finds a dotted path in doc, then under a top-level "data"
// envelope, and renders a string or number as text.
func lookupString(doc any, path string) string {
	for _, p := range []string{path, "data." + path} {
		if v, ok := lookup(doc, strings.Split(p, ".")); ok {
			switch t := v.(type) {
			case string:
				return t
			case float64:
				return strconv.FormatFloat(t, 'f', -1, 64)
			}
		}
	}
	return ""
}

func lookup(doc any, parts []string) (any, bool) {
	cur := doc
	for _, p := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = m[p]; !ok {
			return nil, false
		}
	}
	return cur, true
}

// Classify turns a non-2xx answer into a Rejection (final) or a Retryable.
//
// Retryable: 5xx; 401 and 403 (the gateway's own token or grants, not the
// change); 408, 425, 429; 409 IDEMPOTENCY_IN_PROGRESS (the first attempt is
// still running); 404 without the platform error body (a missing route or a
// proxy, not the service saying the record is unknown); 3xx and anything
// else unexpected.
//
// Final: every other 4xx. The Rejection carries the service's own error code
// and message from the platform error body ({"error":{"code","message"}}).
// Without that body it gets a generic message: a raw body is never passed on.
func Classify(service string, status int, body []byte) error {
	code, msg, structured := platformError(body)
	switch {
	case status >= 500,
		status == http.StatusUnauthorized, status == http.StatusForbidden,
		status == http.StatusRequestTimeout, status == http.StatusTooEarly,
		status == http.StatusTooManyRequests:
		return &Retryable{Status: status, Reason: fmt.Sprintf("%s service answered HTTP %d", service, status)}
	case status == http.StatusConflict && code == codeIdempotencyInProgress:
		return &Retryable{Status: status, Reason: fmt.Sprintf("%s service is still processing an earlier attempt", service)}
	case status == http.StatusNotFound && !structured:
		return &Retryable{Status: status, Reason: fmt.Sprintf("%s service route not found (HTTP 404)", service)}
	case status >= 400 && status < 500:
		if !structured {
			return &Rejection{Status: status, Code: fmt.Sprintf("HTTP_%d", status),
				Message: fmt.Sprintf("the %s service refused the change (HTTP %d)", service, status)}
		}
		return &Rejection{Status: status, Code: code, Message: msg}
	default:
		return &Retryable{Status: status, Reason: fmt.Sprintf("%s service answered HTTP %d", service, status)}
	}
}

// maxMessage caps a service message passed on to the node.
const maxMessage = 500

// platformError reads the platform error body. structured is true only when
// a code is present.
func platformError(body []byte) (code, msg string, structured bool) {
	var b struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &b); err != nil || strings.TrimSpace(b.Error.Code) == "" {
		return "", "", false
	}
	msg = strings.TrimSpace(b.Error.Message)
	if utf8.RuneCountInString(msg) > maxMessage {
		msg = string([]rune(msg)[:maxMessage]) + "…"
	}
	return strings.TrimSpace(b.Error.Code), msg, true
}
