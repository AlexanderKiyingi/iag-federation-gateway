package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iag/federation-gateway/internal/applier"
	"github.com/iag/federation-gateway/internal/federation"
	"github.com/iag/federation-gateway/internal/models"
	"github.com/iag/federation-gateway/internal/store"
)

// fakeService stands in for an owning service (warehouse GRNs). Like a
// service behind platform-go idempotency, it stores its answer per
// Idempotency-Key and replays it for a repeat.
type fakeService struct {
	mu       sync.Mutex
	srv      *httptest.Server
	mode     string // "ok", "503", "422", "lose-answer"
	calls    int
	created  int
	replies  map[string]string // Idempotency-Key -> stored 201 body
	lastHdr  http.Header
	lastBody string
}

func newFakeService(t *testing.T) *fakeService {
	f := &fakeService{mode: "ok", replies: map[string]string{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeService) setMode(m string) {
	f.mu.Lock()
	f.mode = m
	f.mu.Unlock()
}

func (f *fakeService) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastHdr = r.Header.Clone()
	b, _ := io.ReadAll(r.Body)
	f.lastBody = string(b)
	key := r.Header.Get(applier.HeaderIdempotency)
	if body, ok := f.replies[key]; ok {
		w.Header().Set("Idempotent-Replayed", "true")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, body)
		return
	}
	switch f.mode {
	case "503":
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"code":"SERVICE_UNAVAILABLE","message":"db down at 10.0.0.7"}}`)
		return
	case "422":
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = io.WriteString(w, `{"error":{"code":"VALIDATION_ERROR","message":"quantity must be more than 0"}}`)
		return
	}
	f.created++
	body := fmt.Sprintf(`{"id":"wh-%d","grnNumber":"GRN-2027-%06d","status":"received"}`, f.created, f.created)
	f.replies[key] = body
	if f.mode == "lose-answer" {
		// Saved, but the answer never reaches the gateway.
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusCreated)
	_, _ = io.WriteString(w, body)
}

func (f *fakeService) stats() (calls, created int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, f.created
}

type bearer string

func (b bearer) AuthorizeRequest(_ context.Context, r *http.Request) error {
	r.Header.Set("Authorization", "Bearer "+string(b))
	return nil
}

var grnSpec = &applier.Spec{
	Service: "warehouse", BaseURLEnv: "WAREHOUSE_API_URL", Audience: "iag.warehouse",
	Path: "/v1/grns", NumberField: "grnNumber",
}

// applierPolicies: grn goes to the warehouse service; note stays central.
func applierPolicies() federation.Policies {
	return federation.Policies{
		"grn":  {Strategy: models.StrategyManual, Versions: []int{1}, Applier: grnSpec},
		"note": {Strategy: models.StrategyLastWriteWins, Versions: []int{1}},
	}
}

func applierStore(t *testing.T) (*store.Store, *fakeService) {
	t.Helper()
	s := store.New(testPool(t))
	f := newFakeService(t)
	s.Appliers = applier.Registry{"grn": applier.NewHTTP(*grnSpec, f.srv.URL, bearer("gw-token"), nil)}
	for _, id := range []string{"depot", "other"} {
		registerNode(t, s, id)
	}
	setScope(t, s, "other", "site", "KAM-01")
	return s, f
}

func grn(changeID string, seq int64) models.Change {
	return models.Change{
		ChangeID: changeID, Seq: seq, ResourceType: "grn", ResourceID: "grn-" + changeID,
		Op: models.OpUpsert, UpdatedAt: time.Now().UTC(), UserID: "user-7",
		Payload: json.RawMessage(`{"qty":5}`), Scope: map[string]string{"site": "KAM-01"},
	}
}

func push(t *testing.T, s *store.Store, nodeID string, chs ...models.Change) []models.PushResult {
	t.Helper()
	out, err := s.ApplyPush(context.Background(), nodeID, chs, applierPolicies(), nil)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	return out
}

func lastSeq(t *testing.T, s *store.Store, nodeID string) int64 {
	t.Helper()
	n, err := s.GetNode(context.Background(), nodeID)
	if err != nil {
		t.Fatal(err)
	}
	return n.LastPushSeq
}

func TestApplierSuccessReturnsTheServiceIDAndNumber(t *testing.T) {
	s, f := applierStore(t)
	r := push(t, s, "depot", grn("c1", 1))[0]
	if r.Outcome != models.OutcomeApplied || r.Applied == nil ||
		r.Applied.ServerID != "wh-1" || r.Applied.Number != "GRN-2027-000001" || r.Applied.By != "warehouse" ||
		!strings.Contains(string(r.Applied.Data), `"received"`) {
		t.Fatalf("result = %+v (applied %+v)", r, r.Applied)
	}
	// The call carried the gateway's token, the user, the changeId and the node.
	for h, want := range map[string]string{
		"Authorization": "Bearer gw-token", applier.HeaderOnBehalfOf: "user-7",
		applier.HeaderIdempotency: "c1", applier.HeaderNodeID: "depot",
	} {
		if got := f.lastHdr.Get(h); got != want {
			t.Errorf("%s = %q, want %q", h, got, want)
		}
	}
	if f.lastBody != `{"qty":5}` {
		t.Errorf("body = %s", f.lastBody)
	}

	// Another node pulls the official values; so does the origin, which
	// otherwise never gets its own writes back.
	for _, node := range []string{"other", "depot"} {
		entries, err := s.Pull(context.Background(), 0, 10, node)
		if err != nil || len(entries) != 1 {
			t.Fatalf("%s pull: %v %+v", node, err, entries)
		}
		e := entries[0]
		if e.ChangeID != "c1" || e.Applied == nil || e.Applied.ServerID != "wh-1" || e.Applied.Number != "GRN-2027-000001" {
			t.Fatalf("%s entry = %+v applied %+v", node, e, e.Applied)
		}
	}
}

func TestResendOfAnAppliedChangeIsADuplicateWithTheSameValues(t *testing.T) {
	s, f := applierStore(t)
	push(t, s, "depot", grn("c1", 1))
	r := push(t, s, "depot", grn("c1", 1))[0]
	if r.Outcome != models.OutcomeDuplicate || r.Applied == nil || r.Applied.Number != "GRN-2027-000001" {
		t.Fatalf("resend = %+v applied %+v", r, r.Applied)
	}
	if calls, _ := f.stats(); calls != 1 {
		t.Fatalf("service called %d times; a settled duplicate must not call it again", calls)
	}
}

// The service saved the GRN but its answer was lost. The gateway holds the
// change; the resend carries the same Idempotency-Key, so the service replays
// its answer instead of creating a second GRN.
func TestLostAnswerIsReplayedByIdempotencyKey(t *testing.T) {
	s, f := applierStore(t)
	f.setMode("lose-answer")
	if r := push(t, s, "depot", grn("c1", 1))[0]; r.Outcome != models.OutcomeRetryLater {
		t.Fatalf("first = %+v", r)
	}
	f.setMode("ok")
	r := push(t, s, "depot", grn("c1", 1))[0]
	if r.Outcome != models.OutcomeApplied || r.Applied.ServerID != "wh-1" {
		t.Fatalf("resend = %+v applied %+v", r, r.Applied)
	}
	if f.lastHdr.Get("Idempotency-Key") != "c1" {
		t.Fatalf("resend key = %q", f.lastHdr.Get("Idempotency-Key"))
	}
	if calls, created := f.stats(); calls != 2 || created != 1 {
		t.Fatalf("calls %d created %d; want 2 calls, 1 GRN", calls, created)
	}
}

func TestServiceDownIsRetryLaterAndHoldsTheNodesLaterChanges(t *testing.T) {
	s, f := applierStore(t)
	f.setMode("503")
	note := upsert("n2", "note-1", 0, time.Now().UTC(), `{"t":1}`)
	note.ResourceType, note.Seq = "note", 2
	out := push(t, s, "depot", grn("c1", 1), note)
	if out[0].Outcome != models.OutcomeRetryLater || out[0].ExpectedSeq != 1 {
		t.Fatalf("grn = %+v", out[0])
	}
	if strings.Contains(out[0].Reason, "10.0.0.7") || !strings.Contains(out[0].Reason, "503") {
		t.Fatalf("reason leaks internals or omits the status: %q", out[0].Reason)
	}
	if out[1].Outcome != models.OutcomeHeldOutOfOrder {
		t.Fatalf("later change = %+v, want held behind the retry", out[1])
	}
	if got := lastSeq(t, s, "depot"); got != 0 {
		t.Fatalf("seq consumed: lastPushSeq = %d", got)
	}
	if entries, _ := s.Pull(context.Background(), 0, 10, "other"); len(entries) != 0 {
		t.Fatalf("nothing should be in the log: %+v", entries)
	}

	f.setMode("ok")
	out = push(t, s, "depot", grn("c1", 1), note)
	if out[0].Outcome != models.OutcomeApplied || out[1].Outcome != models.OutcomeApplied {
		t.Fatalf("resend = %+v", out)
	}
	if got := lastSeq(t, s, "depot"); got != 2 {
		t.Fatalf("lastPushSeq = %d, want 2", got)
	}
}

func TestServiceValidationErrorIsRejectedAndSettled(t *testing.T) {
	s, f := applierStore(t)
	f.setMode("422")
	r := push(t, s, "depot", grn("c1", 1))[0]
	if r.Outcome != models.OutcomeRejected || r.ErrorCode != "VALIDATION_ERROR" || r.Reason != "quantity must be more than 0" {
		t.Fatalf("result = %+v", r)
	}
	if got := lastSeq(t, s, "depot"); got != 1 {
		t.Fatalf("a final rejection uses the seq: lastPushSeq = %d", got)
	}
	if _, err := s.GetResource(context.Background(), "grn", "grn-c1"); err != store.ErrNotFound {
		t.Fatalf("a rejected change must not reach the central store: %v", err)
	}
	r = push(t, s, "depot", grn("c1", 1))[0]
	if r.Outcome != models.OutcomeDuplicate || r.ErrorCode != "VALIDATION_ERROR" ||
		!strings.Contains(r.Reason, "quantity must be more than 0") {
		t.Fatalf("resend = %+v; want the same code and message", r)
	}
}

func TestTypeWithoutAnApplierStaysCentral(t *testing.T) {
	s, f := applierStore(t)
	note := upsert("n1", "note-1", 0, time.Now().UTC(), `{"t":1}`)
	note.ResourceType, note.Seq = "note", 1
	r := push(t, s, "depot", note)[0]
	if r.Outcome != models.OutcomeApplied || r.Applied != nil {
		t.Fatalf("result = %+v", r)
	}
	if calls, _ := f.stats(); calls != 0 {
		t.Fatalf("service called for a type without an applier")
	}
	// Today's rule still holds: no echo of the origin's own plain writes.
	if entries, _ := s.Pull(context.Background(), 0, 10, "depot"); len(entries) != 0 {
		t.Fatalf("origin got its own write back: %+v", entries)
	}
}

func TestApplierTypeNeedsAUserAndRefusesDeletes(t *testing.T) {
	s, f := applierStore(t)
	noUser := grn("c1", 1)
	noUser.UserID = ""
	del := grn("c2", 2)
	del.Op = models.OpDelete
	out := push(t, s, "depot", noUser, del)
	if out[0].Outcome != models.OutcomeRejected || !strings.Contains(out[0].Reason, "userId") {
		t.Fatalf("no user = %+v", out[0])
	}
	if out[1].Outcome != models.OutcomeRejected || !strings.Contains(out[1].Reason, "not deleted") {
		t.Fatalf("delete = %+v", out[1])
	}
	if calls, _ := f.stats(); calls != 0 {
		t.Fatal("service called for a change that cannot be applied")
	}
}

func TestChildOfARejectedParentIsRejected(t *testing.T) {
	s, f := applierStore(t)
	f.setMode("422")
	push(t, s, "depot", grn("parent", 1))
	f.setMode("ok")
	child := grn("child", 2)
	child.ParentChangeID = "parent"
	r := push(t, s, "depot", child)[0]
	if r.Outcome != models.OutcomeRejected || r.Reason != models.ReasonParentRejected {
		t.Fatalf("child = %+v", r)
	}
	if calls, _ := f.stats(); calls != 1 {
		t.Fatalf("service called for the child of a rejected parent (%d calls)", calls)
	}
	if got := lastSeq(t, s, "depot"); got != 2 {
		t.Fatalf("lastPushSeq = %d, want 2", got)
	}
}

func TestChildWaitsForAnUnsettledParent(t *testing.T) {
	s, _ := applierStore(t)
	// Parent never sent.
	child := grn("child", 1)
	child.ParentChangeID = "missing"
	if r := push(t, s, "depot", child)[0]; r.Outcome != models.OutcomeHeldForParent || lastSeq(t, s, "depot") != 0 {
		t.Fatalf("child of an unknown parent = %+v", r)
	}

	// Parent parked as a conflict: held until it is resolved.
	ctx := context.Background()
	first := push(t, s, "depot", grn("p0", 1))[0]
	if first.Outcome != models.OutcomeApplied {
		t.Fatalf("seed = %+v", first)
	}
	stale := grn("parent", 2)
	stale.ResourceID = "grn-p0" // same record, stale base revision under manual
	stale.BaseRevision = 0
	stale.Payload = json.RawMessage(`{"qty":7}`)
	// Bump the record so the parent's base revision is stale.
	bump := grn("bump", 1)
	bump.ResourceID = "grn-p0"
	bump.BaseRevision = 1
	if r := push(t, s, "other", bump)[0]; r.Outcome != models.OutcomeApplied {
		t.Fatalf("bump = %+v", r)
	}
	stale.BaseRevision = 1
	p := push(t, s, "depot", stale)[0]
	if p.Outcome != models.OutcomeConflictPending {
		t.Fatalf("parent = %+v, want conflict_pending", p)
	}
	child = grn("child2", 3)
	child.ParentChangeID = "parent"
	if r := push(t, s, "depot", child)[0]; r.Outcome != models.OutcomeHeldForParent {
		t.Fatalf("child of a parked parent = %+v", r)
	}
	if _, err := s.ResolveConflict(ctx, p.ConflictID, models.ResolveKeepServer, nil, "op", nil); err != nil {
		t.Fatal(err)
	}
	if r := push(t, s, "depot", child)[0]; r.Outcome != models.OutcomeRejected || r.Reason != models.ReasonParentRejected {
		t.Fatalf("child after keep_server = %+v", r)
	}
}

func TestResolvingKeepNodeAppliesThroughTheService(t *testing.T) {
	s, f := applierStore(t)
	ctx := context.Background()
	push(t, s, "depot", grn("c1", 1))
	bump := grn("bump", 1)
	bump.ResourceID, bump.BaseRevision = "grn-c1", 1
	push(t, s, "other", bump)
	stale := grn("c2", 2)
	stale.ResourceID, stale.BaseRevision = "grn-c1", 1
	p := push(t, s, "depot", stale)[0]
	if p.Outcome != models.OutcomeConflictPending {
		t.Fatalf("parked = %+v", p)
	}

	f.setMode("422")
	if _, err := s.ResolveConflict(ctx, p.ConflictID, models.ResolveKeepNode, nil, "op", nil); err == nil {
		t.Fatal("a service refusal must fail the resolution")
	} else if rej, ok := applier.AsRejection(err); !ok || rej.Code != "VALIDATION_ERROR" {
		t.Fatalf("err = %v", err)
	}
	f.setMode("503")
	if _, err := s.ResolveConflict(ctx, p.ConflictID, models.ResolveKeepNode, nil, "op", nil); err != store.ErrServiceUnavailable {
		t.Fatalf("err = %v, want ErrServiceUnavailable", err)
	}
	if c, _ := s.GetConflict(ctx, p.ConflictID); c.State != models.ConflictPending || c.UserID != "user-7" {
		t.Fatalf("conflict = %+v, want still pending with its user", c)
	}
	f.setMode("ok")
	if _, err := s.ResolveConflict(ctx, p.ConflictID, models.ResolveKeepNode, nil, "op", nil); err != nil {
		t.Fatal(err)
	}
	if f.lastHdr.Get(applier.HeaderOnBehalfOf) != "user-7" ||
		!strings.HasPrefix(f.lastHdr.Get(applier.HeaderIdempotency), "conflict:"+p.ConflictID+":") {
		t.Fatalf("resolution call headers = %v", f.lastHdr)
	}
	entries, _ := s.Pull(ctx, 0, 10, "other")
	last := entries[len(entries)-1]
	if last.ChangeID != "c2" || last.Applied == nil || last.Applied.ServerID == "" {
		t.Fatalf("resolution entry = %+v applied %+v", last, last.Applied)
	}
}

func TestPushRunsOutOfTimeAsRetryLater(t *testing.T) {
	s, _ := applierStore(t)
	s.PushBudget = time.Nanosecond
	note := upsert("n1", "note-1", 0, time.Now().UTC(), `{"t":1}`)
	note.ResourceType = "note"
	out := push(t, s, "depot", grn("c1", 1), func() models.Change { n := note; n.Seq = 2; return n }())
	// The first change is always attempted; the budget can only cut later ones.
	if out[0].Outcome != models.OutcomeApplied || out[1].Outcome != models.OutcomeRetryLater {
		t.Fatalf("out = %+v", out)
	}
	if got := lastSeq(t, s, "depot"); got != 1 {
		t.Fatalf("lastPushSeq = %d, want 1", got)
	}
}
