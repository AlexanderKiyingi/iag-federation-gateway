package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iag/federation-gateway/internal/federation"
	"github.com/iag/federation-gateway/internal/models"
	"github.com/iag/federation-gateway/internal/store"
)

func scopedUpsert(changeID, resourceID string, seq int64, scope map[string]string) models.Change {
	ch := upsert(changeID, resourceID, 0, time.Now().UTC(), `{"v":1}`)
	ch.Seq = seq
	ch.Scope = scope
	return ch
}

func pulledIDs(t *testing.T, s *store.Store, nodeID string) []string {
	t.Helper()
	entries, err := s.Pull(context.Background(), 0, 100, nodeID)
	if err != nil {
		t.Fatalf("pull %s: %v", nodeID, err)
	}
	ids := []string{}
	for _, e := range entries {
		ids = append(ids, e.ResourceID)
	}
	return ids
}

func sameIDs(got []string, want ...string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestPullReturnsOnlyTheNodesScope(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	for _, id := range []string{"author", "kam", "none", "all-sites", "fleet", "two-sites"} {
		registerNode(t, s, id)
	}
	setScope(t, s, "kam", "site", "KAM-01")
	setScope(t, s, "all-sites", "site", "*")
	setScope(t, s, "fleet", "dept", "fleet")
	setScope(t, s, "two-sites", "site", "KAM-01", "site", "MBA-02")

	out, err := s.ApplyPush(ctx, "author", []models.Change{
		scopedUpsert("c1", "r-kam", 1, map[string]string{"site": "KAM-01"}),
		scopedUpsert("c2", "r-mba", 2, map[string]string{"site": "MBA-02"}),
		scopedUpsert("c3", "r-kam-fleet", 3, map[string]string{"site": "KAM-01", "dept": "fleet"}),
		scopedUpsert("c4", "r-jin", 4, map[string]string{"site": "JIN-03"}),
	}, onePolicy(models.StrategyLastWriteWins), nil)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	for _, r := range out {
		if r.Outcome != models.OutcomeApplied {
			t.Fatalf("seed push: %+v", r)
		}
	}

	cases := map[string][]string{
		"kam":       {"r-kam", "r-kam-fleet"},
		"none":      {}, // no scope rows: nothing at all
		"all-sites": {"r-kam", "r-mba", "r-kam-fleet", "r-jin"},
		"fleet":     {"r-kam-fleet"},
		"two-sites": {"r-kam", "r-mba", "r-kam-fleet"},
		"author":    {}, // own writes are never echoed, and it has no scope
	}
	for node, want := range cases {
		if got := pulledIDs(t, s, node); !sameIDs(got, want...) {
			t.Errorf("%s pulled %v, want %v", node, got, want)
		}
	}

	// Replacing the scope changes the view; clearing it empties it.
	setScope(t, s, "kam", "site", "MBA-02")
	if got := pulledIDs(t, s, "kam"); !sameIDs(got, "r-mba") {
		t.Errorf("after re-scope kam pulled %v, want [r-mba]", got)
	}
	if _, err := s.SetNodeScope(ctx, "kam", []models.ScopeTag{}); err != nil {
		t.Fatalf("clear scope: %v", err)
	}
	if got := pulledIDs(t, s, "kam"); len(got) != 0 {
		t.Errorf("cleared scope still pulled %v", got)
	}
}

func TestNodeScopeAdmin(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")

	got, err := s.ListNodeScope(ctx, "node-a")
	if err != nil || len(got) != 0 {
		t.Fatalf("fresh node scope = %v, %v; want empty", got, err)
	}
	set, err := s.SetNodeScope(ctx, "node-a", []models.ScopeTag{
		{Key: " Site ", Value: " KAM-01 "}, {Key: "site", Value: "KAM-01"}, {Key: "dept", Value: "fleet"},
	})
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	want := []models.ScopeTag{{Key: "dept", Value: "fleet", Source: "admin"}, {Key: "site", Value: "KAM-01", Source: "admin"}}
	if len(set) != 2 || set[0] != want[0] || set[1] != want[1] {
		t.Fatalf("set returned %v, want %v (normalised, de-duplicated, sorted)", set, want)
	}
	got, err = s.ListNodeScope(ctx, "node-a")
	if err != nil || len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("list = %v, %v; want %v", got, err, want)
	}

	if _, err := s.SetNodeScope(ctx, "node-a", []models.ScopeTag{{Key: "site", Value: ""}}); !errors.Is(err, store.ErrInvalidScope) {
		t.Errorf("empty value: err = %v, want ErrInvalidScope", err)
	}
	if got, _ := s.ListNodeScope(ctx, "node-a"); len(got) != 2 {
		t.Errorf("a refused set changed the scope: %v", got)
	}
	if _, err := s.SetNodeScope(ctx, "ghost", []models.ScopeTag{{Key: "site", Value: "X"}}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown node set: err = %v, want ErrNotFound", err)
	}
	if _, err := s.ListNodeScope(ctx, "ghost"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown node list: err = %v, want ErrNotFound", err)
	}
}

func TestPushSequenceHoldsGapsUntilFilled(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	pol := onePolicy(models.StrategyLastWriteWins)
	kam := map[string]string{"site": "KAM-01"}

	out, err := s.ApplyPush(ctx, "node-a", []models.Change{scopedUpsert("c1", "r1", 1, kam)}, pol, nil)
	if err != nil || out[0].Outcome != models.OutcomeApplied || out[0].Seq != 1 {
		t.Fatalf("seq 1: %+v, %v", out, err)
	}

	// seq 3 before seq 2: held, and nothing recorded.
	out, err = s.ApplyPush(ctx, "node-a", []models.Change{scopedUpsert("c3", "r3", 3, kam)}, pol, nil)
	if err != nil {
		t.Fatalf("seq 3: %v", err)
	}
	if out[0].Outcome != models.OutcomeHeldOutOfOrder || out[0].ExpectedSeq != 2 {
		t.Fatalf("seq 3 early: %+v, want held_out_of_order expecting 2", out[0])
	}
	if _, err := s.GetResource(ctx, "delivery_note", "r3"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a held change was applied: %v", err)
	}
	if n, _ := s.GetNode(ctx, "node-a"); n.LastPushSeq != 1 {
		t.Fatalf("held change moved last seq to %d", n.LastPushSeq)
	}

	// A batch with seq 4 and seq 3 still waits for 2: everything is held.
	out, _ = s.ApplyPush(ctx, "node-a", []models.Change{
		scopedUpsert("c4", "r4", 4, kam), scopedUpsert("c3", "r3", 3, kam),
	}, pol, nil)
	for _, r := range out {
		if r.Outcome != models.OutcomeHeldOutOfOrder {
			t.Fatalf("later changes behind the gap: %+v, want held", r)
		}
	}

	// The missing change arrives last in the batch; the gateway settles in seq
	// order and reports in batch order.
	out, err = s.ApplyPush(ctx, "node-a", []models.Change{
		scopedUpsert("c4", "r4", 4, kam), scopedUpsert("c3", "r3", 3, kam), scopedUpsert("c2", "r2", 2, kam),
	}, pol, nil)
	if err != nil {
		t.Fatalf("fill gap: %v", err)
	}
	for i, id := range []string{"c4", "c3", "c2"} {
		if out[i].ChangeID != id || out[i].Outcome != models.OutcomeApplied {
			t.Fatalf("result %d = %+v, want %s applied", i, out[i], id)
		}
	}
	if n, _ := s.GetNode(ctx, "node-a"); n.LastPushSeq != 4 {
		t.Fatalf("last seq = %d, want 4", n.LastPushSeq)
	}
	// The log holds them in seq order.
	registerNode(t, s, "reader")
	setScope(t, s, "reader", "site", "KAM-01")
	if got := pulledIDs(t, s, "reader"); !sameIDs(got, "r1", "r2", "r3", "r4") {
		t.Fatalf("log order %v, want r1..r4", got)
	}

	// A replay of a settled changeId is a duplicate, whatever its seq.
	out, _ = s.ApplyPush(ctx, "node-a", []models.Change{scopedUpsert("c2", "r2", 2, kam)}, pol, nil)
	if out[0].Outcome != models.OutcomeDuplicate {
		t.Fatalf("replay: %+v, want duplicate", out[0])
	}
	// A settled seq under a new changeId is refused and not recorded.
	out, _ = s.ApplyPush(ctx, "node-a", []models.Change{scopedUpsert("other", "r9", 2, kam)}, pol, nil)
	if out[0].Outcome != models.OutcomeRejected || out[0].ExpectedSeq != 5 {
		t.Fatalf("reused seq: %+v, want rejected expecting 5", out[0])
	}
	// So the same changeId can still go through at the right seq.
	out, _ = s.ApplyPush(ctx, "node-a", []models.Change{scopedUpsert("other", "r9", 5, kam)}, pol, nil)
	if out[0].Outcome != models.OutcomeApplied {
		t.Fatalf("seq 5: %+v", out[0])
	}
	// No seq at all is refused.
	out, _ = s.ApplyPush(ctx, "node-a", []models.Change{scopedUpsert("noseq", "r10", 0, kam)}, pol, nil)
	if out[0].Outcome != models.OutcomeRejected {
		t.Fatalf("missing seq: %+v", out[0])
	}
}

// Each node has its own sequence.
func TestPushSequenceIsPerNode(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	registerNode(t, s, "node-b")
	pol := onePolicy(models.StrategyLastWriteWins)
	kam := map[string]string{"site": "KAM-01"}
	for _, node := range []string{"node-a", "node-b"} {
		out, err := s.ApplyPush(ctx, node, []models.Change{scopedUpsert("x1", node+"-r", 1, kam)}, pol, nil)
		if err != nil || out[0].Outcome != models.OutcomeApplied {
			t.Fatalf("%s seq 1: %+v, %v", node, out, err)
		}
	}
}

// Changes the policy refuses for good (unknown type, no scope) still settle
// their seq and are recorded, so the node's stream keeps moving and a resend
// is answered as a duplicate.
func TestPolicyRefusalsSettleTheirSeq(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	kam := map[string]string{"site": "KAM-01"}

	unknown := scopedUpsert("u1", "r1", 1, kam)
	unknown.ResourceType = "spaceship"
	unscoped := scopedUpsert("s1", "r3", 2, nil)
	unscoped.ResourceType = "note"
	good := scopedUpsert("g1", "r4", 3, kam)
	good.ResourceType = "note"

	out, err := s.ApplyPush(ctx, "node-a", []models.Change{unknown, unscoped, good}, federation.DefaultPolicies, nil)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	want := []models.ChangeOutcome{models.OutcomeRejected, models.OutcomeRejected, models.OutcomeApplied}
	for i, w := range want {
		if out[i].Outcome != w {
			t.Errorf("change %d (%s): %+v, want %s", i, out[i].ChangeID, out[i], w)
		}
	}
	if n, _ := s.GetNode(ctx, "node-a"); n.LastPushSeq != 3 {
		t.Fatalf("last seq = %d, want 3", n.LastPushSeq)
	}
	out, _ = s.ApplyPush(ctx, "node-a", []models.Change{unknown}, federation.DefaultPolicies, nil)
	if out[0].Outcome != models.OutcomeDuplicate {
		t.Fatalf("resent unknown type: %+v, want duplicate", out[0])
	}
}

func noteChange(id, resourceID string, seq int64, version int) models.Change {
	ch := scopedUpsert(id, resourceID, seq, map[string]string{"site": "KAM-01"})
	ch.ResourceType = "note"
	ch.SchemaVersion = version
	return ch
}

// A version mismatch is never final: nothing is recorded, the seq is not used
// up, the node's later changes wait behind it, and once the version table
// accepts the version, a resend of the same changeId is applied normally.
// Node newer than the server: server_behind.
func TestServerBehindHoldsUntilServerAcceptsVersion(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	old := federation.Policies{"note": {Strategy: models.StrategyLastWriteWins, Versions: []int{1}}}

	batch := []models.Change{noteChange("n1", "r1", 1, 2), noteChange("n2", "r2", 2, 1)}
	out, err := s.ApplyPush(ctx, "node-a", batch, old, nil)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	if out[0].Outcome != models.OutcomeServerBehind || out[0].ExpectedSeq != 1 {
		t.Fatalf("v2 on a v1 server: %+v, want server_behind expecting 1", out[0])
	}
	if out[1].Outcome != models.OutcomeHeldOutOfOrder || out[1].ExpectedSeq != 1 {
		t.Fatalf("the change behind it: %+v, want held_out_of_order expecting 1", out[1])
	}
	if n, _ := s.GetNode(ctx, "node-a"); n.LastPushSeq != 0 {
		t.Fatalf("a held change used up its seq: last = %d", n.LastPushSeq)
	}
	if _, err := s.GetResource(ctx, "note", "r1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a held change was applied: %v", err)
	}

	// Still behind: a resend is held again, not answered duplicate.
	out, _ = s.ApplyPush(ctx, "node-a", batch[:1], old, nil)
	if out[0].Outcome != models.OutcomeServerBehind {
		t.Fatalf("resend before the server upgrade: %+v", out[0])
	}

	// The server now accepts v2: the same changeIds go through in order.
	upgraded := federation.Policies{"note": {Strategy: models.StrategyLastWriteWins, Versions: []int{1, 2}}}
	out, err = s.ApplyPush(ctx, "node-a", batch, upgraded, nil)
	if err != nil {
		t.Fatalf("resend: %v", err)
	}
	for i := range batch {
		if out[i].Outcome != models.OutcomeApplied {
			t.Fatalf("resend %d after the server upgrade: %+v, want applied", i, out[i])
		}
	}
	if out[0].SchemaVersion != 2 {
		t.Errorf("stored version = %d, want 2", out[0].SchemaVersion)
	}
	if n, _ := s.GetNode(ctx, "node-a"); n.LastPushSeq != 2 {
		t.Fatalf("last seq = %d, want 2", n.LastPushSeq)
	}
}

// Node older than the server, no translator: upgrade_required, held the same
// way. After the node upgrades it resends the same changeId at the new
// version and it is applied; equally, adding a translator on the server lets
// the old version through.
func TestUpgradeRequiredHoldsUntilResentAtANewVersion(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	registerNode(t, s, "node-b")
	v2only := federation.Policies{"note": {Strategy: models.StrategyLastWriteWins, Versions: []int{2}}}

	out, _ := s.ApplyPush(ctx, "node-a", []models.Change{noteChange("n1", "r1", 1, 1)}, v2only, nil)
	if out[0].Outcome != models.OutcomeUpgradeRequired {
		t.Fatalf("v1 on a v2-only server: %+v, want upgrade_required", out[0])
	}
	if n, _ := s.GetNode(ctx, "node-a"); n.LastPushSeq != 0 {
		t.Fatalf("upgrade_required used up the seq: %d", n.LastPushSeq)
	}
	// The node upgrades and resends the same changeId at v2.
	out, _ = s.ApplyPush(ctx, "node-a", []models.Change{noteChange("n1", "r1", 1, 2)}, v2only, nil)
	if out[0].Outcome != models.OutcomeApplied {
		t.Fatalf("resend at v2: %+v, want applied", out[0])
	}

	// node-b: held at v1, then the server gains a v1 -> v2 translator.
	out, _ = s.ApplyPush(ctx, "node-b", []models.Change{noteChange("m1", "r2", 1, 1)}, v2only, nil)
	if out[0].Outcome != models.OutcomeUpgradeRequired {
		t.Fatalf("node-b v1: %+v", out[0])
	}
	translating := federation.Policies{"note": {Strategy: models.StrategyLastWriteWins, Versions: []int{2},
		Translator: federation.NoopTranslator{From: []int{1}, To: 2}}}
	out, _ = s.ApplyPush(ctx, "node-b", []models.Change{noteChange("m1", "r2", 1, 1)}, translating, nil)
	if out[0].Outcome != models.OutcomeApplied || out[0].SchemaVersion != 2 {
		t.Fatalf("resend after adding a translator: %+v, want applied at v2", out[0])
	}
}

func TestOperatorCanSetNodeSeq(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	s := store.New(pool)
	registerNode(t, s, "node-a")
	pol := onePolicy(models.StrategyLastWriteWins)
	kam := map[string]string{"site": "KAM-01"}
	sink := &capturingSink{}

	// A node joining with its own counter at 41: its next change is 42.
	n, err := s.SetNodeLastPushSeq(ctx, "node-a", 41, "ops@example", sink)
	if err != nil {
		t.Fatalf("set seq: %v", err)
	}
	if n.LastPushSeq != 41 || n.SeqSetBy != "ops@example" || n.SeqSetAt == nil {
		t.Fatalf("node after set = %+v, want lastPushSeq 41 set by ops@example", n)
	}
	if got, _ := s.GetNode(ctx, "node-a"); got.SeqSetBy != "ops@example" || got.LastPushSeq != 41 {
		t.Fatalf("stored node = %+v", got)
	}
	var evType, payload string
	if err := pool.QueryRow(ctx, `SELECT event_type, payload::text FROM federation_event_outbox`).Scan(&evType, &payload); err != nil {
		t.Fatalf("audit event: %v", err)
	}
	if evType != store.EventNodeSeqSet {
		t.Fatalf("event type %q", evType)
	}
	for _, want := range []string{`"setBy": "ops@example"`, `"lastPushSeq": 41`, `"previousLastPushSeq": 0`} {
		if !strings.Contains(payload, want) {
			t.Errorf("event payload %s lacks %s", payload, want)
		}
	}

	out, _ := s.ApplyPush(ctx, "node-a", []models.Change{scopedUpsert("c1", "r1", 1, kam)}, pol, nil)
	if out[0].Outcome != models.OutcomeRejected || out[0].ExpectedSeq != 42 {
		t.Fatalf("seq 1 after set to 41: %+v, want rejected expecting 42", out[0])
	}
	out, _ = s.ApplyPush(ctx, "node-a", []models.Change{scopedUpsert("c42", "r1", 42, kam)}, pol, nil)
	if out[0].Outcome != models.OutcomeApplied {
		t.Fatalf("seq 42: %+v", out[0])
	}

	// A rebuilt node restarts at 1.
	if _, err := s.SetNodeLastPushSeq(ctx, "node-a", 0, "ops@example", nil); err != nil {
		t.Fatalf("reset: %v", err)
	}
	out, _ = s.ApplyPush(ctx, "node-a", []models.Change{scopedUpsert("fresh-1", "r2", 1, kam)}, pol, nil)
	if out[0].Outcome != models.OutcomeApplied {
		t.Fatalf("seq 1 after reset: %+v", out[0])
	}

	if _, err := s.SetNodeLastPushSeq(ctx, "node-a", -1, "ops", nil); !errors.Is(err, store.ErrInvalidSeq) {
		t.Errorf("negative seq: err = %v", err)
	}
	if _, err := s.SetNodeLastPushSeq(ctx, "ghost", 3, "ops", nil); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown node: err = %v", err)
	}
}

// The seeded policies in action: a payment conflict parks for a human, a
// measurement conflict goes to the later edit.
func TestDefaultPoliciesSettleConflictsPerType(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	registerNode(t, s, "node-b")
	kam := map[string]string{"site": "KAM-01"}
	t0 := time.Now().UTC()

	mk := func(id, typ string, seq int64, stamp time.Time) models.Change {
		return models.Change{
			ChangeID: id, ResourceType: typ, ResourceID: "r1", Op: models.OpUpsert,
			Seq: seq, Scope: kam, UpdatedAt: stamp, Payload: json.RawMessage(`{"by":"` + id + `"}`),
		}
	}
	if _, err := s.ApplyPush(ctx, "node-a", []models.Change{
		mk("a1", "payment", 1, t0), mk("a2", "measurement", 2, t0),
	}, federation.DefaultPolicies, nil); err != nil {
		t.Fatalf("seed: %v", err)
	}
	// node-b edits both from base 0, later in time.
	out, err := s.ApplyPush(ctx, "node-b", []models.Change{
		mk("b1", "payment", 1, t0.Add(time.Minute)), mk("b2", "measurement", 2, t0.Add(time.Minute)),
	}, federation.DefaultPolicies, nil)
	if err != nil {
		t.Fatalf("conflicting push: %v", err)
	}
	if out[0].Outcome != models.OutcomeConflictPending {
		t.Errorf("payment: %+v, want conflict_pending", out[0])
	}
	if out[1].Outcome != models.OutcomeConflictResolved {
		t.Errorf("measurement: %+v, want conflict_resolved (later edit wins)", out[1])
	}
}
