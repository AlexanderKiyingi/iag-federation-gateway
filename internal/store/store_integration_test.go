package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	fgpool "github.com/iag/federation-gateway/internal/db"

	fgdb "github.com/iag/federation-gateway/db"
	"github.com/iag/federation-gateway/internal/federation"
	"github.com/iag/federation-gateway/internal/migrate"
	"github.com/iag/federation-gateway/internal/models"
	"github.com/iag/federation-gateway/internal/store"
)

// These tests exercise the real schema and the real queries. Unit tests cover
// the merge rules; only this can catch a malformed migration, a column that
// does not exist, or a CHECK constraint that rejects a row the code writes.
//
// Set TEST_DATABASE_URL to run them:
//
//	TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/federation_test?sslmode=disable go test ./internal/store/...
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set — skipping database integration tests")
	}
	ctx := context.Background()
	cfg, err := fgpool.PoolConfig(url)
	if err != nil {
		t.Fatalf("pool config: %v", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := migrate.Up(ctx, pool, fgdb.Migrations()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	// Start each test from a clean slate; the migration is applied once and
	// re-used, so only the data is reset.
	if _, err := pool.Exec(ctx, `
		TRUNCATE federation_conflicts, federation_changes, federation_log,
		         federation_resources, federation_node_scope, federation_nodes,
		         federation_event_outbox
		RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return pool
}

// capturingSink records events the way the outbox would, without needing Kafka.
type capturingSink struct{ types []string }

func (c *capturingSink) EnqueueTx(ctx context.Context, tx pgx.Tx, eventType, key string, payload any) error {
	c.types = append(c.types, eventType)
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO federation_event_outbox (event_type, event_key, payload)
		VALUES ($1, $2, $3::jsonb)`, eventType, key, body)
	return err
}

func upsert(changeID, resourceID string, base int64, stamp time.Time, body string) models.Change {
	return models.Change{
		ChangeID:     changeID,
		ResourceType: "delivery_note",
		ResourceID:   resourceID,
		Op:           models.OpUpsert,
		BaseRevision: base,
		UpdatedAt:    stamp,
		Payload:      json.RawMessage(body),
		Scope:        map[string]string{"site": "KAM-01"},
	}
}

// onePolicy is a table holding only delivery_note, the type these tests push,
// settled by strategy.
func onePolicy(strategy models.Strategy) federation.Policies {
	return federation.Policies{"delivery_note": {Strategy: strategy, Versions: []int{1}}}
}

type sink interface {
	EnqueueTx(ctx context.Context, tx pgx.Tx, eventType, key string, payload any) error
}

// applyPush pushes changes as nodeID under a delivery_note-only policy table.
// Changes without a seq get the node's next ones, so tests that are not about
// ordering need not count.
func applyPush(ctx context.Context, s *store.Store, nodeID string, changes []models.Change,
	strategy models.Strategy, events sink) ([]models.PushResult, error) {
	node, err := s.GetNode(ctx, nodeID)
	if err != nil {
		return nil, err
	}
	next := node.LastPushSeq
	out := make([]models.Change, len(changes))
	for i, ch := range changes {
		if ch.Seq == 0 {
			next++
			ch.Seq = next
		}
		out[i] = ch
	}
	return s.ApplyPush(ctx, nodeID, out, onePolicy(strategy), events)
}

func setScope(t *testing.T, s *store.Store, nodeID string, kv ...string) {
	t.Helper()
	var tags []models.ScopeTag
	for i := 0; i+1 < len(kv); i += 2 {
		tags = append(tags, models.ScopeTag{Key: kv[i], Value: kv[i+1]})
	}
	if _, err := s.SetNodeScope(context.Background(), nodeID, tags); err != nil {
		t.Fatalf("set scope %s: %v", nodeID, err)
	}
}

// registerNode registers id as its own service account, "client:<id>".
func registerNode(t *testing.T, s *store.Store, id string) {
	t.Helper()
	if _, err := s.RegisterNode(context.Background(), models.Node{
		NodeID: id, Kind: "depot-node", OwnerPrincipal: "client:" + id,
	}); err != nil {
		t.Fatalf("register %s: %v", id, err)
	}
}

func TestMigrationAppliesAndIsIdempotent(t *testing.T) {
	pool := testPool(t)
	// A second Up() over an already-migrated database must be a no-op rather
	// than a checksum error or a duplicate-object failure.
	applied, err := migrate.Up(context.Background(), pool, fgdb.Migrations())
	if err != nil {
		t.Fatalf("re-running migrations: %v", err)
	}
	if len(applied) != 0 {
		t.Fatalf("re-run applied %v, want none", applied)
	}
}

func TestPushApplyPullRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	sink := &capturingSink{}

	now := time.Now().UTC()
	res, err := applyPush(ctx, s, "node-a",
		[]models.Change{upsert("c1", "dn-1", 0, now, `{"qty":10}`)},
		models.StrategyLastWriteWins, sink)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	if len(res) != 1 || res[0].Outcome != models.OutcomeApplied {
		t.Fatalf("push result = %+v, want applied", res)
	}
	if res[0].Revision != 1 || res[0].Cursor == 0 {
		t.Fatalf("expected revision 1 and a non-zero cursor, got %+v", res[0])
	}

	got, err := s.GetResource(ctx, "delivery_note", "dn-1")
	if err != nil {
		t.Fatalf("get resource: %v", err)
	}
	if got.Revision != 1 || got.OriginNodeID != "node-a" {
		t.Fatalf("resource = %+v", got)
	}

	// A second node at the same site pulls the delta.
	registerNode(t, s, "node-b")
	setScope(t, s, "node-b", "site", "KAM-01")
	entries, err := s.Pull(ctx, 0, 100, "node-b")
	if err != nil {
		t.Fatalf("pull: %v", err)
	}
	if len(entries) != 1 || entries[0].ResourceID != "dn-1" {
		t.Fatalf("pull = %+v, want the one change", entries)
	}
	if entries[0].Scope["site"] != "KAM-01" || entries[0].SchemaVersion != 1 {
		t.Fatalf("pulled entry lost its scope or schema version: %+v", entries[0])
	}

	// The author must not receive its own write back.
	setScope(t, s, "node-a", "site", "KAM-01")
	own, err := s.Pull(ctx, 0, 100, "node-a")
	if err != nil {
		t.Fatalf("pull own: %v", err)
	}
	if len(own) != 0 {
		t.Fatalf("node-a pulled its own writes: %+v", own)
	}
}

// A resend of an acknowledged change must not create a second revision.
func TestPushIsIdempotentOnChangeID(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	now := time.Now().UTC()
	ch := upsert("dup-1", "dn-2", 0, now, `{"qty":1}`)

	first, err := applyPush(ctx, s, "node-a", []models.Change{ch}, models.StrategyLastWriteWins, nil)
	if err != nil {
		t.Fatalf("first push: %v", err)
	}
	second, err := applyPush(ctx, s, "node-a", []models.Change{ch}, models.StrategyLastWriteWins, nil)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if second[0].Outcome != models.OutcomeDuplicate {
		t.Fatalf("replay outcome = %q, want duplicate", second[0].Outcome)
	}
	res, _ := s.GetResource(ctx, "delivery_note", "dn-2")
	if res.Revision != first[0].Revision {
		t.Fatalf("replay bumped revision to %d, want %d", res.Revision, first[0].Revision)
	}
}

func TestConflictIsParkedAndResolvable(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	registerNode(t, s, "node-b")
	sink := &capturingSink{}
	now := time.Now().UTC()

	if _, err := applyPush(ctx, s, "node-a",
		[]models.Change{upsert("a1", "dn-3", 0, now, `{"qty":10}`)},
		models.StrategyManual, sink); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// node-b edited the same record believing it was still new.
	out, err := applyPush(ctx, s, "node-b",
		[]models.Change{upsert("b1", "dn-3", 0, now.Add(time.Minute), `{"qty":99}`)},
		models.StrategyManual, sink)
	if err != nil {
		t.Fatalf("conflicting push: %v", err)
	}
	if out[0].Outcome != models.OutcomeConflictPending || out[0].ConflictID == "" {
		t.Fatalf("expected a parked conflict, got %+v", out[0])
	}

	pending, err := s.ListConflicts(ctx, "pending", 10)
	if err != nil {
		t.Fatalf("list conflicts: %v", err)
	}
	if len(pending) != 1 {
		t.Fatalf("pending conflicts = %d, want 1", len(pending))
	}

	// The central record must be untouched while the conflict is unresolved.
	before, _ := s.GetResource(ctx, "delivery_note", "dn-3")
	if before.Revision != 1 {
		t.Fatalf("parked conflict changed the record: %+v", before)
	}

	resolved, err := s.ResolveConflict(ctx, out[0].ConflictID, models.ResolveKeepNode, nil, "tester", sink)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if resolved.State != models.ConflictResolved || resolved.Resolution == nil {
		t.Fatalf("resolved conflict = %+v", resolved)
	}

	after, _ := s.GetResource(ctx, "delivery_note", "dn-3")
	if after.Revision != 2 {
		t.Fatalf("keep_node should have written a new revision, got %d", after.Revision)
	}
	if resolved.Scope["site"] != "KAM-01" || resolved.SchemaVersion != 1 {
		t.Fatalf("conflict lost the change's scope or version: %+v", resolved)
	}
	// The resolution's log entry keeps the scope, so the site still gets it.
	registerNode(t, s, "node-c")
	setScope(t, s, "node-c", "site", "KAM-01")
	entries, err := s.Pull(ctx, 0, 100, "node-c")
	if err != nil {
		t.Fatalf("pull: %v", err)
	}
	if len(entries) != 2 || entries[1].Revision != 2 || string(entries[1].Payload) != `{"qty": 99}` {
		t.Fatalf("pull after resolve = %+v, want the seed and the resolution", entries)
	}

	// Resolving twice must fail rather than write another revision.
	if _, err := s.ResolveConflict(ctx, out[0].ConflictID, models.ResolveKeepNode, nil, "tester", sink); err == nil {
		t.Fatal("expected the second resolve to be rejected")
	}
}

func TestResolveKeepServerLeavesRecordUnchanged(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	registerNode(t, s, "node-b")
	now := time.Now().UTC()

	_, _ = applyPush(ctx, s, "node-a", []models.Change{upsert("a1", "dn-4", 0, now, `{"v":1}`)}, models.StrategyManual, nil)
	out, _ := applyPush(ctx, s, "node-b", []models.Change{upsert("b1", "dn-4", 0, now, `{"v":2}`)}, models.StrategyManual, nil)

	if _, err := s.ResolveConflict(ctx, out[0].ConflictID, models.ResolveKeepServer, nil, "tester", nil); err != nil {
		t.Fatalf("resolve: %v", err)
	}
	res, _ := s.GetResource(ctx, "delivery_note", "dn-4")
	if res.Revision != 1 {
		t.Fatalf("keep_server must not write a revision, got %d", res.Revision)
	}
}

// The outbox row must be written in the same transaction as the change.
func TestEventsAreEnqueuedTransactionally(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	s := store.New(pool)
	registerNode(t, s, "node-a")
	sink := &capturingSink{}

	if _, err := applyPush(ctx, s, "node-a",
		[]models.Change{upsert("c1", "dn-5", 0, time.Now().UTC(), `{}`)},
		models.StrategyLastWriteWins, sink); err != nil {
		t.Fatalf("push: %v", err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM federation_event_outbox`).Scan(&n); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if n != 1 {
		t.Fatalf("outbox rows = %d, want 1", n)
	}
}

func TestSuspendedNodeCannotPush(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	if _, err := s.SetNodeStatus(ctx, "node-a", models.NodeSuspended); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	_, err := applyPush(ctx, s, "node-a",
		[]models.Change{upsert("c1", "dn-6", 0, time.Now().UTC(), `{}`)},
		models.StrategyLastWriteWins, nil)
	if err == nil {
		t.Fatal("suspended node was allowed to push")
	}

	// Re-registering must not clear the suspension.
	registerNode(t, s, "node-a")
	node, _ := s.GetNode(ctx, "node-a")
	if node.Status != models.NodeSuspended {
		t.Fatalf("re-registration un-suspended the node: %s", node.Status)
	}
}

func TestAckCursorOnlyMovesForward(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	if err := s.AckCursor(ctx, "node-a", 10); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if err := s.AckCursor(ctx, "node-a", 4); err != nil {
		t.Fatalf("ack rewind: %v", err)
	}
	node, _ := s.GetNode(ctx, "node-a")
	if node.LastCursor != 10 {
		t.Fatalf("cursor rewound to %d, want 10", node.LastCursor)
	}
}

func TestDeleteMarksResourceDeleted(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	now := time.Now().UTC()

	_, _ = applyPush(ctx, s, "node-a", []models.Change{upsert("c1", "dn-7", 0, now, `{"v":1}`)}, models.StrategyLastWriteWins, nil)
	del := models.Change{
		ChangeID: "c2", ResourceType: "delivery_note", ResourceID: "dn-7",
		Op: models.OpDelete, BaseRevision: 1, UpdatedAt: now.Add(time.Minute),
		Scope: map[string]string{"site": "KAM-01"}, // deletes must reach the site too
	}
	out, err := applyPush(ctx, s, "node-a", []models.Change{del}, models.StrategyLastWriteWins, nil)
	if err != nil {
		t.Fatalf("delete push: %v", err)
	}
	if out[0].Outcome != models.OutcomeApplied {
		t.Fatalf("delete outcome = %q", out[0].Outcome)
	}
	res, _ := s.GetResource(ctx, "delivery_note", "dn-7")
	if !res.Deleted || res.Revision != 2 {
		t.Fatalf("resource after delete = %+v", res)
	}
}

func TestStatsReflectState(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	registerNode(t, s, "node-b")
	now := time.Now().UTC()
	_, _ = applyPush(ctx, s, "node-a", []models.Change{upsert("a1", "dn-8", 0, now, `{}`)}, models.StrategyManual, nil)
	_, _ = applyPush(ctx, s, "node-b", []models.Change{upsert("b1", "dn-8", 0, now, `{}`)}, models.StrategyManual, nil)

	st, err := s.Stats(ctx)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if st.Nodes != 2 || st.Resources != 1 || st.PendingConflicts != 1 || st.LatestCursor == 0 {
		t.Fatalf("stats = %+v", st)
	}
}

// Rejected changes must still be recorded, or a node that resends a malformed
// change would be re-validated forever instead of being told it is a duplicate.
func TestInvalidChangeIsRejectedNotFatal(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	bad := models.Change{ChangeID: "", ResourceType: "", ResourceID: ""}
	out, err := applyPush(ctx, s, "node-a", []models.Change{bad}, models.StrategyLastWriteWins, nil)
	if err != nil {
		t.Fatalf("invalid change should not fail the whole push: %v", err)
	}
	if out[0].Outcome != models.OutcomeRejected {
		t.Fatalf("outcome = %q, want rejected", out[0].Outcome)
	}
}

// ---------------------------------------------------------------- node binding

func TestFirstRegistrationBindsNodeToCaller(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	n, err := s.RegisterNode(ctx, models.Node{NodeID: "node-a", OwnerPrincipal: "client:edge-a"})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if n.OwnerPrincipal != "client:edge-a" {
		t.Fatalf("owner = %q, want client:edge-a", n.OwnerPrincipal)
	}
	got, _ := s.GetNode(ctx, "node-a")
	if err := store.CheckOwner(got, "client:edge-a"); err != nil {
		t.Fatalf("owner check on stored row: %v", err)
	}
	// Heartbeats by the owner keep working.
	if _, err := s.RegisterNode(ctx, models.Node{NodeID: "node-a", OwnerPrincipal: "client:edge-a"}); err != nil {
		t.Fatalf("owner re-register: %v", err)
	}
}

func TestRegisterRefusesNodeOwnedByAnotherPrincipal(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	if _, err := s.RegisterNode(ctx, models.Node{NodeID: "node-a", Name: "Kampala depot", OwnerPrincipal: "client:edge-a"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	before, _ := s.GetNode(ctx, "node-a")

	_, err := s.RegisterNode(ctx, models.Node{NodeID: "node-a", Name: "hijacked", Kind: "evil", OwnerPrincipal: "client:edge-b"})
	if !errors.Is(err, store.ErrNodeOwnedByOther) {
		t.Fatalf("register by other principal: err = %v, want ErrNodeOwnedByOther", err)
	}
	after, _ := s.GetNode(ctx, "node-a")
	if after.OwnerPrincipal != "client:edge-a" || after.Name != "Kampala depot" || after.Kind != before.Kind ||
		!after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatalf("refused registration still changed the row: before %+v after %+v", before, after)
	}
}

func TestRegisterRequiresOwner(t *testing.T) {
	s := store.New(testPool(t))
	if _, err := s.RegisterNode(context.Background(), models.Node{NodeID: "node-a"}); err == nil {
		t.Fatal("registered a node with no owner principal")
	}
}

// A row from before migration 0002 has an empty owner_principal. It is refused for
// sync until registered again, and the next registration binds it.
func TestLegacyUnboundNodeIsBoundOnNextRegister(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	s := store.New(pool)
	if _, err := pool.Exec(ctx, `INSERT INTO federation_nodes (node_id, name, kind, last_cursor) VALUES ('legacy', 'Old depot', 'depot-node', 7)`); err != nil {
		t.Fatalf("seed legacy row: %v", err)
	}
	n, err := s.GetNode(ctx, "legacy")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if n.OwnerPrincipal != "" {
		t.Fatalf("legacy row owner = %q, want the column default ''", n.OwnerPrincipal)
	}
	if err := store.CheckOwner(n, "client:edge-a"); !errors.Is(err, store.ErrNodeUnbound) {
		t.Fatalf("unbound check = %v, want ErrNodeUnbound", err)
	}

	bound, err := s.RegisterNode(ctx, models.Node{NodeID: "legacy", OwnerPrincipal: "client:edge-a"})
	if err != nil {
		t.Fatalf("bind legacy: %v", err)
	}
	if bound.OwnerPrincipal != "client:edge-a" || bound.LastCursor != 7 || bound.Name != "Old depot" {
		t.Fatalf("binding lost state: %+v", bound)
	}
	if _, err := s.RegisterNode(ctx, models.Node{NodeID: "legacy", OwnerPrincipal: "client:edge-b"}); !errors.Is(err, store.ErrNodeOwnedByOther) {
		t.Fatalf("second claimant: err = %v, want ErrNodeOwnedByOther", err)
	}
}

func TestReleaseLetsNewCredentialsRebind(t *testing.T) {
	ctx := context.Background()
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	if err := s.AckCursor(ctx, "node-a", 5); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if _, err := s.SetNodeStatus(ctx, "node-a", models.NodeSuspended); err != nil {
		t.Fatalf("suspend: %v", err)
	}

	released, err := s.ReleaseNode(ctx, "node-a")
	if err != nil {
		t.Fatalf("release: %v", err)
	}
	if released.OwnerPrincipal != "" || released.LastCursor != 5 || released.Status != models.NodeSuspended {
		t.Fatalf("release changed more than the owner: %+v", released)
	}
	rebound, err := s.RegisterNode(ctx, models.Node{NodeID: "node-a", OwnerPrincipal: "client:rotated"})
	if err != nil {
		t.Fatalf("rebind: %v", err)
	}
	if rebound.OwnerPrincipal != "client:rotated" || rebound.Status != models.NodeSuspended {
		t.Fatalf("rebind = %+v, want new owner and status kept", rebound)
	}
	if _, err := s.ReleaseNode(ctx, "nope"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("release unknown node: %v, want ErrNotFound", err)
	}
}

func TestListNodesReturnsOwner(t *testing.T) {
	s := store.New(testPool(t))
	registerNode(t, s, "node-a")
	nodes, err := s.ListNodes(context.Background())
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(nodes) != 1 || nodes[0].OwnerPrincipal != "client:node-a" {
		t.Fatalf("nodes = %+v", nodes)
	}
}

// TestMigrateIgnoresSharedPublicLedger reproduces production: the shared
// database's public schema already has another service's schema_migrations,
// with other columns and rows. The gateway's migrations must ignore it and
// build everything in the federation schema.
func TestMigrateIgnoresSharedPublicLedger(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DROP TABLE IF EXISTS public.schema_migrations`)
	})
	for _, q := range []string{
		`DROP SCHEMA federation CASCADE`,
		`DROP TABLE IF EXISTS public.schema_migrations`,
		`CREATE TABLE public.schema_migrations (version BIGINT PRIMARY KEY, dirty BOOLEAN NOT NULL)`,
		`INSERT INTO public.schema_migrations VALUES (1, false), (20240101, false)`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	applied, err := migrate.Up(ctx, pool, fgdb.Migrations())
	if err != nil {
		t.Fatalf("migrate with a foreign public.schema_migrations: %v", err)
	}
	if len(applied) == 0 {
		t.Fatal("expected migrations to apply into a fresh federation schema")
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'federation' AND table_name IN ('federation_nodes', 'federation_log', 'schema_migrations')`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("federation schema has %d of the 3 expected tables", n)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'public' AND table_name LIKE 'federation_%'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d federation tables leaked into public", n)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM public.schema_migrations`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("public ledger touched: n=%d err=%v", n, err)
	}
}
