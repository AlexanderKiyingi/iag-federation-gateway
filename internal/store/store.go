// Package store persists federation state in Postgres.
//
// The gateway has no in-memory mode: it is the authoritative record of what
// every edge node has synced, and losing that on restart would silently
// re-apply or drop changes. A durable store is a correctness requirement here,
// not a deployment preference.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/iag/federation-gateway/internal/events"
	"github.com/iag/federation-gateway/internal/federation"
	"github.com/iag/federation-gateway/internal/livepull"
	"github.com/iag/federation-gateway/internal/models"
)

// Event types emitted by the store, aliased so call sites read locally while
// the canonical names stay owned by the events package.
const (
	EventChangeApplied    = events.TypeChangeApplied
	EventConflictDetected = events.TypeConflictDetected
	EventConflictResolved = events.TypeConflictResolved
)

// ErrNotFound is returned when a requested row does not exist.
var ErrNotFound = errors.New("not found")

// ErrNodeNotAllowed is returned when a suspended/unknown node attempts a push.
var ErrNodeNotAllowed = errors.New("node not permitted to sync")

// ErrNodeOwnedByOther is returned when a node is bound to a different principal
// than the caller's.
var ErrNodeOwnedByOther = errors.New("node is registered to a different principal")

// ErrNodeUnbound is returned when a node has no owning principal yet (a row from
// before node binding, or one an operator released). It must be registered
// again before it can sync.
var ErrNodeUnbound = errors.New("node is not bound to a principal; register it first")

// Store is the Postgres-backed federation store.
type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Ping supports the readiness probe.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// ---------------------------------------------------------------- nodes

// RegisterNode upserts a node and stamps it as seen. Registration is
// idempotent: a node calls this on every boot and heartbeat.
//
// n.OwnerPrincipal is the authenticated caller and is required. The first
// registration binds the node to it; a node that is already bound to a
// different principal is left untouched and ErrNodeOwnedByOther is returned,
// so one service account cannot take over (or heartbeat on behalf of) another's
// node. An unbound node (owner_principal = ”) is bound by whoever registers it
// next. The ownership test lives in the upsert's WHERE clause, so two callers
// racing to register the same node cannot both win.
//
// Status is deliberately not reset on re-registration — a suspended node must
// not be able to un-suspend itself simply by restarting.
func (s *Store) RegisterNode(ctx context.Context, n models.Node) (models.Node, error) {
	if n.OwnerPrincipal == "" {
		return models.Node{}, errors.New("register node: owner principal is required")
	}
	row := s.pool.QueryRow(ctx, `
		INSERT INTO federation_nodes (node_id, name, kind, owner_principal, last_seen_at)
		VALUES ($1, $2, $3, $4, NOW())
		ON CONFLICT (node_id) DO UPDATE
		SET name            = COALESCE(NULLIF(EXCLUDED.name, ''), federation_nodes.name),
		    kind            = COALESCE(NULLIF(EXCLUDED.kind, 'unknown'), federation_nodes.kind),
		    owner_principal = EXCLUDED.owner_principal,
		    last_seen_at    = NOW(),
		    updated_at      = NOW()
		WHERE federation_nodes.owner_principal IN ('', EXCLUDED.owner_principal)
		RETURNING `+nodeColumns,
		n.NodeID, n.Name, defaultKind(n.Kind), n.OwnerPrincipal)
	node, err := scanNode(row)
	if errors.Is(err, pgx.ErrNoRows) {
		// The row exists (otherwise the INSERT would have returned it) but the
		// WHERE clause refused the update: someone else owns this node.
		return models.Node{}, ErrNodeOwnedByOther
	}
	return node, err
}

// CheckOwner reports whether principal may sync as node n: nil when n is bound
// to principal, ErrNodeUnbound when n has no owner yet, ErrNodeOwnedByOther
// otherwise. An empty principal never matches.
func CheckOwner(n models.Node, principal string) error {
	switch {
	case n.OwnerPrincipal == "":
		return ErrNodeUnbound
	case principal == "" || n.OwnerPrincipal != principal:
		return ErrNodeOwnedByOther
	}
	return nil
}

// ReleaseNode clears a node's owner so the next registration can bind it. It
// is the operator's way out when a node's credentials change (a new client id
// would otherwise be locked out of its own node). Status, cursor and history
// are kept.
func (s *Store) ReleaseNode(ctx context.Context, nodeID string) (models.Node, error) {
	row := s.pool.QueryRow(ctx, `
		UPDATE federation_nodes SET owner_principal = '', updated_at = NOW()
		WHERE node_id = $1
		RETURNING `+nodeColumns, nodeID)
	n, err := scanNode(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Node{}, ErrNotFound
	}
	return n, err
}

func defaultKind(k string) string {
	if k == "" {
		return "unknown"
	}
	return k
}

func (s *Store) GetNode(ctx context.Context, nodeID string) (models.Node, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT `+nodeColumns+`
		FROM federation_nodes WHERE node_id = $1`, nodeID)
	n, err := scanNode(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Node{}, ErrNotFound
	}
	return n, err
}

func (s *Store) ListNodes(ctx context.Context) ([]models.Node, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+nodeColumns+`
		FROM federation_nodes ORDER BY node_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []models.Node{}
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// SetNodeStatus suspends or reactivates a node.
func (s *Store) SetNodeStatus(ctx context.Context, nodeID string, status models.NodeStatus) (models.Node, error) {
	row := s.pool.QueryRow(ctx, `
		UPDATE federation_nodes SET status = $2, updated_at = NOW()
		WHERE node_id = $1
		RETURNING `+nodeColumns,
		nodeID, string(status))
	n, err := scanNode(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Node{}, ErrNotFound
	}
	return n, err
}

// AckCursor records how far a node has consumed the log. It only ever moves
// forward: a node replaying an old pull must not rewind its own watermark.
func (s *Store) AckCursor(ctx context.Context, nodeID string, cursor int64) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE federation_nodes
		SET last_cursor = GREATEST(last_cursor, $2), last_seen_at = NOW(), updated_at = NOW()
		WHERE node_id = $1`, nodeID, cursor)
	return err
}

// ---------------------------------------------------------------- node seq

// EventNodeSeqSet is announced when an operator sets a node's seq by hand.
const EventNodeSeqSet = events.TypeNodeSeqSet

// ErrInvalidSeq is returned for a negative lastPushSeq.
var ErrInvalidSeq = errors.New("lastPushSeq must be 0 or more")

// SetNodeLastPushSeq sets the last settled seq for a node, so its next change
// must carry lastPushSeq+1. It is for a rebuilt node whose counter restarted,
// or a node joining with its own counter already running. The operator is
// recorded on the node (seq_set_by, seq_set_at) and in an outbox event, in the
// same transaction as the change.
//
// Lowering it is allowed: a resent changeId that was already settled is still
// answered as a duplicate, because replay is keyed on changeId, not seq.
func (s *Store) SetNodeLastPushSeq(ctx context.Context, nodeID string, lastPushSeq int64, actor string, events eventSink) (models.Node, error) {
	if lastPushSeq < 0 {
		return models.Node{}, ErrInvalidSeq
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return models.Node{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var previous int64
	err = tx.QueryRow(ctx, `SELECT last_push_seq FROM federation_nodes WHERE node_id = $1 FOR UPDATE`, nodeID).Scan(&previous)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Node{}, ErrNotFound
	}
	if err != nil {
		return models.Node{}, err
	}
	n, err := scanNode(tx.QueryRow(ctx, `
		UPDATE federation_nodes
		SET last_push_seq = $2, seq_set_by = $3, seq_set_at = NOW(), updated_at = NOW()
		WHERE node_id = $1
		RETURNING `+nodeColumns, nodeID, lastPushSeq, actor))
	if err != nil {
		return models.Node{}, err
	}
	if events != nil {
		if err := events.EnqueueTx(ctx, tx, EventNodeSeqSet, nodeID, map[string]any{
			"nodeId":              nodeID,
			"previousLastPushSeq": previous,
			"lastPushSeq":         lastPushSeq,
			"setBy":               actor,
		}); err != nil {
			return models.Node{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return models.Node{}, err
	}
	return n, nil
}

// ---------------------------------------------------------------- node scope

// ErrInvalidScope is returned when a scope tag has an empty key or value.
var ErrInvalidScope = errors.New("scope tags need a non-empty key and value")

// NormalizeScopeTags lowercases keys, trims both sides and drops duplicates.
// It fails on an empty key or value rather than silently dropping the tag.
func NormalizeScopeTags(tags []models.ScopeTag) ([]models.ScopeTag, error) {
	seen := map[models.ScopeTag]bool{}
	out := make([]models.ScopeTag, 0, len(tags))
	for _, t := range tags {
		t.Key = strings.ToLower(strings.TrimSpace(t.Key))
		t.Value = strings.TrimSpace(t.Value)
		if t.Key == "" || t.Value == "" {
			return nil, ErrInvalidScope
		}
		if seen[t] {
			continue
		}
		seen[t] = true
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key != out[j].Key {
			return out[i].Key < out[j].Key
		}
		return out[i].Value < out[j].Value
	})
	return out, nil
}

// SetNodeScope replaces a node's scope rows with tags, in one transaction.
// An empty list clears the scope, after which the node pulls nothing.
func (s *Store) SetNodeScope(ctx context.Context, nodeID string, tags []models.ScopeTag) ([]models.ScopeTag, error) {
	tags, err := NormalizeScopeTags(tags)
	if err != nil {
		return nil, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var one int
	err = tx.QueryRow(ctx, `SELECT 1 FROM federation_nodes WHERE node_id = $1 FOR UPDATE`, nodeID).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM federation_node_scope WHERE node_id = $1`, nodeID); err != nil {
		return nil, err
	}
	for _, t := range tags {
		if _, err := tx.Exec(ctx, `
			INSERT INTO federation_node_scope (node_id, scope_key, scope_value)
			VALUES ($1, $2, $3)`, nodeID, t.Key, t.Value); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return tags, nil
}

// ListNodeScope returns a node's scope rows, ErrNotFound for an unknown node.
func (s *Store) ListNodeScope(ctx context.Context, nodeID string) ([]models.ScopeTag, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT s.scope_key, s.scope_value
		FROM federation_nodes n
		LEFT JOIN federation_node_scope s ON s.node_id = n.node_id
		WHERE n.node_id = $1
		ORDER BY s.scope_key, s.scope_value`, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	found := false
	out := []models.ScopeTag{}
	for rows.Next() {
		found = true
		var k, v *string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		if k != nil && v != nil {
			out = append(out, models.ScopeTag{Key: *k, Value: *v})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotFound
	}
	return out, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

// nodeColumns is the column list scanNode expects, in order.
const nodeColumns = `id, node_id, name, kind, status, owner_principal, last_seen_at, last_cursor, last_push_seq, COALESCE(seq_set_by, ''), seq_set_at, registered_at, updated_at`

func scanNode(r rowScanner) (models.Node, error) {
	var n models.Node
	var status string
	err := r.Scan(&n.ID, &n.NodeID, &n.Name, &n.Kind, &status, &n.OwnerPrincipal,
		&n.LastSeenAt, &n.LastCursor, &n.LastPushSeq, &n.SeqSetBy, &n.SeqSetAt, &n.RegisteredAt, &n.UpdatedAt)
	n.Status = models.NodeStatus(status)
	return n, err
}

// ---------------------------------------------------------------- resources

func (s *Store) GetResource(ctx context.Context, resourceType, resourceID string) (models.Resource, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT resource_type, resource_id, revision, payload, deleted,
		       origin_node_id, origin_stamp_at, updated_at
		FROM federation_resources WHERE resource_type = $1 AND resource_id = $2`,
		resourceType, resourceID)
	var r models.Resource
	err := row.Scan(&r.ResourceType, &r.ResourceID, &r.Revision, &r.Payload, &r.Deleted,
		&r.OriginNodeID, &r.OriginStampAt, &r.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Resource{}, ErrNotFound
	}
	return r, err
}

// ---------------------------------------------------------------- push

// eventSink receives events enqueued inside the same transaction as the change
// they describe, so an applied change can never fail to announce itself.
type eventSink interface {
	EnqueueTx(ctx context.Context, tx pgx.Tx, eventType, key string, payload any) error
}

// ApplyPush arbitrates and applies a batch of changes from one node.
//
// Each change runs in its own transaction. A push is a batch for transport
// efficiency, not an atomic unit: partial success is the expected outcome when
// some rows conflict, and one parked conflict must not roll back the changes
// that merged cleanly. Per-change results tell the node exactly what happened.
//
// Changes are settled in the node's seq order, whatever order the batch lists
// them in; results come back in the batch's order. A change past a gap in the
// node's seq is held (held_out_of_order) and nothing about it is recorded, and
// so is every later change, until the missing one arrives.
//
// policies decides, per resource type, whether a change is accepted and how a
// conflict on it is settled.
func (s *Store) ApplyPush(
	ctx context.Context,
	nodeID string,
	changes []models.Change,
	policies federation.Policies,
	events eventSink,
) ([]models.PushResult, error) {
	node, err := s.GetNode(ctx, nodeID)
	if err != nil {
		return nil, err
	}
	if !node.CanPush() {
		return nil, fmt.Errorf("%w: node %s is %s", ErrNodeNotAllowed, nodeID, node.Status)
	}

	order := make([]int, len(changes))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool { return changes[order[a]].Seq < changes[order[b]].Seq })

	results := make([]models.PushResult, len(changes))
	for _, i := range order {
		ch := changes[i]
		ch.Normalize()
		res, err := s.applyOne(ctx, nodeID, ch, policies, events)
		if err != nil {
			return nil, err
		}
		results[i] = res
	}
	return results, nil
}

func (s *Store) applyOne(
	ctx context.Context,
	nodeID string,
	ch models.Change,
	policies federation.Policies,
	events eventSink,
) (models.PushResult, error) {
	if ch.ChangeID == "" || ch.ResourceType == "" || ch.ResourceID == "" {
		return models.PushResult{
			ChangeID: ch.ChangeID, Outcome: models.OutcomeRejected,
			Reason: "changeId, resourceType and resourceId are required",
		}, nil
	}
	if !ch.Op.Valid() {
		return models.PushResult{
			ChangeID: ch.ChangeID, Outcome: models.OutcomeRejected,
			Reason: "op must be upsert or delete",
		}, nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return models.PushResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Lock the node row first: it serialises a node's own pushes, so two
	// concurrent requests cannot both settle the same seq.
	var lastSeq int64
	if err := tx.QueryRow(ctx, `
		SELECT last_push_seq FROM federation_nodes WHERE node_id = $1 FOR UPDATE`,
		nodeID).Scan(&lastSeq); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return models.PushResult{}, ErrNotFound
		}
		return models.PushResult{}, err
	}

	// Idempotency next: a node that never saw our ack will resend, and a
	// known changeId is a replay whatever seq it carries.
	if prior, ok, err := priorOutcome(ctx, tx, nodeID, ch.ChangeID); err != nil {
		return models.PushResult{}, err
	} else if ok {
		prior.Outcome = models.OutcomeDuplicate
		prior.Seq = ch.Seq
		return prior, nil
	}

	// Order. Nothing is recorded for a change that is not next in line, so
	// the node can send it again once the gap is filled.
	switch federation.CheckSeq(ch.Seq, lastSeq) {
	case federation.SeqMissing:
		return models.PushResult{
			ChangeID: ch.ChangeID, Outcome: models.OutcomeRejected, ExpectedSeq: lastSeq + 1,
			Reason: "seq is required: a positive per-node counter with no gaps",
		}, nil
	case federation.SeqGap:
		return models.PushResult{
			ChangeID: ch.ChangeID, Outcome: models.OutcomeHeldOutOfOrder,
			Seq: ch.Seq, ExpectedSeq: lastSeq + 1,
			Reason: fmt.Sprintf("seq %d arrived before seq %d; send the missing change(s), then resend this one", ch.Seq, lastSeq+1),
		}, nil
	case federation.SeqReused:
		return models.PushResult{
			ChangeID: ch.ChangeID, Outcome: models.OutcomeRejected,
			Seq: ch.Seq, ExpectedSeq: lastSeq + 1,
			Reason: fmt.Sprintf("seq %d was already used by a different changeId; the next seq is %d", ch.Seq, lastSeq+1),
		}, nil
	}

	// The change is next in line. A version mismatch is a hold, like a gap:
	// nothing is recorded and the seq is not used up, so this change and the
	// node's later ones wait and the same changeId is processed normally when
	// resent. Anything else below settles the seq.
	admit := policies.Admit(ch)
	if admit.Held() {
		return models.PushResult{
			ChangeID: ch.ChangeID, Outcome: admit.Outcome, Reason: admit.Reason,
			Seq: ch.Seq, ExpectedSeq: lastSeq + 1,
		}, nil
	}
	if !admit.Admitted() {
		result := models.PushResult{ChangeID: ch.ChangeID, Outcome: admit.Outcome, Reason: admit.Reason, Seq: ch.Seq}
		return s.settle(ctx, tx, nodeID, ch.Seq, result)
	}
	ch = admit.Change

	// Lock the resource row so two nodes pushing the same key serialise.
	current, exists, err := lockResource(ctx, tx, ch.ResourceType, ch.ResourceID)
	if err != nil {
		return models.PushResult{}, err
	}

	decision := federation.Decide(nodeID, ch, current, exists, admit.Policy.Strategy)
	result := models.PushResult{
		ChangeID: ch.ChangeID, Outcome: decision.Outcome(), Reason: decision.Reason,
		Seq: ch.Seq, SchemaVersion: ch.SchemaVersion,
	}

	switch decision.Verdict {
	case federation.Apply:
		rev, cursor, err := applyChange(ctx, tx, nodeID, ch, current, exists)
		if err != nil {
			return models.PushResult{}, err
		}
		result.Revision, result.Cursor = rev, cursor
		if events != nil {
			_ = events.EnqueueTx(ctx, tx, EventChangeApplied, ch.ResourceType+"/"+ch.ResourceID, map[string]any{
				"resourceType": ch.ResourceType,
				"resourceId":   ch.ResourceID,
				"op":           string(ch.Op),
				"revision":     rev,
				"cursor":       cursor,
				"nodeId":       nodeID,
				"conflicted":   decision.Conflicted,
			})
		}

	case federation.Park:
		conflictID, err := recordConflict(ctx, tx, nodeID, ch, current)
		if err != nil {
			return models.PushResult{}, err
		}
		result.ConflictID = conflictID
		result.Revision = current.Revision
		if events != nil {
			_ = events.EnqueueTx(ctx, tx, EventConflictDetected, ch.ResourceType+"/"+ch.ResourceID, map[string]any{
				"conflictId":     conflictID,
				"resourceType":   ch.ResourceType,
				"resourceId":     ch.ResourceID,
				"nodeId":         nodeID,
				"baseRevision":   ch.BaseRevision,
				"serverRevision": current.Revision,
			})
		}

	case federation.Discard:
		result.Revision = current.Revision
	}

	return s.settle(ctx, tx, nodeID, ch.Seq, result)
}

// settle records a change's final outcome, advances the node's seq and
// commits.
func (s *Store) settle(ctx context.Context, tx pgx.Tx, nodeID string, seq int64, result models.PushResult) (models.PushResult, error) {
	if err := recordChange(ctx, tx, nodeID, result.ChangeID, result); err != nil {
		return models.PushResult{}, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE federation_nodes SET last_push_seq = $2, last_seen_at = NOW(), updated_at = NOW()
		WHERE node_id = $1`, nodeID, seq); err != nil {
		return models.PushResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return models.PushResult{}, err
	}
	return result, nil
}

// scopeJSON encodes scope tags for a jsonb column; no tags is '{}', never null.
func scopeJSON(scope map[string]string) ([]byte, error) {
	if len(scope) == 0 {
		return []byte(`{}`), nil
	}
	return json.Marshal(scope)
}

// schemaVersionOrOne reads an unset version as 1.
func schemaVersionOrOne(v int) int {
	if v <= 0 {
		return 1
	}
	return v
}

func priorOutcome(ctx context.Context, tx pgx.Tx, nodeID, changeID string) (models.PushResult, bool, error) {
	row := tx.QueryRow(ctx, `
		SELECT outcome, COALESCE(revision, 0), COALESCE(cursor, 0), COALESCE(conflict_id::text, '')
		FROM federation_changes WHERE node_id = $1 AND change_id = $2`, nodeID, changeID)
	var r models.PushResult
	var outcome string
	err := row.Scan(&outcome, &r.Revision, &r.Cursor, &r.ConflictID)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.PushResult{}, false, nil
	}
	if err != nil {
		return models.PushResult{}, false, err
	}
	r.ChangeID = changeID
	r.Reason = "already applied as " + outcome
	return r, true, nil
}

func lockResource(ctx context.Context, tx pgx.Tx, resourceType, resourceID string) (models.Resource, bool, error) {
	row := tx.QueryRow(ctx, `
		SELECT resource_type, resource_id, revision, payload, deleted,
		       origin_node_id, origin_stamp_at, updated_at
		FROM federation_resources
		WHERE resource_type = $1 AND resource_id = $2
		FOR UPDATE`, resourceType, resourceID)
	var r models.Resource
	err := row.Scan(&r.ResourceType, &r.ResourceID, &r.Revision, &r.Payload, &r.Deleted,
		&r.OriginNodeID, &r.OriginStampAt, &r.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Resource{}, false, nil
	}
	if err != nil {
		return models.Resource{}, false, err
	}
	return r, true, nil
}

// applyChange writes the new authoritative revision and appends to the log.
func applyChange(
	ctx context.Context, tx pgx.Tx, nodeID string,
	ch models.Change, current models.Resource, exists bool,
) (revision int64, cursor int64, err error) {
	payload := ch.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	deleted := ch.Op == models.OpDelete
	stamp := ch.UpdatedAt
	if stamp.IsZero() {
		stamp = time.Now().UTC()
	}

	if exists {
		revision = current.Revision + 1
		_, err = tx.Exec(ctx, `
			UPDATE federation_resources
			SET revision = $3, payload = $4::jsonb, deleted = $5,
			    origin_node_id = $6, origin_stamp_at = $7, updated_at = NOW()
			WHERE resource_type = $1 AND resource_id = $2`,
			ch.ResourceType, ch.ResourceID, revision, payload, deleted, nodeID, stamp)
	} else {
		revision = 1
		_, err = tx.Exec(ctx, `
			INSERT INTO federation_resources
			    (resource_type, resource_id, revision, payload, deleted, origin_node_id, origin_stamp_at)
			VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7)`,
			ch.ResourceType, ch.ResourceID, revision, payload, deleted, nodeID, stamp)
	}
	if err != nil {
		return 0, 0, err
	}

	scope, err := scopeJSON(ch.Scope)
	if err != nil {
		return 0, 0, err
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO federation_log
		    (resource_type, resource_id, op, revision, payload, origin_node_id, scope, schema_version)
		VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7::jsonb, $8)
		RETURNING cursor`,
		ch.ResourceType, ch.ResourceID, string(ch.Op), revision, payload, nodeID,
		string(scope), schemaVersionOrOne(ch.SchemaVersion)).Scan(&cursor)
	if err != nil {
		return 0, 0, err
	}
	if err := notifyLogWritten(ctx, tx, cursor); err != nil {
		return 0, 0, err
	}
	return revision, cursor, nil
}

// notifyLogWritten wakes long-polling pulls. It runs in the transaction that
// wrote the log row: Postgres delivers the notification only on commit, so a
// waiter is never woken for a row it cannot yet read, and a rolled-back write
// wakes no one. Every federation_log insert must call it.
func notifyLogWritten(ctx context.Context, tx pgx.Tx, cursor int64) error {
	_, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, livepull.Channel, fmt.Sprint(cursor))
	return err
}

func recordConflict(ctx context.Context, tx pgx.Tx, nodeID string, ch models.Change, current models.Resource) (string, error) {
	var id string
	serverPayload := current.Payload
	if len(serverPayload) == 0 {
		serverPayload = json.RawMessage(`{}`)
	}
	nodePayload := ch.Payload
	if len(nodePayload) == 0 {
		nodePayload = json.RawMessage(`{}`)
	}
	scope, err := scopeJSON(ch.Scope)
	if err != nil {
		return "", err
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO federation_conflicts
		    (resource_type, resource_id, node_id, change_id, op,
		     base_revision, server_revision, node_payload, server_payload,
		     scope, schema_version)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9::jsonb, $10::jsonb, $11)
		RETURNING id`,
		ch.ResourceType, ch.ResourceID, nodeID, ch.ChangeID, string(ch.Op),
		ch.BaseRevision, current.Revision, nodePayload, serverPayload,
		string(scope), schemaVersionOrOne(ch.SchemaVersion)).Scan(&id)
	return id, err
}

func recordChange(ctx context.Context, tx pgx.Tx, nodeID, changeID string, r models.PushResult) error {
	var conflictID any
	if r.ConflictID != "" {
		conflictID = r.ConflictID
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO federation_changes (node_id, change_id, outcome, revision, cursor, conflict_id)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (node_id, change_id) DO NOTHING`,
		nodeID, changeID, string(r.Outcome), nullableInt(r.Revision), nullableInt(r.Cursor), conflictID)
	return err
}

func nullableInt(v int64) any {
	if v == 0 {
		return nil
	}
	return v
}

// ---------------------------------------------------------------- pull

// Pull returns the log entries after the given cursor that nodeID should see.
//
// An entry is in the node's view when one of the entry's scope tags matches
// one of the node's federation_node_scope rows (a row with value '*' matches
// any value of its key). A node with no scope rows sees nothing.
//
// Entries the node itself authored are left out — a node has no use for its
// own writes echoed back, and replaying them would make it re-apply edits it
// already holds.
func (s *Store) Pull(ctx context.Context, after int64, limit int, nodeID string) ([]models.LogEntry, error) {
	if nodeID == "" {
		return nil, errors.New("pull: nodeID is required")
	}
	rows, err := s.pool.Query(ctx, `
		SELECT l.cursor, l.resource_type, l.resource_id, l.op, l.revision, l.payload,
		       l.origin_node_id, l.applied_at, l.schema_version, l.scope
		FROM federation_log l
		WHERE l.cursor > $1
		  AND l.origin_node_id <> $3
		  AND EXISTS (
		      SELECT 1 FROM federation_node_scope s
		      WHERE s.node_id = $3
		        AND (l.scope @> jsonb_build_object(s.scope_key, s.scope_value)
		             OR (s.scope_value = '*' AND l.scope ? s.scope_key)))
		ORDER BY l.cursor
		LIMIT $2`, after, limit, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []models.LogEntry{}
	for rows.Next() {
		var e models.LogEntry
		var op string
		if err := rows.Scan(&e.Cursor, &e.ResourceType, &e.ResourceID, &op,
			&e.Revision, &e.Payload, &e.OriginNodeID, &e.AppliedAt, &e.SchemaVersion, &e.Scope); err != nil {
			return nil, err
		}
		e.Op = models.ChangeOp(op)
		out = append(out, e)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------- conflicts

func (s *Store) ListConflicts(ctx context.Context, state string, limit int) ([]models.Conflict, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, resource_type, resource_id, node_id, change_id, op,
		       base_revision, server_revision, node_payload, server_payload,
		       state, resolution, COALESCE(resolved_by, ''), resolved_at, detected_at,
		       schema_version, scope
		FROM federation_conflicts
		WHERE ($1 = '' OR state = $1)
		ORDER BY detected_at DESC
		LIMIT $2`, state, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []models.Conflict{}
	for rows.Next() {
		c, err := scanConflict(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) GetConflict(ctx context.Context, id string) (models.Conflict, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT id, resource_type, resource_id, node_id, change_id, op,
		       base_revision, server_revision, node_payload, server_payload,
		       state, resolution, COALESCE(resolved_by, ''), resolved_at, detected_at,
		       schema_version, scope
		FROM federation_conflicts WHERE id = $1`, id)
	c, err := scanConflict(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Conflict{}, ErrNotFound
	}
	return c, err
}

func scanConflict(r rowScanner) (models.Conflict, error) {
	var c models.Conflict
	var op, state string
	var resolution *string
	err := r.Scan(&c.ID, &c.ResourceType, &c.ResourceID, &c.NodeID, &c.ChangeID, &op,
		&c.BaseRevision, &c.ServerRevision, &c.NodePayload, &c.ServerPayload,
		&state, &resolution, &c.ResolvedBy, &c.ResolvedAt, &c.DetectedAt,
		&c.SchemaVersion, &c.Scope)
	c.Op = models.ChangeOp(op)
	c.State = models.ConflictState(state)
	if resolution != nil {
		res := models.Resolution(*resolution)
		c.Resolution = &res
	}
	return c, err
}

// ResolveConflict settles a parked conflict and, where the resolution calls for
// it, writes the winning payload as a new authoritative revision.
//
// The whole settlement is one transaction: a conflict marked resolved while its
// payload failed to land would leave the record permanently diverged with no
// queue entry left to notice it.
func (s *Store) ResolveConflict(
	ctx context.Context, id string, resolution models.Resolution,
	mergedPayload json.RawMessage, actor string, events eventSink,
) (models.Conflict, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return models.Conflict{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	row := tx.QueryRow(ctx, `
		SELECT id, resource_type, resource_id, node_id, change_id, op,
		       base_revision, server_revision, node_payload, server_payload,
		       state, resolution, COALESCE(resolved_by, ''), resolved_at, detected_at,
		       schema_version, scope
		FROM federation_conflicts WHERE id = $1 FOR UPDATE`, id)
	c, err := scanConflict(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Conflict{}, ErrNotFound
	}
	if err != nil {
		return models.Conflict{}, err
	}
	if c.State == models.ConflictResolved {
		return c, fmt.Errorf("conflict %s is already resolved", id)
	}

	if resolution != models.ResolveKeepServer {
		payload := c.NodePayload
		if resolution == models.ResolveMerged {
			if len(mergedPayload) == 0 {
				return models.Conflict{}, errors.New("merged resolution requires a payload")
			}
			payload = mergedPayload
		}
		current, exists, err := lockResource(ctx, tx, c.ResourceType, c.ResourceID)
		if err != nil {
			return models.Conflict{}, err
		}
		ch := models.Change{
			ResourceType:  c.ResourceType,
			ResourceID:    c.ResourceID,
			Op:            c.Op,
			Payload:       payload,
			UpdatedAt:     time.Now().UTC(),
			SchemaVersion: c.SchemaVersion,
			Scope:         c.Scope,
		}
		if _, _, err := applyChange(ctx, tx, c.NodeID, ch, current, exists); err != nil {
			return models.Conflict{}, err
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE federation_conflicts
		SET state = 'resolved', resolution = $2, resolved_by = $3, resolved_at = NOW()
		WHERE id = $1`, id, string(resolution), actor); err != nil {
		return models.Conflict{}, err
	}

	if events != nil {
		_ = events.EnqueueTx(ctx, tx, EventConflictResolved, c.ResourceType+"/"+c.ResourceID, map[string]any{
			"conflictId":   c.ID,
			"resourceType": c.ResourceType,
			"resourceId":   c.ResourceID,
			"resolution":   string(resolution),
			"resolvedBy":   actor,
		})
	}

	if err := tx.Commit(ctx); err != nil {
		return models.Conflict{}, err
	}
	return s.GetConflict(ctx, id)
}

// ---------------------------------------------------------------- stats

func (s *Store) Stats(ctx context.Context) (models.SyncStats, error) {
	var st models.SyncStats
	err := s.pool.QueryRow(ctx, `
		SELECT
		  (SELECT COUNT(*) FROM federation_nodes),
		  (SELECT COUNT(*) FROM federation_nodes WHERE status = 'active'),
		  (SELECT COUNT(*) FROM federation_resources),
		  (SELECT COUNT(*) FROM federation_conflicts WHERE state = 'pending'),
		  (SELECT COUNT(*) FROM federation_conflicts WHERE state = 'resolved'),
		  (SELECT COALESCE(MAX(cursor), 0) FROM federation_log)`).
		Scan(&st.Nodes, &st.ActiveNodes, &st.Resources, &st.PendingConflicts, &st.ResolvedConflicts, &st.LatestCursor)
	return st, err
}
