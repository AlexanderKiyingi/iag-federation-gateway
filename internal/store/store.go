// Package store persists federation state in Postgres.
//
// The gateway has no in-memory mode: it is the authoritative record of what
// every edge node has synced, and losing that on restart would silently
// re-apply or drop changes. A durable store is a correctness requirement here,
// not a deployment preference.
package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/iag/federation-gateway/internal/applier"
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

	// Appliers sends changes of the types it lists to their owning services.
	// A type without one is kept in the central store only.
	Appliers applier.Registry
	// PushBudget bounds how long one push may spend settling changes (each
	// may call an owning service). Changes not reached in time get
	// retry_later. Zero means DefaultPushBudget.
	PushBudget time.Duration
}

// DefaultPushBudget leaves room inside the server's 30 s write timeout.
const DefaultPushBudget = 20 * time.Second

// ErrServiceUnavailable is returned by ResolveConflict when the owning
// service could not take the change now; the conflict stays pending.
var ErrServiceUnavailable = errors.New("owning service unavailable; try again")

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
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return models.Node{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	row := tx.QueryRow(ctx, `
		INSERT INTO federation_nodes (node_id, name, kind, owner_principal, site, last_seen_at)
		VALUES ($1, $2, $3, $4, $5, NOW())
		ON CONFLICT (node_id) DO UPDATE
		SET name            = COALESCE(NULLIF(EXCLUDED.name, ''), federation_nodes.name),
		    kind            = COALESCE(NULLIF(EXCLUDED.kind, 'unknown'), federation_nodes.kind),
		    owner_principal = EXCLUDED.owner_principal,
		    site            = COALESCE(NULLIF(EXCLUDED.site, ''), federation_nodes.site),
		    last_seen_at    = NOW(),
		    updated_at      = NOW()
		WHERE federation_nodes.owner_principal IN ('', EXCLUDED.owner_principal)
		RETURNING `+nodeColumns,
		n.NodeID, n.Name, defaultKind(n.Kind), n.OwnerPrincipal, n.Site)
	node, err := scanNode(row)
	if errors.Is(err, pgx.ErrNoRows) {
		// The row exists (otherwise the INSERT would have returned it) but the
		// WHERE clause refused the update: someone else owns this node.
		return models.Node{}, ErrNodeOwnedByOther
	}
	if err != nil {
		return models.Node{}, err
	}
	// A site claim becomes the node's claim scope row, replacing any earlier
	// one (the node moved). Admin rows are left alone.
	if n.Site != "" {
		if _, err := tx.Exec(ctx, `
			DELETE FROM federation_node_scope WHERE node_id = $1 AND source = 'claim'`, n.NodeID); err != nil {
			return models.Node{}, err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO federation_node_scope (node_id, scope_key, scope_value, source)
			VALUES ($1, 'site', $2, 'claim')
			ON CONFLICT (node_id, scope_key, scope_value) DO NOTHING`, n.NodeID, n.Site); err != nil {
			return models.Node{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return models.Node{}, err
	}
	return node, nil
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
		t.Source = ""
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

// SetNodeScope replaces a node's admin scope rows with tags, in one
// transaction. An empty list clears them, after which the node pulls only
// what its token's site claim (if any) gives it. The claim row written at
// registration is kept; naming the same row here makes it an admin row.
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
	if _, err := tx.Exec(ctx, `DELETE FROM federation_node_scope WHERE node_id = $1 AND source = 'admin'`, nodeID); err != nil {
		return nil, err
	}
	for _, t := range tags {
		if _, err := tx.Exec(ctx, `
			INSERT INTO federation_node_scope (node_id, scope_key, scope_value, source)
			VALUES ($1, $2, $3, 'admin')
			ON CONFLICT (node_id, scope_key, scope_value) DO UPDATE SET source = 'admin'`,
			nodeID, t.Key, t.Value); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.ListNodeScope(ctx, nodeID)
}

// ListNodeScope returns a node's scope rows, ErrNotFound for an unknown node.
func (s *Store) ListNodeScope(ctx context.Context, nodeID string) ([]models.ScopeTag, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT s.scope_key, s.scope_value, s.source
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
		var k, v, src *string
		if err := rows.Scan(&k, &v, &src); err != nil {
			return nil, err
		}
		if k != nil && v != nil {
			out = append(out, models.ScopeTag{Key: *k, Value: *v, Source: *src})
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
const nodeColumns = `id, node_id, name, kind, status, owner_principal, last_seen_at, last_cursor, last_push_seq, COALESCE(seq_set_by, ''), seq_set_at, registered_at, updated_at, site`

func scanNode(r rowScanner) (models.Node, error) {
	var n models.Node
	var status string
	err := r.Scan(&n.ID, &n.NodeID, &n.Name, &n.Kind, &status, &n.OwnerPrincipal,
		&n.LastSeenAt, &n.LastCursor, &n.LastPushSeq, &n.SeqSetBy, &n.SeqSetAt, &n.RegisteredAt, &n.UpdatedAt, &n.Site)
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

	budget := s.PushBudget
	if budget <= 0 {
		budget = DefaultPushBudget
	}
	deadline := time.Now().Add(budget)

	results := make([]models.PushResult, len(changes))
	for n, i := range order {
		ch := changes[i]
		ch.Normalize()
		ch.NodeID = nodeID
		// The first change is always attempted, so a slow service cannot stop
		// a node from making progress one change at a time.
		if n > 0 && time.Now().After(deadline) {
			// Not looked at, so not recorded and its seq not used: the node
			// resends it (and the changes after it) in its next push.
			results[i] = models.PushResult{
				ChangeID: ch.ChangeID, Outcome: models.OutcomeRetryLater, Seq: ch.Seq,
				Reason: "the push ran out of time before this change was reached; resend it",
			}
			continue
		}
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

	// A change that depends on an earlier one waits for it, and falls with it.
	if ch.ParentChangeID != "" && ch.ParentChangeID != ch.ChangeID {
		state, err := parentState(ctx, tx, nodeID, ch.ParentChangeID)
		if err != nil {
			return models.PushResult{}, err
		}
		switch state {
		case parentRejected:
			return s.settle(ctx, tx, nodeID, ch.Seq, models.PushResult{
				ChangeID: ch.ChangeID, Outcome: models.OutcomeRejected, Seq: ch.Seq,
				Reason: models.ReasonParentRejected,
			})
		case parentUnsettled:
			return models.PushResult{
				ChangeID: ch.ChangeID, Outcome: models.OutcomeHeldForParent,
				Seq: ch.Seq, ExpectedSeq: lastSeq + 1,
				Reason: fmt.Sprintf("parent change %s is not settled yet (not received, or parked as a conflict); held, resend this one after it settles", ch.ParentChangeID),
			}, nil
		}
	}

	ap, hasApplier := s.Appliers.For(ch.ResourceType)
	service := serviceName(admit.Policy, ch.ResourceType)
	if hasApplier {
		if reason := applierPrecheck(ch, service); reason != "" {
			return s.settle(ctx, tx, nodeID, ch.Seq, models.PushResult{
				ChangeID: ch.ChangeID, Outcome: models.OutcomeRejected, Reason: reason, Seq: ch.Seq,
			})
		}
	}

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
		// The change counts as applied only once its owning service has
		// taken it. The call runs with this node's row (and the record's)
		// locked, so the node's changes reach the service in seq order.
		var applied *models.Applied
		if hasApplier {
			res, err := ap.Apply(ctx, ch)
			if rej, ok := applier.AsRejection(err); ok {
				msg := rej.Message
				if msg == "" {
					msg = fmt.Sprintf("the %s service refused the change (HTTP %d)", service, rej.Status)
				}
				return s.settle(ctx, tx, nodeID, ch.Seq, models.PushResult{
					ChangeID: ch.ChangeID, Outcome: models.OutcomeRejected, Seq: ch.Seq,
					Reason: msg, ErrorCode: rej.Code, SchemaVersion: ch.SchemaVersion,
				})
			}
			if err != nil {
				// Nothing is recorded (the deferred rollback drops the
				// transaction) and the seq is not used: the node resends it.
				slog.Warn("applier failed; change held for retry",
					"nodeId", nodeID, "changeId", ch.ChangeID, "resourceType", ch.ResourceType, "err", err)
				return models.PushResult{
					ChangeID: ch.ChangeID, Outcome: models.OutcomeRetryLater,
					Seq: ch.Seq, ExpectedSeq: lastSeq + 1,
					Reason: retryReason(service, err),
				}, nil
			}
			applied = &models.Applied{By: service, ServerID: res.ServerID, Number: res.Number, Data: res.Data}
		}
		rev, cursor, err := applyChange(ctx, tx, nodeID, ch, current, exists, applied)
		if err != nil {
			return models.PushResult{}, err
		}
		result.Revision, result.Cursor, result.Applied = rev, cursor, applied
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

// parent states for a change's parentChangeId.
const (
	parentSettled = iota
	parentRejected
	parentUnsettled
)

// parentState looks up a node's earlier change. Rejected (or a parked
// conflict resolved keep_server) fails the child; not received yet, or still
// parked, holds it; anything else lets it through.
func parentState(ctx context.Context, tx pgx.Tx, nodeID, parentID string) (int, error) {
	var outcome, state, resolution string
	err := tx.QueryRow(ctx, `
		SELECT c.outcome, COALESCE(f.state, ''), COALESCE(f.resolution, '')
		FROM federation_changes c
		LEFT JOIN federation_conflicts f ON f.id = c.conflict_id
		WHERE c.node_id = $1 AND c.change_id = $2`, nodeID, parentID).Scan(&outcome, &state, &resolution)
	if errors.Is(err, pgx.ErrNoRows) {
		return parentUnsettled, nil
	}
	if err != nil {
		return 0, err
	}
	switch models.ChangeOutcome(outcome) {
	case models.OutcomeRejected:
		return parentRejected, nil
	case models.OutcomeConflictPending:
		switch {
		case state != string(models.ConflictResolved):
			return parentUnsettled, nil
		case resolution == string(models.ResolveKeepServer):
			return parentRejected, nil
		}
	}
	return parentSettled, nil
}

// serviceName names the owning service in reasons: the policy's applier
// service, else the resource type.
func serviceName(pol federation.Policy, resourceType string) string {
	if pol.Applier != nil && pol.Applier.Service != "" {
		return pol.Applier.Service
	}
	return resourceType
}

// applierPrecheck refuses what an owning service cannot be asked to do.
func applierPrecheck(ch models.Change, service string) string {
	switch {
	case ch.Op == models.OpDelete:
		return fmt.Sprintf("%s records are not deleted from a site; make the change in the %s app", ch.ResourceType, service)
	case ch.UserID == "":
		return fmt.Sprintf("userId is required for %s: the %s service records who made the change", ch.ResourceType, service)
	}
	return ""
}

// retryReason explains a retryable failure without passing on internals
// (URLs, raw errors).
func retryReason(service string, err error) string {
	var r *applier.Retryable
	if errors.As(err, &r) && r.Status != 0 {
		return fmt.Sprintf("the %s service could not take this change now (HTTP %d); it was not applied, resend it", service, r.Status)
	}
	return fmt.Sprintf("the %s service could not be reached; the change was not applied, resend it", service)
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
		SELECT c.outcome, COALESCE(c.revision, 0), COALESCE(c.cursor, 0), COALESCE(c.conflict_id::text, ''),
		       COALESCE(c.reason, ''), COALESCE(c.error_code, ''),
		       l.applied_by, l.server_id, l.official_number, l.applied_data
		FROM federation_changes c
		LEFT JOIN federation_log l ON l.cursor = c.cursor
		WHERE c.node_id = $1 AND c.change_id = $2`, nodeID, changeID)
	var r models.PushResult
	var outcome, reason string
	var by, sid, num *string
	var data []byte
	err := row.Scan(&outcome, &r.Revision, &r.Cursor, &r.ConflictID, &reason, &r.ErrorCode, &by, &sid, &num, &data)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.PushResult{}, false, nil
	}
	if err != nil {
		return models.PushResult{}, false, err
	}
	r.ChangeID = changeID
	r.Reason = "already applied as " + outcome
	if reason != "" {
		r.Reason += ": " + reason
	}
	// The node may have lost the first answer: give it the official values
	// again.
	r.Applied = appliedFrom(by, sid, num, data)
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
//
// applied, when set, is the owning service's result; it is stored on the log
// entry so pulls carry the official id and number.
func applyChange(
	ctx context.Context, tx pgx.Tx, nodeID string,
	ch models.Change, current models.Resource, exists bool, applied *models.Applied,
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
	var by, sid, num, data any
	if applied != nil {
		by, sid, num = applied.By, nullableString(applied.ServerID), nullableString(applied.Number)
		if len(applied.Data) > 0 {
			data = string(applied.Data)
		}
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO federation_log
		    (resource_type, resource_id, op, revision, payload, origin_node_id, scope, schema_version,
		     change_id, applied_by, server_id, official_number, applied_data)
		VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7::jsonb, $8, $9, $10, $11, $12, $13::jsonb)
		RETURNING cursor`,
		ch.ResourceType, ch.ResourceID, string(ch.Op), revision, payload, nodeID,
		string(scope), schemaVersionOrOne(ch.SchemaVersion),
		nullableString(ch.ChangeID), by, sid, num, data).Scan(&cursor)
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
		     scope, schema_version, user_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9::jsonb, $10::jsonb, $11, $12)
		RETURNING id`,
		ch.ResourceType, ch.ResourceID, nodeID, ch.ChangeID, string(ch.Op),
		ch.BaseRevision, current.Revision, nodePayload, serverPayload,
		string(scope), schemaVersionOrOne(ch.SchemaVersion), nullableString(ch.UserID)).Scan(&id)
	return id, err
}

func recordChange(ctx context.Context, tx pgx.Tx, nodeID, changeID string, r models.PushResult) error {
	var conflictID any
	if r.ConflictID != "" {
		conflictID = r.ConflictID
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO federation_changes (node_id, change_id, outcome, revision, cursor, conflict_id, reason, error_code)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (node_id, change_id) DO NOTHING`,
		nodeID, changeID, string(r.Outcome), nullableInt(r.Revision), nullableInt(r.Cursor), conflictID,
		nullableString(r.Reason), nullableString(r.ErrorCode))
	return err
}

func nullableInt(v int64) any {
	if v == 0 {
		return nil
	}
	return v
}

func nullableString(v string) any {
	if v == "" {
		return nil
	}
	return v
}

// appliedFrom rebuilds an applier result from log columns; nil when the
// entry was not applied through a service.
func appliedFrom(by, sid, num *string, data []byte) *models.Applied {
	if by == nil {
		return nil
	}
	a := &models.Applied{By: *by}
	if sid != nil {
		a.ServerID = *sid
	}
	if num != nil {
		a.Number = *num
	}
	if len(data) > 0 {
		a.Data = json.RawMessage(data)
	}
	return a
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
// already holds — except those an owning service applied: they carry the
// official id and number (and changeId, to match them to the node's own
// command), which replace the node's provisional copy. Those reach their
// origin whatever its scope.
func (s *Store) Pull(ctx context.Context, after int64, limit int, nodeID string) ([]models.LogEntry, error) {
	return s.PullScoped(ctx, after, limit, nodeID, "")
}

// PullScoped is Pull for a caller whose token carries a site claim. The
// node's scope is then that site plus the rows an operator added through the
// scope PUT; a claim row recorded for another site (the node has moved) is
// ignored, so a site node never sees another site unless an operator says so.
// An empty claimSite uses every scope row, as Pull does.
func (s *Store) PullScoped(ctx context.Context, after int64, limit int, nodeID, claimSite string) ([]models.LogEntry, error) {
	if nodeID == "" {
		return nil, errors.New("pull: nodeID is required")
	}
	rows, err := s.pool.Query(ctx, `
		SELECT l.cursor, l.resource_type, l.resource_id, l.op, l.revision, l.payload,
		       l.origin_node_id, l.applied_at, l.schema_version, l.scope,
		       COALESCE(l.change_id, ''), l.applied_by, l.server_id, l.official_number, l.applied_data
		FROM federation_log l
		WHERE l.cursor > $1
		  AND ((l.origin_node_id = $3 AND l.applied_by IS NOT NULL)
		       OR (l.origin_node_id <> $3
		           AND EXISTS (
		               SELECT 1 FROM (
		                   SELECT scope_key, scope_value FROM federation_node_scope
		                   WHERE node_id = $3 AND ($4 = '' OR source = 'admin')
		                   UNION ALL
		                   SELECT 'site', $4 WHERE $4 <> ''
		               ) s
		               WHERE l.scope @> jsonb_build_object(s.scope_key, s.scope_value)
		                  OR (s.scope_value = '*' AND l.scope ? s.scope_key))))
		ORDER BY l.cursor
		LIMIT $2`, after, limit, nodeID, claimSite)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []models.LogEntry{}
	for rows.Next() {
		var e models.LogEntry
		var op string
		var by, sid, num *string
		var data []byte
		if err := rows.Scan(&e.Cursor, &e.ResourceType, &e.ResourceID, &op,
			&e.Revision, &e.Payload, &e.OriginNodeID, &e.AppliedAt, &e.SchemaVersion, &e.Scope,
			&e.ChangeID, &by, &sid, &num, &data); err != nil {
			return nil, err
		}
		e.Op = models.ChangeOp(op)
		e.Applied = appliedFrom(by, sid, num, data)
		out = append(out, e)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------- conflicts

func (s *Store) ListConflicts(ctx context.Context, state string, limit int) ([]models.Conflict, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+conflictColumns+`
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
		SELECT `+conflictColumns+`
		FROM federation_conflicts WHERE id = $1`, id)
	c, err := scanConflict(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return models.Conflict{}, ErrNotFound
	}
	return c, err
}

// conflictColumns is the column list scanConflict expects, in order.
const conflictColumns = `id, resource_type, resource_id, node_id, change_id, op,
	base_revision, server_revision, node_payload, server_payload,
	state, resolution, COALESCE(resolved_by, ''), resolved_at, detected_at,
	schema_version, scope, COALESCE(user_id, '')`

func scanConflict(r rowScanner) (models.Conflict, error) {
	var c models.Conflict
	var op, state string
	var resolution *string
	err := r.Scan(&c.ID, &c.ResourceType, &c.ResourceID, &c.NodeID, &c.ChangeID, &op,
		&c.BaseRevision, &c.ServerRevision, &c.NodePayload, &c.ServerPayload,
		&state, &resolution, &c.ResolvedBy, &c.ResolvedAt, &c.DetectedAt,
		&c.SchemaVersion, &c.Scope, &c.UserID)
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
		SELECT `+conflictColumns+`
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
			ChangeID:      c.ChangeID,
			ResourceType:  c.ResourceType,
			ResourceID:    c.ResourceID,
			Op:            c.Op,
			Payload:       payload,
			UpdatedAt:     time.Now().UTC(),
			SchemaVersion: c.SchemaVersion,
			Scope:         c.Scope,
			UserID:        c.UserID,
			NodeID:        c.NodeID,
		}
		applied, err := s.applyResolution(ctx, c, resolution, ch)
		if err != nil {
			return models.Conflict{}, err
		}
		if _, _, err := applyChange(ctx, tx, c.NodeID, ch, current, exists, applied); err != nil {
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

// applyResolution sends a resolution in the node's favour to the owning
// service, if the type has one. A final refusal comes back as the service's
// *applier.Rejection and a temporary failure as ErrServiceUnavailable; either
// way the conflict stays pending.
//
// The Idempotency-Key is the conflict id plus a hash of the payload sent:
// retrying the same resolution replays, while a different merged payload
// after a refusal is a new request rather than a reused key.
func (s *Store) applyResolution(ctx context.Context, c models.Conflict, resolution models.Resolution, ch models.Change) (*models.Applied, error) {
	ap, ok := s.Appliers.For(c.ResourceType)
	if !ok {
		return nil, nil
	}
	service := c.ResourceType
	if reason := applierPrecheck(ch, service); reason != "" {
		return nil, &applier.Rejection{Status: http.StatusUnprocessableEntity, Code: "NOT_APPLICABLE", Message: reason}
	}
	sum := sha256.Sum256(append([]byte(string(resolution)+"\x00"), ch.Payload...))
	ch.ChangeID = "conflict:" + c.ID + ":" + hex.EncodeToString(sum[:8])
	res, err := ap.Apply(ctx, ch)
	if _, final := applier.AsRejection(err); final {
		return nil, err
	}
	if err != nil {
		slog.Warn("applier failed resolving conflict", "conflictId", c.ID, "resourceType", c.ResourceType, "err", err)
		return nil, ErrServiceUnavailable
	}
	return &models.Applied{By: service, ServerID: res.ServerID, Number: res.Number, Data: res.Data}, nil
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
