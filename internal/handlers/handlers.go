// Package handlers implements the federation-gateway HTTP API.
package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/alvor-technologies/iag-platform-go/apierr"
	"github.com/iag/federation-gateway/internal/applier"
	"github.com/iag/federation-gateway/internal/auth"
	"github.com/iag/federation-gateway/internal/config"
	"github.com/iag/federation-gateway/internal/events"
	"github.com/iag/federation-gateway/internal/federation"
	"github.com/iag/federation-gateway/internal/livepull"
	"github.com/iag/federation-gateway/internal/middleware"
	"github.com/iag/federation-gateway/internal/models"
	"github.com/iag/federation-gateway/internal/outbox"
	"github.com/iag/federation-gateway/internal/store"
)

// API bundles the handler dependencies.
type API struct {
	Cfg    config.Config
	Store  *store.Store
	Events *events.Bus
	Outbox *outbox.Store
	// Policies is the per-resource-type conflict policy table. Nil means
	// federation.DefaultPolicies.
	Policies federation.Policies

	// Live wakes long-polling pulls when the federation log grows. Nil means
	// held pulls poll the log every livepull.FallbackPoll.
	Live *livepull.Hub

	// pullFn reads a page of the log. Nil means Store.Pull; tests swap it.
	pullFn func(ctx context.Context, after int64, limit int, nodeID string) ([]models.LogEntry, error)

	// getNode looks a node up for the ownership check. Nil means Store.GetNode;
	// tests swap it out so the binding rules can be exercised without Postgres.
	getNode func(ctx context.Context, nodeID string) (models.Node, error)
}

// callerPrincipal returns the verified caller's identity, or writes a 403 and
// returns "" when the token carries no subject or client id to bind a node to.
func callerPrincipal(c *gin.Context) string {
	p := auth.PrincipalID(c)
	if p == "" {
		apierr.Forbidden(c, "token carries no subject or client id; cannot act as a node")
	}
	return p
}

// authorizeNode is the gate in front of every sync call. nodeId arrives in the
// request but is only a claim: it is honoured only when the node is registered
// and bound to the caller's principal. It writes the error response itself and
// reports whether the caller may proceed.
//
// There is deliberately no permission that bypasses this — not
// federation.manage, not staff or superuser. Acting *as* a node is an identity
// question, not a privilege level: an operator who needs to move a node to new
// credentials releases the binding (DELETE /v1/nodes/:nodeId/owner) and lets
// the node re-register.
func (a *API) authorizeNode(c *gin.Context, nodeID string) bool {
	if !nodeClaimAllows(c, nodeID) {
		return false
	}
	principal := callerPrincipal(c)
	if principal == "" {
		return false
	}
	get := a.getNode
	if get == nil {
		get = a.Store.GetNode
	}
	node, err := get(c.Request.Context(), nodeID)
	if errors.Is(err, store.ErrNotFound) {
		apierr.NotFound(c, "node is not registered; call POST /v1/nodes/register first")
		return false
	}
	if err != nil {
		apierr.Internal(c, "node lookup failed")
		return false
	}
	switch err := store.CheckOwner(node, principal); {
	case errors.Is(err, store.ErrNodeUnbound):
		apierr.Forbidden(c, "node is not bound to a principal; call POST /v1/nodes/register first")
		return false
	case err != nil:
		apierr.Forbidden(c, "node is registered to a different principal")
		return false
	}
	return true
}

// nodeClaimAllows enforces a site-node token's node_id claim: such a token
// may register, push, pull and ack only as exactly that node. It writes a 403
// and reports false for any other nodeId. Tokens without the claim (admins,
// ordinary service clients) pass, and the ownership binding decides.
func nodeClaimAllows(c *gin.Context, nodeID string) bool {
	nc := middleware.NodeClaims(c)
	if !nc.IsNode() || nc.NodeID == nodeID {
		return true
	}
	apierr.WriteWith(c, http.StatusForbidden, apierr.CodeForbidden,
		"this token was issued to node "+nc.NodeID+" and cannot act as another node",
		gin.H{"tokenNodeId": nc.NodeID})
	return false
}

func (a *API) policies() federation.Policies {
	if a.Policies == nil {
		return federation.DefaultPolicies
	}
	return a.Policies
}

func (a *API) Health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok", "service": a.Cfg.ServiceName})
}

func (a *API) Ready(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	if err := a.Store.Ping(ctx); err != nil {
		apierr.Write(c, http.StatusServiceUnavailable, apierr.CodeServiceUnavailable, "not ready")
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}

// Status summarises the federation for operators.
func (a *API) Status(c *gin.Context) {
	stats, err := a.Store.Stats(c.Request.Context())
	if err != nil {
		apierr.Internal(c, "stats unavailable")
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"service":          a.Cfg.ServiceName,
		"conflictPolicies": a.policies().Describe(),
		"stats":            stats,
	})
}

// ------------------------------------------------------------------ nodes

type registerNodeRequest struct {
	NodeID string `json:"nodeId"`
	Name   string `json:"name"`
	Kind   string `json:"kind"`
}

// RegisterNode registers or heartbeats an edge node. The first registration
// binds the node to the caller's principal; from then on only that principal
// may register, push, pull or ack as it.
func (a *API) RegisterNode(c *gin.Context) {
	var req registerNodeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		apierr.BadRequest(c, "invalid JSON body")
		return
	}
	req.NodeID = strings.TrimSpace(req.NodeID)
	if req.NodeID == "" {
		apierr.BadRequest(c, "nodeId is required")
		return
	}
	if !nodeClaimAllows(c, req.NodeID) {
		return
	}
	principal := callerPrincipal(c)
	if principal == "" {
		return
	}
	// A site claim is recorded on the node and becomes its claim scope row.
	node, err := a.Store.RegisterNode(c.Request.Context(), models.Node{
		NodeID: req.NodeID, Name: strings.TrimSpace(req.Name), Kind: strings.TrimSpace(req.Kind),
		OwnerPrincipal: principal, Site: middleware.NodeClaims(c).Site,
	})
	if errors.Is(err, store.ErrNodeOwnedByOther) {
		apierr.Forbidden(c, "node is registered to a different principal")
		return
	}
	if err != nil {
		apierr.Internal(c, "register node failed")
		return
	}
	_ = a.Events.Publish(c.Request.Context(), events.TypeNodeRegistered, node.NodeID, gin.H{
		"nodeId": node.NodeID, "kind": node.Kind, "status": string(node.Status),
	})
	c.JSON(http.StatusOK, node)
}

func (a *API) ListNodes(c *gin.Context) {
	nodes, err := a.Store.ListNodes(c.Request.Context())
	if err != nil {
		apierr.Internal(c, "list nodes failed")
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": nodes, "count": len(nodes)})
}

func (a *API) GetNode(c *gin.Context) {
	node, err := a.Store.GetNode(c.Request.Context(), c.Param("nodeId"))
	if errors.Is(err, store.ErrNotFound) {
		apierr.NotFound(c, "node not found")
		return
	}
	if err != nil {
		apierr.Internal(c, "get node failed")
		return
	}
	c.JSON(http.StatusOK, node)
}

type nodeStatusRequest struct {
	Status string `json:"status"`
}

// SetNodeStatus suspends or reactivates a node.
func (a *API) SetNodeStatus(c *gin.Context) {
	var req nodeStatusRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		apierr.BadRequest(c, "invalid JSON body")
		return
	}
	status := models.NodeStatus(strings.ToLower(strings.TrimSpace(req.Status)))
	switch status {
	case models.NodeActive, models.NodeInactive, models.NodeSuspended:
	default:
		apierr.BadRequest(c, "status must be active, inactive or suspended")
		return
	}
	node, err := a.Store.SetNodeStatus(c.Request.Context(), c.Param("nodeId"), status)
	if errors.Is(err, store.ErrNotFound) {
		apierr.NotFound(c, "node not found")
		return
	}
	if err != nil {
		apierr.Internal(c, "update node failed")
		return
	}
	c.JSON(http.StatusOK, node)
}

// ReleaseNode clears a node's owner binding so the next registration can bind
// it to new credentials. Operator action (federation.manage).
func (a *API) ReleaseNode(c *gin.Context) {
	node, err := a.Store.ReleaseNode(c.Request.Context(), c.Param("nodeId"))
	if errors.Is(err, store.ErrNotFound) {
		apierr.NotFound(c, "node not found")
		return
	}
	if err != nil {
		apierr.Internal(c, "release node failed")
		return
	}
	c.JSON(http.StatusOK, node)
}

// ------------------------------------------------------------------ node seq

type nodeSeqRequest struct {
	LastPushSeq *int64 `json:"lastPushSeq"`
}

// SetNodeSeq sets the last settled push seq for a node, so its next change
// must carry lastPushSeq+1: for a rebuilt node whose counter restarted, or a
// node joining with its own counter. Operator action (federation.manage); the
// operator is recorded on the node and in a federation.node.seq_set event.
func (a *API) SetNodeSeq(c *gin.Context) {
	var req nodeSeqRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		apierr.BadRequest(c, "invalid JSON body")
		return
	}
	if req.LastPushSeq == nil || *req.LastPushSeq < 0 {
		apierr.BadRequest(c, `lastPushSeq is required and must be 0 or more, e.g. {"lastPushSeq": 0}`)
		return
	}
	nodeID := c.Param("nodeId")
	actor := auth.ActorName(c)
	node, err := a.Store.SetNodeLastPushSeq(c.Request.Context(), nodeID, *req.LastPushSeq, actor, a.Outbox)
	switch {
	case errors.Is(err, store.ErrNotFound):
		apierr.NotFound(c, "node not found")
		return
	case err != nil:
		apierr.Internal(c, "set node seq failed")
		return
	}
	slog.Info("node push seq set by operator", "nodeId", nodeID, "lastPushSeq", node.LastPushSeq, "setBy", actor)
	c.JSON(http.StatusOK, node)
}

// ------------------------------------------------------------------ node scope

type nodeScopeRequest struct {
	Scope []models.ScopeTag `json:"scope"`
}

// GetNodeScope lists the scope rows that decide what a node receives on pull.
func (a *API) GetNodeScope(c *gin.Context) {
	nodeID := c.Param("nodeId")
	tags, err := a.Store.ListNodeScope(c.Request.Context(), nodeID)
	if errors.Is(err, store.ErrNotFound) {
		apierr.NotFound(c, "node not found")
		return
	}
	if err != nil {
		apierr.Internal(c, "list node scope failed")
		return
	}
	c.JSON(http.StatusOK, gin.H{"nodeId": nodeID, "scope": tags, "count": len(tags)})
}

// SetNodeScope replaces a node's scope rows. Operator action
// (federation.manage): a node must not widen its own view of other sites'
// data. An empty list leaves the node receiving nothing.
func (a *API) SetNodeScope(c *gin.Context) {
	var req nodeScopeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		apierr.BadRequest(c, "invalid JSON body")
		return
	}
	if req.Scope == nil {
		apierr.BadRequest(c, `scope is required, e.g. {"scope":[{"key":"site","value":"KAM-01"}]}; send [] to clear it`)
		return
	}
	nodeID := c.Param("nodeId")
	tags, err := a.Store.SetNodeScope(c.Request.Context(), nodeID, req.Scope)
	switch {
	case errors.Is(err, store.ErrInvalidScope):
		apierr.BadRequest(c, err.Error())
		return
	case errors.Is(err, store.ErrNotFound):
		apierr.NotFound(c, "node not found")
		return
	case err != nil:
		apierr.Internal(c, "set node scope failed")
		return
	}
	c.JSON(http.StatusOK, gin.H{"nodeId": nodeID, "scope": tags, "count": len(tags)})
}

// ------------------------------------------------------------------ sync

type pushRequest struct {
	NodeID  string          `json:"nodeId"`
	Changes []models.Change `json:"changes"`
}

// Push applies a batch of changes from an edge node.
func (a *API) Push(c *gin.Context) {
	var req pushRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		apierr.BadRequest(c, "invalid JSON body")
		return
	}
	req.NodeID = strings.TrimSpace(req.NodeID)
	if req.NodeID == "" {
		apierr.BadRequest(c, "nodeId is required")
		return
	}
	if len(req.Changes) == 0 {
		apierr.BadRequest(c, "changes must not be empty")
		return
	}
	if len(req.Changes) > a.Cfg.MaxPushBatch {
		apierr.WriteWith(c, http.StatusRequestEntityTooLarge, apierr.CodeBadRequest,
			"too many changes in one push", gin.H{"max": a.Cfg.MaxPushBatch, "got": len(req.Changes)})
		return
	}
	if !a.authorizeNode(c, req.NodeID) {
		return
	}

	results, err := a.Store.ApplyPush(c.Request.Context(), req.NodeID, req.Changes, a.policies(), a.Outbox)
	switch {
	case errors.Is(err, store.ErrNotFound):
		apierr.NotFound(c, "node is not registered; call POST /v1/nodes/register first")
		return
	case errors.Is(err, store.ErrNodeNotAllowed):
		apierr.Forbidden(c, err.Error())
		return
	case err != nil:
		apierr.Internal(c, "push failed")
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"results":  results,
		"accepted": len(results),
		"summary":  summarise(results),
	})
}

// summarise counts outcomes so a node can log one line instead of walking the
// whole result array.
func summarise(results []models.PushResult) map[string]int {
	out := map[string]int{}
	for _, r := range results {
		out[string(r.Outcome)]++
	}
	return out
}

// MaxPullWait is the longest a pull may be held open waiting for a change.
const MaxPullWait = 60 * time.Second

// deadlineGrace is added to a held pull's read and write deadlines on top of
// the wait itself, for the final query and writing the response. It matches
// the 30 s the server gives every other route.
const deadlineGrace = 30 * time.Second

// Pull returns log entries after a cursor, for the caller's own node.
//
// With wait=<seconds> (at most 60) and nothing new in the node's scope, the
// request is held until a change the node may see is written or the wait
// ends, then answered exactly as an immediate pull would be: an empty page on
// timeout. A closed client stops the wait.
func (a *API) Pull(c *gin.Context) {
	after, err := strconv.ParseInt(c.DefaultQuery("cursor", "0"), 10, 64)
	if err != nil || after < 0 {
		apierr.BadRequest(c, "cursor must be a non-negative integer")
		return
	}
	limit := a.Cfg.MaxPullBatch
	if v := strings.TrimSpace(c.Query("limit")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			apierr.BadRequest(c, "limit must be a positive integer")
			return
		}
		if n < limit {
			limit = n
		}
	}
	wait, ok := parseWait(c)
	if !ok {
		return
	}
	// nodeId is required: pulling is something a registered node does, and the
	// caller must own the node it names (the store also uses it to leave the
	// node's own writes out of the page).
	nodeID := strings.TrimSpace(c.Query("nodeId"))
	if nodeID == "" {
		apierr.BadRequest(c, "nodeId is required")
		return
	}
	if !a.authorizeNode(c, nodeID) {
		return
	}

	if wait > 0 {
		wait = a.extendDeadlines(c, wait)
	}
	entries, err := a.pullWaiting(c.Request.Context(), after, limit, nodeID, middleware.NodeClaims(c).Site, wait)
	if err != nil {
		if c.Request.Context().Err() != nil {
			// The client went away; there is no one to answer.
			c.Abort()
			return
		}
		apierr.Internal(c, "pull failed")
		return
	}
	next := after
	if n := len(entries); n > 0 {
		next = entries[n-1].Cursor
	}
	c.JSON(http.StatusOK, gin.H{
		"items":      entries,
		"count":      len(entries),
		"nextCursor": next,
		// hasMore lets a node keep pulling without guessing from a short page.
		"hasMore": len(entries) == limit,
	})
}

// parseWait reads wait=<seconds>. Values above the maximum are clamped to it.
func parseWait(c *gin.Context) (time.Duration, bool) {
	v := strings.TrimSpace(c.Query("wait"))
	if v == "" {
		return 0, true
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		apierr.BadRequest(c, "wait must be a whole number of seconds from 0 to 60")
		return 0, false
	}
	d := time.Duration(n) * time.Second
	if d > MaxPullWait {
		d = MaxPullWait
	}
	return d, true
}

// extendDeadlines lifts this request's read and write deadlines past the wait.
// The server's own ReadTimeout and WriteTimeout stay at 30 s for every other
// route; only a held pull gets longer. The read deadline matters too: when it
// passes during a handler, net/http's background read fails and cancels the
// request context, which would end the wait early.
//
// If the connection does not support per-request deadlines, the wait is cut
// to fit inside the server's timeouts instead.
func (a *API) extendDeadlines(c *gin.Context, wait time.Duration) time.Duration {
	rc := http.NewResponseController(c.Writer)
	until := time.Now().Add(wait + deadlineGrace)
	errW := rc.SetWriteDeadline(until)
	errR := rc.SetReadDeadline(until)
	if errW == nil && errR == nil {
		return wait
	}
	limit := a.Cfg.WriteTimeout
	if a.Cfg.ReadTimeout > 0 && (limit <= 0 || a.Cfg.ReadTimeout < limit) {
		limit = a.Cfg.ReadTimeout
	}
	if limit <= 0 {
		return wait
	}
	capped := limit - 5*time.Second
	if capped < 0 {
		capped = 0
	}
	if wait > capped {
		slog.Warn("per-request deadlines unsupported; shortening pull wait", "requested", wait, "capped", capped,
			"writeErr", errW, "readErr", errR)
		return capped
	}
	return wait
}

// pullWaiting reads the node's page and, while it is empty, waits for the log
// to grow (or polls, if the listener is down) until wait has passed.
//
// claimSite is the token's site claim: the node then sees that site plus the
// scope rows an operator added, never another site on its own say-so.
func (a *API) pullWaiting(ctx context.Context, after int64, limit int, nodeID, claimSite string, wait time.Duration) ([]models.LogEntry, error) {
	pull := a.pullFn
	if pull == nil {
		pull = func(ctx context.Context, after int64, limit int, nodeID string) ([]models.LogEntry, error) {
			return a.Store.PullScoped(ctx, after, limit, nodeID, claimSite)
		}
	}
	if wait <= 0 {
		return pull(ctx, after, limit, nodeID)
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		// Take the wake-up channel before reading, so a change that commits
		// between the read and the select still wakes this request.
		changed := a.Live.Changed()
		entries, err := pull(ctx, after, limit, nodeID)
		if err != nil || len(entries) > 0 {
			return entries, err
		}
		var poll <-chan time.Time
		if !a.Live.Listening() {
			poll = time.After(livepull.FallbackPoll)
		}
		select {
		case <-changed:
		case <-poll:
		case <-timer.C:
			return entries, nil
		case <-a.Live.Stopped():
			return entries, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

type ackRequest struct {
	NodeID string `json:"nodeId"`
	Cursor int64  `json:"cursor"`
}

// Ack records a node's consumed watermark.
func (a *API) Ack(c *gin.Context) {
	var req ackRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		apierr.BadRequest(c, "invalid JSON body")
		return
	}
	req.NodeID = strings.TrimSpace(req.NodeID)
	if req.NodeID == "" {
		apierr.BadRequest(c, "nodeId is required")
		return
	}
	if req.Cursor < 0 {
		apierr.BadRequest(c, "cursor must be non-negative")
		return
	}
	if !a.authorizeNode(c, req.NodeID) {
		return
	}
	if err := a.Store.AckCursor(c.Request.Context(), req.NodeID, req.Cursor); err != nil {
		apierr.Internal(c, "ack failed")
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok", "cursor": req.Cursor})
}

// ------------------------------------------------------------------ resources

func (a *API) GetResource(c *gin.Context) {
	r, err := a.Store.GetResource(c.Request.Context(),
		strings.ToLower(c.Param("type")), c.Param("id"))
	if errors.Is(err, store.ErrNotFound) {
		apierr.NotFound(c, "resource not found")
		return
	}
	if err != nil {
		apierr.Internal(c, "get resource failed")
		return
	}
	c.JSON(http.StatusOK, r)
}

// ------------------------------------------------------------------ conflicts

func (a *API) ListConflicts(c *gin.Context) {
	state := strings.ToLower(strings.TrimSpace(c.Query("state")))
	switch state {
	case "", string(models.ConflictPending), string(models.ConflictResolved):
	default:
		apierr.BadRequest(c, "state must be pending or resolved")
		return
	}
	limit := 100
	if v := strings.TrimSpace(c.Query("limit")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}
	items, err := a.Store.ListConflicts(c.Request.Context(), state, limit)
	if err != nil {
		apierr.Internal(c, "list conflicts failed")
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "count": len(items)})
}

func (a *API) GetConflict(c *gin.Context) {
	conflict, err := a.Store.GetConflict(c.Request.Context(), c.Param("id"))
	if errors.Is(err, store.ErrNotFound) {
		apierr.NotFound(c, "conflict not found")
		return
	}
	if err != nil {
		apierr.Internal(c, "get conflict failed")
		return
	}
	c.JSON(http.StatusOK, conflict)
}

type resolveRequest struct {
	Resolution string          `json:"resolution"`
	Payload    json.RawMessage `json:"payload,omitempty"`
}

// ResolveConflict settles a parked conflict.
func (a *API) ResolveConflict(c *gin.Context) {
	var req resolveRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		apierr.BadRequest(c, "invalid JSON body")
		return
	}
	resolution := models.Resolution(strings.ToLower(strings.TrimSpace(req.Resolution)))
	if !resolution.Valid() {
		apierr.BadRequest(c, "resolution must be keep_server, keep_node or merged")
		return
	}
	if resolution == models.ResolveMerged && len(req.Payload) == 0 {
		apierr.BadRequest(c, "merged resolution requires a payload")
		return
	}

	conflict, err := a.Store.ResolveConflict(c.Request.Context(), c.Param("id"),
		resolution, req.Payload, auth.ActorName(c), a.Outbox)
	if errors.Is(err, store.ErrNotFound) {
		apierr.NotFound(c, "conflict not found")
		return
	}
	// The owning service refused the resolution, or could not take it now.
	// Either way the conflict stays pending; say which.
	if rej, ok := applier.AsRejection(err); ok {
		code := rej.Code
		if code == "" {
			code = apierr.CodeValidation
		}
		apierr.WriteWith(c, http.StatusUnprocessableEntity, code, rej.Message, gin.H{"conflictState": "pending"})
		return
	}
	if errors.Is(err, store.ErrServiceUnavailable) {
		apierr.Write(c, http.StatusServiceUnavailable, apierr.CodeServiceUnavailable,
			"the owning service could not take the resolution now; the conflict is still pending, try again")
		return
	}
	if err != nil {
		// An already-resolved conflict is a client mistake (or a double-submit),
		// not a server fault — say so rather than returning a 500.
		if strings.Contains(err.Error(), "already resolved") {
			apierr.WriteWith(c, http.StatusConflict, apierr.CodeConflict, err.Error(), nil)
			return
		}
		apierr.Internal(c, "resolve failed")
		return
	}
	c.JSON(http.StatusOK, conflict)
}
