package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/iag/federation-gateway/internal/config"
	"github.com/iag/federation-gateway/internal/federation"
	"github.com/iag/federation-gateway/internal/livepull"
	"github.com/iag/federation-gateway/internal/middleware"
	"github.com/iag/federation-gateway/internal/models"
	"github.com/iag/federation-gateway/internal/platformauth"
	"github.com/iag/federation-gateway/internal/store"
	"github.com/iag/federation-gateway/internal/testdb"
)

// These tests run the real pull handler behind a real http.Server, against
// Postgres, with a real LISTEN connection. Set TEST_DATABASE_URL to run them.

type liveRig struct {
	t        *testing.T
	url      string
	store    *store.Store
	api      *API
	pulls    atomic.Int64 // pull queries run by the handler
	finished chan struct{}
	seq      int64
}

type liveOptions struct {
	noListener             bool
	readTimeout, writeTime time.Duration
	nodeClaims             platformauth.NodeClaims
}

func newLiveRig(t *testing.T, opts liveOptions) *liveRig {
	t.Helper()
	pool := testdb.Pool(t, "handlers")
	st := store.New(pool)
	ctx := context.Background()
	for _, id := range []string{"author", "kam"} {
		if _, err := st.RegisterNode(ctx, models.Node{NodeID: id, Kind: "depot-node", OwnerPrincipal: "client:" + id}); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}
	if _, err := st.SetNodeScope(ctx, "kam", []models.ScopeTag{{Key: "site", Value: "KAM-01"}}); err != nil {
		t.Fatalf("scope: %v", err)
	}

	rig := &liveRig{t: t, store: st, finished: make(chan struct{}, 16)}
	var hub *livepull.Hub
	if !opts.noListener {
		hubCtx, stop := context.WithCancel(context.Background())
		t.Cleanup(stop)
		hub = livepull.New(livepull.ConnectWith(pool.Config().ConnConfig))
		go hub.Run(hubCtx)
		deadline := time.Now().Add(10 * time.Second)
		for !hub.Listening() {
			if time.Now().After(deadline) {
				t.Fatal("listener did not come up")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	rig.api = &API{
		Cfg:   config.Config{MaxPushBatch: 50, MaxPullBatch: 50, ReadTimeout: opts.readTimeout, WriteTimeout: opts.writeTime},
		Store: st,
		Live:  hub,
	}
	rig.api.pullFn = func(ctx context.Context, after int64, limit int, nodeID string) ([]models.LogEntry, error) {
		rig.pulls.Add(1)
		return st.Pull(ctx, after, limit, nodeID)
	}

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(func(c *gin.Context) {
		middleware.SetClaims(c, serviceClaims("kam"))
		middleware.SetNodeClaims(c, opts.nodeClaims)
		c.Next()
		rig.finished <- struct{}{}
	})
	r.GET("/v1/sync/pull", rig.api.Pull)
	srv := httptest.NewUnstartedServer(r)
	srv.Config.ReadTimeout = opts.readTimeout
	srv.Config.WriteTimeout = opts.writeTime
	srv.Start()
	t.Cleanup(srv.Close)
	rig.url = srv.URL
	return rig
}

// push writes one change from "author" tagged with site.
func (r *liveRig) push(site string) {
	r.t.Helper()
	r.seq++
	res, err := r.store.ApplyPush(context.Background(), "author", []models.Change{{
		ChangeID: fmt.Sprintf("c-%d", r.seq), ResourceType: "note", ResourceID: fmt.Sprintf("n-%d", r.seq),
		Op: models.OpUpsert, Seq: r.seq, UpdatedAt: time.Now().UTC(),
		Payload: json.RawMessage(`{"text":"hi"}`), Scope: map[string]string{"site": site},
	}}, federation.Policies{"note": {Strategy: models.StrategyLastWriteWins, Versions: []int{1}}}, nil)
	if err != nil || res[0].Outcome != models.OutcomeApplied {
		r.t.Errorf("push: %v %+v", err, res)
	}
}

type pullPage struct {
	Items      []models.LogEntry `json:"items"`
	Count      int               `json:"count"`
	NextCursor int64             `json:"nextCursor"`
}

type pullReply struct {
	status int
	page   pullPage
	err    error
	at     time.Time
}

// pull starts GET /v1/sync/pull for node kam and delivers the reply on the
// returned channel.
func (r *liveRig) pull(ctx context.Context, query string) <-chan pullReply {
	out := make(chan pullReply, 1)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, r.url+"/v1/sync/pull?nodeId=kam&"+query, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			out <- pullReply{err: err, at: time.Now()}
			return
		}
		defer resp.Body.Close()
		var p pullPage
		err = json.NewDecoder(resp.Body).Decode(&p)
		out <- pullReply{status: resp.StatusCode, page: p, err: err, at: time.Now()}
	}()
	return out
}

func recv(t *testing.T, ch <-chan pullReply, within time.Duration) pullReply {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(within):
		t.Fatalf("no reply within %s", within)
		return pullReply{}
	}
}

func TestHeldPullReturnsSoonAfterAPushFromAnotherNode(t *testing.T) {
	rig := newLiveRig(t, liveOptions{readTimeout: 30 * time.Second, writeTime: 30 * time.Second})
	started := time.Now()
	reply := rig.pull(context.Background(), "cursor=0&wait=30")
	time.Sleep(300 * time.Millisecond)

	pushedAt := time.Now()
	rig.push("KAM-01")
	r := recv(t, reply, 5*time.Second)
	if r.err != nil || r.status != http.StatusOK {
		t.Fatalf("pull: %d %v", r.status, r.err)
	}
	if r.page.Count != 1 || r.page.Items[0].ResourceID != "n-1" || r.page.NextCursor != r.page.Items[0].Cursor {
		t.Fatalf("page = %+v, want the one pushed note", r.page)
	}
	if lag := r.at.Sub(pushedAt); lag > time.Second {
		t.Fatalf("pull answered %s after the push; want under 1 s", lag)
	}
	if r.at.Sub(started) < 250*time.Millisecond {
		t.Fatal("pull answered before the push: it did not wait")
	}
}

func TestHeldPullAnswersAtOnceWhenTheresAlreadySomethingNew(t *testing.T) {
	rig := newLiveRig(t, liveOptions{})
	rig.push("KAM-01")
	started := time.Now()
	r := recv(t, rig.pull(context.Background(), "cursor=0&wait=30"), 5*time.Second)
	if r.page.Count != 1 || time.Since(started) > time.Second {
		t.Fatalf("page %+v after %s; want the waiting change at once", r.page, time.Since(started))
	}
}

func TestHeldPullTimesOutWithAnEmptyPage(t *testing.T) {
	rig := newLiveRig(t, liveOptions{})
	started := time.Now()
	r := recv(t, rig.pull(context.Background(), "cursor=7&wait=1"), 5*time.Second)
	took := time.Since(started)
	if r.err != nil || r.status != http.StatusOK {
		t.Fatalf("pull: %d %v", r.status, r.err)
	}
	if r.page.Count != 0 || r.page.NextCursor != 7 || r.page.Items == nil {
		t.Fatalf("page = %+v, want empty items, nextCursor 7", r.page)
	}
	if took < 900*time.Millisecond || took > 3*time.Second {
		t.Fatalf("took %s, want about the 1 s wait", took)
	}
}

func TestHeldPullEndsWhenTheClientGoesAway(t *testing.T) {
	rig := newLiveRig(t, liveOptions{})
	ctx, cancel := context.WithCancel(context.Background())
	reply := rig.pull(ctx, "cursor=0&wait=30")
	time.Sleep(300 * time.Millisecond)
	cancel()
	if r := recv(t, reply, 2*time.Second); r.err == nil {
		t.Fatalf("client got a reply after cancelling: %+v", r)
	}
	select {
	case <-rig.finished:
	case <-time.After(2 * time.Second):
		t.Fatal("handler still waiting after the client went away")
	}
}

func TestOutOfScopePushWakesButDoesNotReachTheWaiter(t *testing.T) {
	rig := newLiveRig(t, liveOptions{})
	reply := rig.pull(context.Background(), "cursor=0&wait=2")
	time.Sleep(300 * time.Millisecond)
	before := rig.pulls.Load()
	rig.push("MBA-02") // kam's scope is site=KAM-01

	r := recv(t, reply, 5*time.Second)
	if r.page.Count != 0 {
		t.Fatalf("waiter received out-of-scope data: %+v", r.page)
	}
	if rig.pulls.Load() <= before {
		t.Fatal("the push should have woken the waiter to re-check (and find nothing)")
	}

	// The node's own next pull from the same cursor still sees nothing, and
	// an in-scope change after it is delivered.
	reply = rig.pull(context.Background(), fmt.Sprintf("cursor=%d&wait=10", r.page.NextCursor))
	time.Sleep(200 * time.Millisecond)
	rig.push("KAM-01")
	r = recv(t, reply, 3*time.Second)
	if r.page.Count != 1 || r.page.Items[0].Scope["site"] != "KAM-01" {
		t.Fatalf("page = %+v, want only the KAM-01 note", r.page)
	}
}

// The server keeps 30 s (here 1 s) read and write timeouts for every route; a
// held pull must extend its own deadlines past them.
func TestHeldPullOutlivesTheServersTimeouts(t *testing.T) {
	rig := newLiveRig(t, liveOptions{readTimeout: time.Second, writeTime: time.Second})
	reply := rig.pull(context.Background(), "cursor=0&wait=5")
	time.Sleep(2 * time.Second)
	rig.push("KAM-01")
	r := recv(t, reply, 5*time.Second)
	if r.err != nil || r.status != http.StatusOK || r.page.Count != 1 {
		t.Fatalf("pull after the server timeouts: %d %v %+v", r.status, r.err, r.page)
	}
}

func TestHeldPullPollsWhenTheListenerIsDown(t *testing.T) {
	rig := newLiveRig(t, liveOptions{noListener: true})
	reply := rig.pull(context.Background(), "cursor=0&wait=10")
	time.Sleep(300 * time.Millisecond)
	pushedAt := time.Now()
	rig.push("KAM-01")
	r := recv(t, reply, 5*time.Second)
	if r.page.Count != 1 {
		t.Fatalf("page = %+v", r.page)
	}
	if lag := r.at.Sub(pushedAt); lag > livepull.FallbackPoll+time.Second {
		t.Fatalf("polling pull answered %s after the push", lag)
	}
}

// The pull handler hands the token's site claim to the store: kam's operator
// scope is site=KAM-01, its token says MBA-02, so it sees both and nothing
// else.
func TestPullUsesTheTokensSiteClaim(t *testing.T) {
	rig := newLiveRig(t, liveOptions{nodeClaims: platformauth.NodeClaims{NodeID: "kam", Site: "MBA-02"}})
	rig.api.pullFn = nil // the real store call, with the claim
	rig.push("MBA-02")
	rig.push("JIN-03")
	rig.push("KAM-01")
	r := recv(t, rig.pull(context.Background(), "cursor=0"), 5*time.Second)
	if r.page.Count != 2 || r.page.Items[0].Scope["site"] != "MBA-02" || r.page.Items[1].Scope["site"] != "KAM-01" {
		t.Fatalf("page = %+v, want MBA-02 (claim) and KAM-01 (operator)", r.page)
	}
}
