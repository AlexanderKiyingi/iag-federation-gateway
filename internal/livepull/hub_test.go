package livepull_test

import (
	"context"
	"testing"
	"time"

	"github.com/iag/federation-gateway/internal/livepull"
	"github.com/iag/federation-gateway/internal/testdb"
)

func TestNilHubIsSafe(t *testing.T) {
	var h *livepull.Hub
	if h.Listening() {
		t.Fatal("nil hub must report not listening, so waiters poll")
	}
	if h.Changed() != nil || h.Stopped() != nil {
		t.Fatal("nil hub channels must be nil (never fire)")
	}
	h.Broadcast() // must not panic
}

func TestBroadcastWakesEveryWaiterOnce(t *testing.T) {
	h := livepull.New(nil)
	a, b := h.Changed(), h.Changed()
	h.Broadcast()
	for _, ch := range []<-chan struct{}{a, b} {
		select {
		case <-ch:
		default:
			t.Fatal("waiter not woken by broadcast")
		}
	}
	select {
	case <-h.Changed():
		t.Fatal("a channel taken after the broadcast must wait for the next one")
	default:
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func woken(ch <-chan struct{}, within time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(within):
		return false
	}
}

// The listener wakes waiters only when the notifying transaction commits, and
// comes back by itself after its connection is killed.
func TestListenerWakesOnCommitAndReconnects(t *testing.T) {
	pool := testdb.Pool(t, "livepull")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cc := pool.Config().ConnConfig.Copy()
	cc.RuntimeParams["application_name"] = "livepull-test"
	h := livepull.New(livepull.ConnectWith(cc))
	go h.Run(ctx)
	waitFor(t, "listener up", h.Listening)

	notify := func(commit bool) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `SELECT pg_notify($1, '1')`, livepull.Channel); err != nil {
			t.Fatal(err)
		}
		if commit {
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		} else {
			_ = tx.Rollback(ctx)
		}
	}

	ch := h.Changed()
	notify(false)
	if woken(ch, 300*time.Millisecond) {
		t.Fatal("a rolled-back notify must not wake anyone")
	}
	notify(true)
	if !woken(ch, 2*time.Second) {
		t.Fatal("committed notify did not wake the waiter")
	}

	// Kill the listener's connection; it must report down, then come back.
	if _, err := pool.Exec(ctx, `
		SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		WHERE application_name = 'livepull-test' AND datname = current_database()`); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "listener down", func() bool { return !h.Listening() })
	waitFor(t, "listener back up", h.Listening)
	ch = h.Changed()
	notify(true)
	if !woken(ch, 2*time.Second) {
		t.Fatal("notify after reconnect did not wake the waiter")
	}

	cancel()
	select {
	case <-h.Stopped():
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop when its context ended")
	}
}
