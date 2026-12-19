// Package livepull wakes long-polling pull requests when the federation log
// grows.
//
// Every write to federation_log runs pg_notify(Channel, cursor) in the same
// transaction as the insert, so the notification is delivered only if the row
// commits. Each gateway process keeps one dedicated connection LISTENing on
// that channel and broadcasts to every waiting pull request in the process.
// A woken request re-runs its own scoped pull query: the broadcast says only
// "the log grew", never what grew, so a change outside a node's scope wakes
// it but never reaches it.
//
// If the listener connection is down, waiters fall back to polling the log on
// a short interval, so a broken LISTEN slows delivery but never stops it.
package livepull

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// Channel is the Postgres NOTIFY channel written on every federation_log insert.
const Channel = "federation_log"

// FallbackPoll is how often a waiter re-reads the log while the listener is
// down.
const FallbackPoll = time.Second

// Hub fans one LISTEN connection out to many waiting requests.
//
// The zero value is not usable; call New. A nil *Hub is safe to call: it never
// signals and reports not listening, so waiters poll.
type Hub struct {
	connect func(ctx context.Context) (*pgx.Conn, error)

	mu      sync.Mutex
	changed chan struct{} // closed and replaced on every broadcast

	listening atomic.Bool
	stopped   chan struct{}
	stopOnce  sync.Once

	// Backoff bounds for reconnecting the listener.
	minBackoff, maxBackoff time.Duration
}

// New returns a hub whose listener opens connections with connect. Run must
// be started for it to receive anything.
func New(connect func(ctx context.Context) (*pgx.Conn, error)) *Hub {
	return &Hub{
		connect:    connect,
		changed:    make(chan struct{}),
		stopped:    make(chan struct{}),
		minBackoff: 500 * time.Millisecond,
		maxBackoff: 30 * time.Second,
	}
}

// ConnectWith opens listener connections from a pool's connection settings
// (pool.Config().ConnConfig), so pool-only URL options such as pool_max_conns
// are never sent to the server as session parameters. The connection is
// separate from the pool and does not use up one of its slots.
func ConnectWith(cfg *pgx.ConnConfig) func(ctx context.Context) (*pgx.Conn, error) {
	return func(ctx context.Context) (*pgx.Conn, error) { return pgx.ConnectConfig(ctx, cfg.Copy()) }
}

// Changed returns a channel that is closed at the next broadcast. Take it
// BEFORE reading the log: a change committed between the read and the wait
// then still wakes the caller, instead of being missed until the timeout.
func (h *Hub) Changed() <-chan struct{} {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.changed
}

// Listening reports whether the LISTEN connection is up. While it is not,
// waiters must poll.
func (h *Hub) Listening() bool { return h != nil && h.listening.Load() }

// Stopped is closed when Run returns (shutdown). Waiters should answer at once
// rather than hold the server's graceful shutdown open.
func (h *Hub) Stopped() <-chan struct{} {
	if h == nil {
		return nil
	}
	return h.stopped
}

// Broadcast wakes every current waiter.
func (h *Hub) Broadcast() {
	if h == nil {
		return
	}
	h.mu.Lock()
	close(h.changed)
	h.changed = make(chan struct{})
	h.mu.Unlock()
}

// Run keeps the listener connected until ctx ends, reconnecting with
// exponential backoff. It wakes every waiter whenever the listener goes up or
// down, so they re-read the log and switch between waiting and polling.
func (h *Hub) Run(ctx context.Context) {
	defer h.stopOnce.Do(func() { close(h.stopped) })
	backoff := h.minBackoff
	for ctx.Err() == nil {
		started := time.Now()
		err := h.listenOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		// A connection that stayed up a while earns a fresh backoff.
		if time.Since(started) > h.maxBackoff {
			backoff = h.minBackoff
		}
		slog.Warn("federation log listener down; pull waiters are polling", "err", err, "retryIn", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > h.maxBackoff {
			backoff = h.maxBackoff
		}
	}
}

func (h *Hub) listenOnce(ctx context.Context) error {
	connCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	conn, err := h.connect(connCtx)
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		h.listening.Store(false)
		h.Broadcast()
		closeCtx, c := context.WithTimeout(context.Background(), 2*time.Second)
		_ = conn.Close(closeCtx)
		c()
	}()
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{Channel}.Sanitize()); err != nil {
		return err
	}
	h.listening.Store(true)
	// Anything committed while the listener was down was not announced; wake
	// everyone to re-read.
	h.Broadcast()
	slog.Info("federation log listener up", "channel", Channel)
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			return err
		}
		h.Broadcast()
	}
}
