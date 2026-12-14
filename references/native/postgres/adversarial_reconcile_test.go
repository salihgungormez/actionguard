//go:build postgres

package postgres

import (
	"context"
	"database/sql"
	"encoding/binary"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lib/pq"
)

type heldCommit struct {
	count   atomic.Int32
	entered chan struct{}
	release chan struct{}
	cut     *commitCut
}
type heldConn struct {
	net.Conn
	gate *heldCommit
}

func (c *heldConn) Write(b []byte) (int, error) {
	if len(b) >= 6 && b[0] == 'Q' && int(binary.BigEndian.Uint32(b[1:5])) == len(b)-1 && string(b[5:]) == "COMMIT\x00" && c.gate.count.Add(1) == 2 {
		close(c.gate.entered)
		<-c.gate.release
	}
	return c.Conn.Write(b)
}

type heldDialer struct{ gate *heldCommit }

func (d heldDialer) Dial(n, a string) (net.Conn, error) {
	return d.DialContext(context.Background(), n, a)
}
func (d heldDialer) DialTimeout(n, a string, v time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), v)
	defer cancel()
	return d.DialContext(ctx, n, a)
}
func (d heldDialer) DialContext(ctx context.Context, n, a string) (net.Conn, error) {
	c, e := (cutDialer{d.gate.cut}).DialContext(ctx, n, a)
	if e != nil {
		return nil, e
	}
	return &heldConn{Conn: c, gate: d.gate}, nil
}
func TestPhase2CUnresolvedCommitDuplicate(t *testing.T) {
	h := newHarness(t, "16")
	p := h.plan("uncertain", add())
	h.seed("a", 8)
	b := h.bound(p, "uncertain", "a", "-1", "", "")
	cfg, e := pq.NewConfig(os.Getenv("ACTIONGUARD_TEST_DSN"))
	if e != nil {
		t.Fatal(e)
	}
	cfg.User = h.role
	cfg.Password = "actionguard_test_only"
	cfg.Runtime = map[string]string{"search_path": "pg_catalog,pg_temp", "timezone": "UTC", "synchronous_commit": "on"}
	cfg.TargetSessionAttrs = pq.TargetSessionAttrsPrimary
	connector, e := pq.NewConnectorConfig(cfg)
	if e != nil {
		t.Fatal(e)
	}
	gate := &heldCommit{entered: make(chan struct{}), release: make(chan struct{}), cut: &commitCut{delivered: true}}
	connector.Dialer(heldDialer{gate})
	pool := sql.OpenDB(connector)
	pool.SetMaxOpenConns(1)
	defer pool.Close()
	db := &DB{pool: pool, schema: h.owner.schema}
	first := make(chan Result, 1)
	go func() { first <- db.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 4}) }()
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("business COMMIT gate not reached")
	}
	released := false
	defer func() {
		if !released {
			close(gate.release)
		}
	}()
	var original int
	e = h.owner.pool.QueryRowContext(h.ctx, "SELECT pid FROM pg_stat_activity WHERE usename=$1 AND state='idle in transaction' AND query LIKE $2", h.role, "UPDATE "+qualified(h.owner.schema, "requests")+"%").Scan(&original)
	if e != nil {
		t.Fatal(e)
	}
	var visible string
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT status FROM "+qualified(h.owner.schema, "requests")+" WHERE request_key='uncertain'").Scan(&visible); e != nil || visible != "accepted" {
		t.Fatal(visible, e)
	}
	second := make(chan Result, 1)
	go func() { second <- h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}) }()
	duplicate := blockedBy(t, h, original)
	close(gate.release)
	released = true
	a, z := <-first, <-second
	requireStatus(t, a, Unknown)
	requireStatus(t, z, Replayed)
	if a.BusinessAttempts != 1 || gate.cut.commits.Load() != 2 || !gate.cut.observed.Load() || h.value("a") != 7 {
		t.Fatal("unsafe uncertain retry or missing durable receipt")
	}
	assertHygiene(t, h)
	faultEvidence(t, map[string]any{"mechanism": "real PostgreSQL plus controlled COMMIT transport gate and response suppression", "visible_before_resolution": visible, "original_backend": original, "blocked_duplicate": duplicate, "original": a, "duplicate": z, "counter": 7})
}
