//go:build postgres

package postgres

import (
	"context"
	"database/sql"
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lib/pq"
)

// This test transport connects to the real database. It suppresses the second
// COMMIT reply (business, after admission), or loses that request before delivery.
// It does not fabricate SQL results, receipts, errors or domain state.
type commitCut struct {
	commits   atomic.Int32
	target    int32
	delivered bool
	observed  atomic.Bool
}
type cutConn struct {
	net.Conn
	cut   *commitCut
	armed bool
	lost  bool
}

func (c *cutConn) Write(b []byte) (int, error) {
	commit := len(b) >= 6 && b[0] == 'Q' && int(binary.BigEndian.Uint32(b[1:5])) == len(b)-1 && string(b[5:]) == "COMMIT\x00"
	target := c.cut.target
	if target == 0 {
		target = 2
	}
	if commit && c.cut.commits.Add(1) == target {
		c.armed = true
		if !c.cut.delivered {
			c.lost = true
			_ = c.Conn.Close()
			return len(b), nil
		}
	}
	return c.Conn.Write(b)
}
func (c *cutConn) Read(b []byte) (int, error) {
	if !c.armed {
		return c.Conn.Read(b)
	}
	if c.lost {
		return 0, io.EOF
	}
	// Drain the real complete response through ReadyForQuery without giving it to
	// pq. Observe COMMIT CommandComplete so the committed branch is established.
	for {
		header := make([]byte, 5)
		if _, e := io.ReadFull(c.Conn, header); e != nil {
			return 0, e
		}
		n := int(binary.BigEndian.Uint32(header[1:]))
		if n < 4 || n > 1<<20 {
			return 0, io.ErrUnexpectedEOF
		}
		body := make([]byte, n-4)
		if _, e := io.ReadFull(c.Conn, body); e != nil {
			return 0, e
		}
		if header[0] == 'C' && string(body) == "COMMIT\x00" {
			c.cut.observed.Store(true)
		}
		if header[0] == 'Z' {
			_ = c.Conn.Close()
			return 0, io.EOF
		}
	}
}

type cutDialer struct{ cut *commitCut }

func (d cutDialer) Dial(network, address string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, address)
}
func (d cutDialer) DialTimeout(network, address string, duration time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	return d.DialContext(ctx, network, address)
}
func (d cutDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	c, e := (boundedDialer{}).DialContext(ctx, network, address)
	if e != nil {
		return nil, e
	}
	return &cutConn{Conn: c, cut: d.cut}, nil
}
func TestPostgresUncertainCommit(t *testing.T) {
	for _, delivered := range []bool{true, false} {
		name := "lost_request"
		if delivered {
			name = "lost_response"
		}
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, "10")
			p := h.plan("counter", add())
			h.seed("a", 5)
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
			cut := &commitCut{delivered: delivered}
			connector.Dialer(cutDialer{cut})
			pool := sql.OpenDB(connector)
			pool.SetMaxOpenConns(1)
			defer pool.Close()
			db := &DB{pool: pool, schema: h.owner.schema}
			r := db.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 4})
			requireStatus(t, r, Unknown)
			if r.BusinessAttempts != 1 || cut.commits.Load() != 2 {
				t.Fatalf("ambiguous commit was retried: %+v commits=%d", r, cut.commits.Load())
			}
			if delivered {
				if !cut.observed.Load() {
					t.Fatal("COMMIT completion was not observed from actual server")
				}
				if h.value("a") != 4 {
					t.Fatal("committed branch missing")
				}
				requireStatus(t, h.runtime.Reconcile(h.ctx, "tenant", "uncertain", b.Fingerprint()), Replayed)
			} else {
				if h.value("a") != 5 {
					t.Fatal("lost request committed")
				}
				requireStatus(t, h.runtime.Reconcile(h.ctx, "tenant", "uncertain", b.Fingerprint()), Unknown)
			}
			r = h.run(b)
			if delivered {
				requireStatus(t, r, Replayed)
			} else {
				requireStatus(t, r, Committed)
			}
			if h.value("a") != 4 {
				t.Fatal("same-identity reconciliation duplicated effect")
			}
			h.oracle()
		})
	}
}
