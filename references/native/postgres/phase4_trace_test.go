//go:build postgres

package postgres

import (
	"actionguard.dev/actionguard/validation/oracle"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"github.com/lib/pq"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Test-only transparent driver observation. No executor source or retry decision
// changes. Errors before a distinguishing statement retain domain=undetermined.
type phase4Trace struct {
	mu             sync.Mutex
	next           int
	events         []map[string]any
	captureQueries bool
	queries        []map[string]any
}
type phase4Connector struct {
	driver.Connector
	trace *phase4Trace
}
type phase4Conn struct {
	driver.Conn
	trace     *phase4Trace
	tx        int
	domain    string
	ctx       context.Context
	statement string
}
type phase4Tx struct {
	driver.Tx
	c *phase4Conn
}
type phase4Rows struct {
	driver.Rows
	c     *phase4Conn
	query string
}
type phase4CallKey struct{}

func (c phase4Connector) Connect(ctx context.Context) (driver.Conn, error) {
	raw, e := c.Connector.Connect(ctx)
	if e != nil {
		return nil, e
	}
	return &phase4Conn{Conn: raw, trace: c.trace}, nil
}
func (c *phase4Conn) record(stage string, e error) {
	if e == nil || errors.Is(e, io.EOF) || errors.Is(e, driver.ErrSkip) {
		return
	}
	state := ""
	var pe *pq.Error
	if errors.As(e, &pe) {
		state = string(pe.Code)
	}
	c.trace.mu.Lock()
	defer c.trace.mu.Unlock()
	c.trace.events = append(c.trace.events, map[string]any{"transaction": c.tx, "call": c.ctx.Value(phase4CallKey{}), "domain_at_error": c.domain, "stage": stage, "sql": c.statement, "sqlstate": state, "error": e.Error(), "time": time.Now().UTC().Format(time.RFC3339Nano)})
}
func (c *phase4Conn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	c.ctx = ctx
	c.statement = "BEGIN ISOLATION LEVEL SERIALIZABLE"
	c.trace.mu.Lock()
	c.trace.next++
	c.tx = c.trace.next
	c.trace.mu.Unlock()
	c.domain = "undetermined"
	tx, e := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
	c.record("begin", e)
	if e != nil {
		return nil, e
	}
	return &phase4Tx{tx, c}, nil
}
func (c *phase4Conn) stage(q string) string {
	switch {
	case strings.HasPrefix(q, "SELECT source,digest,catalog_version FROM"):
		return "contract_registration"
	case strings.HasPrefix(q, "INSERT INTO") && strings.Contains(q, "requests"):
		c.domain = "admission"
		return "admission_insert"
	case strings.HasPrefix(q, "UPDATE") && strings.Contains(q, "requests"):
		c.domain = "business"
		return "receipt_completion"
	case strings.Contains(q, "head") && strings.Contains(q, "FOR SHARE"):
		return "catalog_fence"
	case strings.Contains(q, "requests") && strings.Contains(q, "FOR UPDATE"):
		return "request_lookup"
	case strings.Contains(q, "r_credits") || strings.Contains(q, "r_calendar"):
		c.domain = "business"
		return "business_statement"
	default:
		return "attestation_or_registration"
	}
}
func (c *phase4Conn) ExecContext(ctx context.Context, q string, v []driver.NamedValue) (driver.Result, error) {
	c.statement = q
	stage := c.stage(q)
	c.trace.mu.Lock()
	if c.trace.captureQueries {
		c.trace.queries = append(c.trace.queries, map[string]any{"stage": stage, "sql": q})
	}
	c.trace.mu.Unlock()
	r, e := c.Conn.(driver.ExecerContext).ExecContext(ctx, q, v)
	c.record(stage, e)
	return r, e
}
func (c *phase4Conn) QueryContext(ctx context.Context, q string, v []driver.NamedValue) (driver.Rows, error) {
	c.statement = q
	stage := c.stage(q)
	c.trace.mu.Lock()
	if c.trace.captureQueries {
		c.trace.queries = append(c.trace.queries, map[string]any{"stage": stage, "sql": q})
	}
	c.trace.mu.Unlock()
	r, e := c.Conn.(driver.QueryerContext).QueryContext(ctx, q, v)
	c.record(stage, e)
	if e != nil {
		return nil, e
	}
	return &phase4Rows{r, c, stage}, nil
}
func (c *phase4Conn) ResetSession(ctx context.Context) error {
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}
func (c *phase4Conn) IsValid() bool {
	if r, ok := c.Conn.(driver.Validator); ok {
		return r.IsValid()
	}
	return true
}
func (c *phase4Conn) CheckNamedValue(v *driver.NamedValue) error {
	if r, ok := c.Conn.(driver.NamedValueChecker); ok {
		return r.CheckNamedValue(v)
	}
	return driver.ErrSkip
}
func (t *phase4Tx) Commit() error {
	t.c.statement = "COMMIT"
	e := t.Tx.Commit()
	t.c.record("commit", e)
	return e
}
func (t *phase4Tx) Rollback() error {
	t.c.statement = "ROLLBACK"
	e := t.Tx.Rollback()
	t.c.record("rollback", e)
	return e
}
func (r *phase4Rows) Close() error {
	e := r.Rows.Close()
	r.c.record(r.query+"_close", e)
	return e
}

func (r *phase4Rows) Next(v []driver.Value) error {
	e := r.Rows.Next(v)
	r.c.record(r.query+"_rows", e)
	return e
}
func phase4Instrument(t *testing.T, h *harness, pool int) *phase4Trace {
	t.Helper()
	cfg, e := pq.NewConfig(os.Getenv("ACTIONGUARD_TEST_DSN"))
	if e != nil {
		t.Fatal(e)
	}
	cfg.User = h.role
	cfg.Password = "actionguard_test_only"
	if cfg.Runtime == nil {
		cfg.Runtime = map[string]string{}
	}
	cfg.Runtime["search_path"] = "pg_catalog,pg_temp"
	cfg.Runtime["timezone"] = "UTC"
	cfg.Runtime["synchronous_commit"] = "on"
	cfg.Runtime["application_name"] = "actionguard-reference"
	cfg.TargetSessionAttrs = pq.TargetSessionAttrsPrimary
	cfg.ConnectTimeout = 5 * time.Second
	connector, e := pq.NewConnectorConfig(cfg)
	if e != nil {
		t.Fatal(e)
	}
	connector.Dialer(boundedDialer{})
	trace := &phase4Trace{}
	old := h.runtime.pool
	h.runtime.pool = sql.OpenDB(phase4Connector{connector, trace})
	h.runtime.pool.SetMaxOpenConns(pool)
	h.runtime.pool.SetMaxIdleConns(pool)
	if e = old.Close(); e != nil {
		t.Fatal(e)
	}
	return trace
}

func TestPhase4RetryTrace(t *testing.T) {
	for _, mode := range []string{"hot", "independent"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t, "1000000")
			p := h.plan("trace", add())
			const count = 128
			for i := 0; i < count; i++ {
				if mode == "hot" && i > 0 {
					break
				}
				key := "hot"
				if mode == "independent" {
					key = fmt.Sprint("k", i)
				}
				h.seed(key, 500000)
			}
			trace := phase4Instrument(t, h, 16)
			initial, _, e := independentSnapshot(h, map[string]int64{"credits": 1000000})
			if e != nil {
				t.Fatal(e)
			}
			type call struct {
				Key    string `json:"key"`
				Result Result `json:"result"`
			}
			calls := make([]call, count)
			var wg sync.WaitGroup
			var next atomic.Int64
			barrier := make(chan struct{})
			for n := 0; n < 16; n++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-barrier
					for {
						i := int(next.Add(1) - 1)
						if i >= count {
							return
						}
						key := "hot"
						if mode == "independent" {
							key = fmt.Sprint("k", i)
						}
						id := fmt.Sprint("trace_", i)
						ctx := context.WithValue(h.ctx, phase4CallKey{}, id)
						calls[i] = call{key, h.runtime.ExecuteAdmissionV2(ctx, h.bound(p, id, key, "1", "", ""), RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})}
					}
				}()
			}
			close(barrier)
			wg.Wait()
			final, receipts, e := independentSnapshot(h, initial.Bounds)
			if e != nil {
				t.Fatal(e)
			}
			expected := initial
			for i, c := range calls {
				if c.Result.Status == Committed {
					var ok bool
					expected, ok, _ = oracle.Apply(expected, oracle.Action{ID: fmt.Sprint("trace_", i), Ops: []oracle.Op{{Kind: "add_counter", Key: oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{c.Key}}, Delta: 1}}})
					if !ok || receipts[fmt.Sprint("trace_", i)] != "committed" {
						t.Fatal("trace receipt/effect")
					}
				} else if c.Result.Status != Exhausted {
					t.Errorf("unexpected trace result %+v", c)
				}
			}
			if !oracle.Equivalent(expected, final) {
				t.Fatal("trace effect accounting")
			}
			assertHygiene(t, h)
			faultEvidence(t, map[string]any{"mode": mode, "initial": initial, "final": final, "calls": calls, "receipts": receipts, "intermediate_errors": trace.events, "transactions": trace.next, "scope": "test-only driver observation; undetermined early domains retained; not a throughput benchmark"})
		})
	}
}
