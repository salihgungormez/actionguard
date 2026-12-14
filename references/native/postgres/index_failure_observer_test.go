//go:build postgres

package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"github.com/lib/pq"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// Additional test-only observer. EOF is normal only for Rows.Next; a Query,
// Exec, Commit or Rollback EOF is retained. No production protocol is changed.
type failureTrace struct {
	mu             sync.Mutex
	next           int
	events         []map[string]any
	captureQueries bool
	queries        []map[string]any
}
type failureConnector struct {
	driver.Connector
	trace *failureTrace
}
type failureConn struct {
	driver.Conn
	trace     *failureTrace
	tx        int
	domain    string
	ctx       context.Context
	statement string
}
type failureTx struct {
	driver.Tx
	c *failureConn
}
type failureRows struct {
	driver.Rows
	c     *failureConn
	query string
}
type failureCallKey struct{}

func (c failureConnector) Connect(ctx context.Context) (driver.Conn, error) {
	raw, e := c.Connector.Connect(ctx)
	if e != nil {
		return nil, e
	}
	return &failureConn{Conn: raw, trace: c.trace}, nil
}
func (c *failureConn) record(stage string, e error) {
	if e == nil || (errors.Is(e, io.EOF) && strings.HasSuffix(stage, "_rows")) || errors.Is(e, driver.ErrSkip) {
		return
	}
	state := ""
	var pe *pq.Error
	if errors.As(e, &pe) {
		state = string(pe.Code)
	}
	c.trace.mu.Lock()
	defer c.trace.mu.Unlock()
	ctxError := ""
	if c.ctx != nil && c.ctx.Err() != nil {
		ctxError = c.ctx.Err().Error()
	}
	var ne net.Error
	timeout := errors.As(e, &ne) && ne.Timeout()
	c.trace.events = append(c.trace.events, map[string]any{"error_type": fmt.Sprintf("%T", e), "network_timeout": timeout, "context_error": ctxError, "transaction": c.tx, "call": c.ctx.Value(failureCallKey{}), "domain_at_error": c.domain, "stage": stage, "sql": c.statement, "sqlstate": state, "error": e.Error(), "time": time.Now().UTC().Format(time.RFC3339Nano)})
}
func (c *failureConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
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
	return &failureTx{tx, c}, nil
}
func (c *failureConn) stage(q string) string {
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
func (c *failureConn) ExecContext(ctx context.Context, q string, v []driver.NamedValue) (driver.Result, error) {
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
func (c *failureConn) QueryContext(ctx context.Context, q string, v []driver.NamedValue) (driver.Rows, error) {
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
	return &failureRows{r, c, stage}, nil
}
func (c *failureConn) ResetSession(ctx context.Context) error {
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}
func (c *failureConn) IsValid() bool {
	if r, ok := c.Conn.(driver.Validator); ok {
		return r.IsValid()
	}
	return true
}
func (c *failureConn) CheckNamedValue(v *driver.NamedValue) error {
	if r, ok := c.Conn.(driver.NamedValueChecker); ok {
		return r.CheckNamedValue(v)
	}
	return driver.ErrSkip
}
func (t *failureTx) Commit() error {
	t.c.statement = "COMMIT"
	e := t.Tx.Commit()
	t.c.record("commit", e)
	return e
}
func (t *failureTx) Rollback() error {
	t.c.statement = "ROLLBACK"
	e := t.Tx.Rollback()
	t.c.record("rollback", e)
	return e
}
func (r *failureRows) Close() error {
	e := r.Rows.Close()
	r.c.record(r.query+"_close", e)
	return e
}

func (r *failureRows) Next(v []driver.Value) error {
	e := r.Rows.Next(v)
	r.c.record(r.query+"_rows", e)
	return e
}
func failureInstrument(t *testing.T, h *harness, pool int) *failureTrace {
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
	trace := &failureTrace{}
	old := h.runtime.pool
	h.runtime.pool = sql.OpenDB(failureConnector{connector, trace})
	h.runtime.pool.SetMaxOpenConns(pool)
	h.runtime.pool.SetMaxIdleConns(8)
	if e = old.Close(); e != nil {
		t.Fatal(e)
	}
	return trace
}

func TestIndexedFailureObserverEOF(t *testing.T) {
	tr := &failureTrace{}
	c := &failureConn{trace: tr, ctx: context.Background(), domain: "business", statement: "COMMIT"}
	c.record("commit", io.EOF)
	c.record("business_statement", io.EOF)
	c.record("business_statement_rows", io.EOF)
	if len(tr.events) != 2 {
		t.Fatal("lost meaningful EOF or recorded normal row exhaustion", tr.events)
	}
	if r := errorResult(io.EOF, true); r.Status != Unknown || r.AutomaticRetryEligible {
		t.Fatal(r)
	}
	raw := &net.OpError{Op: "read", Net: "unix", Err: os.ErrDeadlineExceeded}
	c.record("business_statement", raw)
	if tr.events[2]["network_timeout"] != true || tr.events[2]["context_error"] != "" {
		t.Fatal(tr.events[2])
	}
}
