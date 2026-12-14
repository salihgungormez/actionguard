// Package calibration contains benchmark-only driver observation. It never
// decides whether to retry, commit, or reject an operation.
package calibration

import (
	"context"
	"database/sql/driver"
	"errors"
	"github.com/lib/pq"
	"io"
	"strings"
	"sync"
	"time"
)

type key struct{}
type Event struct {
	Stage string `json:"stage"`
	State string `json:"sqlstate"`
	NS    int64  `json:"ns"`
}
type Sample struct {
	Mu             sync.Mutex `json:"-"`
	AdmissionNS    int64      `json:"admission_ns"`
	BusinessNS     int64      `json:"business_ns"`
	UndeterminedNS int64      `json:"undetermined_ns"`
	DriverNS       int64      `json:"driver_ns"`
	Transactions   int        `json:"transactions"`
	Errors         []Event    `json:"errors"`
}

func WithSample(ctx context.Context, s *Sample) context.Context {
	return context.WithValue(ctx, key{}, s)
}
func (s *Sample) record(stage string, start time.Time, err error) {
	if s == nil {
		return
	}
	ns := time.Since(start).Nanoseconds()
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.DriverNS += ns
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, driver.ErrSkip) {
		var p *pq.Error
		state := ""
		if errors.As(err, &p) {
			state = string(p.Code)
		}
		s.Errors = append(s.Errors, Event{stage, state, ns})
	}
}

type connector struct{ driver.Connector }

func Wrap(c driver.Connector) driver.Connector { return connector{c} }
func (c connector) Connect(ctx context.Context) (driver.Conn, error) {
	v, e := c.Connector.Connect(ctx)
	if e != nil {
		return nil, e
	}
	return &conn{Conn: v}, nil
}

type conn struct {
	driver.Conn
	s      *Sample
	domain string
	began  time.Time
}

func (c *conn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	c.s, _ = ctx.Value(key{}).(*Sample)
	c.domain = "undetermined"
	c.began = time.Now()
	v, e := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
	c.s.record("begin", c.began, e)
	if e != nil {
		return nil, e
	}
	return &tx{Tx: v, c: c}, nil
}
func (c *conn) stage(q string) string {
	switch {
	case strings.HasPrefix(q, "INSERT INTO") && strings.Contains(q, `"requests"`):
		c.domain = "admission"
		return "request_insert"
	case strings.Contains(q, `"requests"`) && strings.HasPrefix(q, "UPDATE"):
		c.domain = "business"
		return "receipt_update"
	case strings.Contains(q, `"r_credits"`) || strings.Contains(q, `"r_calendar"`):
		c.domain = "business"
		return "business_statement"
	case strings.Contains(q, `"head"`):
		return "catalog_fence"
	case strings.Contains(q, `"requests"`):
		return "request_lookup"
	default:
		return "attestation_or_other"
	}
}
func (c *conn) ExecContext(ctx context.Context, q string, v []driver.NamedValue) (driver.Result, error) {
	stage := c.stage(q)
	start := time.Now()
	r, e := c.Conn.(driver.ExecerContext).ExecContext(ctx, q, v)
	c.s.record(stage, start, e)
	return r, e
}
func (c *conn) QueryContext(ctx context.Context, q string, v []driver.NamedValue) (driver.Rows, error) {
	stage := c.stage(q)
	start := time.Now()
	r, e := c.Conn.(driver.QueryerContext).QueryContext(ctx, q, v)
	c.s.record(stage, start, e)
	if e != nil {
		return nil, e
	}
	return &rows{Rows: r, s: c.s, stage: stage}, nil
}
func (c *conn) CheckNamedValue(v *driver.NamedValue) error {
	if x, ok := c.Conn.(driver.NamedValueChecker); ok {
		return x.CheckNamedValue(v)
	}
	return driver.ErrSkip
}
func (c *conn) ResetSession(ctx context.Context) error {
	if x, ok := c.Conn.(driver.SessionResetter); ok {
		return x.ResetSession(ctx)
	}
	return nil
}
func (c *conn) IsValid() bool {
	if x, ok := c.Conn.(driver.Validator); ok {
		return x.IsValid()
	}
	return true
}

type tx struct {
	driver.Tx
	c *conn
}

func (t *tx) end(stage string, fn func() error) error {
	start := time.Now()
	e := fn()
	t.c.s.record(stage, start, e)
	s := t.c.s
	if s != nil {
		s.Mu.Lock()
		ns := time.Since(t.c.began).Nanoseconds()
		switch t.c.domain {
		case "admission":
			s.AdmissionNS += ns
		case "business":
			s.BusinessNS += ns
		default:
			s.UndeterminedNS += ns
		}
		s.Transactions++
		s.Mu.Unlock()
	}
	return e
}
func (t *tx) Commit() error   { return t.end("commit", t.Tx.Commit) }
func (t *tx) Rollback() error { return t.end("rollback", t.Tx.Rollback) }

type rows struct {
	driver.Rows
	s     *Sample
	stage string
}

func (r *rows) Next(v []driver.Value) error {
	start := time.Now()
	e := r.Rows.Next(v)
	r.s.record(r.stage+"_rows", start, e)
	return e
}
func (r *rows) Close() error {
	start := time.Now()
	e := r.Rows.Close()
	r.s.record(r.stage+"_close", start, e)
	return e
}

// Snapshot prevents late driver cleanup from mutating a completed history record.
func (s *Sample) Snapshot() *Sample {
	if s == nil {
		return nil
	}
	s.Mu.Lock()
	defer s.Mu.Unlock()
	return &Sample{AdmissionNS: s.AdmissionNS, BusinessNS: s.BusinessNS, UndeterminedNS: s.UndeterminedNS, DriverNS: s.DriverNS, Transactions: s.Transactions, Errors: append([]Event(nil), s.Errors...)}
}
