package calibration

import (
	"context"
	"database/sql/driver"
	"errors"
	"github.com/lib/pq"
	"io"
	"testing"
	"time"
)

type fakeConn struct {
	driver.Conn
	options            driver.TxOptions
	commits, rollbacks int
}
type fakeTx struct{ c *fakeConn }

func (t fakeTx) Commit() error   { t.c.commits++; return &pq.Error{Code: "40001"} }
func (t fakeTx) Rollback() error { t.c.rollbacks++; return nil }
func (c *fakeConn) BeginTx(_ context.Context, o driver.TxOptions) (driver.Tx, error) {
	c.options = o
	return fakeTx{c}, nil
}
func (c *fakeConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	if q == "fail" {
		return nil, &pq.Error{Code: "40P01"}
	}
	return driver.RowsAffected(1), nil
}
func (c *fakeConn) QueryContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	return fakeRows{}, nil
}

type fakeRows struct{}

func (fakeRows) Columns() []string         { return []string{"x"} }
func (fakeRows) Close() error              { return nil }
func (fakeRows) Next([]driver.Value) error { return io.EOF }
func TestTransparentObservation(t *testing.T) {
	raw := &fakeConn{}
	c := &conn{Conn: raw}
	s := &Sample{}
	ctx := WithSample(context.Background(), s)
	tx, e := c.BeginTx(ctx, driver.TxOptions{Isolation: 6})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(ctx, `INSERT INTO "schema"."requests" VALUES($1)`, nil); e != nil {
		t.Fatal(e)
	}
	rows, e := c.QueryContext(ctx, "SELECT 1", nil)
	if e != nil {
		t.Fatal(e)
	}
	if !errors.Is(rows.Next(nil), io.EOF) {
		t.Fatal("EOF changed")
	}
	_ = rows.Close()
	if e = tx.Commit(); e == nil {
		t.Fatal("commit error suppressed")
	}
	if raw.options.Isolation != 6 || raw.commits != 1 || raw.rollbacks != 0 || s.Transactions != 1 || s.AdmissionNS <= 0 || len(s.Errors) != 1 || s.Errors[0].State != "40001" {
		t.Fatalf("observation changed execution or attribution: %+v", s)
	}
	tx, e = c.BeginTx(ctx, driver.TxOptions{Isolation: 6})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(ctx, "fail", nil); e == nil {
		t.Fatal("error suppressed")
	}
	_ = tx.Rollback()
	if s.UndeterminedNS <= 0 || raw.rollbacks != 1 || len(s.Errors) != 2 || s.Errors[1].State != "40P01" {
		t.Fatal("unknown domain/error lost")
	}
}
func TestNilObservation(t *testing.T) {
	c := &conn{Conn: &fakeConn{}}
	tx, e := c.BeginTx(context.Background(), driver.TxOptions{})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(context.Background(), "statement", nil); e != nil {
		t.Fatal(e)
	}
	_ = tx.Rollback()
}

func TestSnapshotDefensiveAndConcurrent(t *testing.T) {
	s := &Sample{Errors: []Event{{Stage: "old"}}}
	copy := s.Snapshot()
	s.Errors[0].Stage = "new"
	if copy.Errors[0].Stage != "old" {
		t.Fatal("snapshot alias")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			s.record("cleanup", time.Now(), &pq.Error{Code: "40001"})
		}
	}()
	for i := 0; i < 100; i++ {
		_ = s.Snapshot()
	}
	<-done
}
