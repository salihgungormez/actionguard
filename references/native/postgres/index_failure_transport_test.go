package postgres

import (
	"context"
	"net"
	"os"
	"testing"
	"time"
)

// Synthetic I/O only: verify the unchanged fixed ceiling and classification.
// No real server/network execution is claimed by this unit test.
type failureDeadlineConn struct {
	net.Conn
	read, write time.Time
}

func (c *failureDeadlineConn) SetReadDeadline(d time.Time) error  { c.read = d; return nil }
func (c *failureDeadlineConn) SetWriteDeadline(d time.Time) error { c.write = d; return nil }
func (c *failureDeadlineConn) Read([]byte) (int, error) {
	return 0, &net.OpError{Op: "read", Net: "unix", Err: os.ErrDeadlineExceeded}
}
func (c *failureDeadlineConn) Write([]byte) (int, error) {
	return 0, &net.OpError{Op: "write", Net: "unix", Err: os.ErrDeadlineExceeded}
}
func TestIndexedFailureTransportClassification(t *testing.T) {
	raw := &failureDeadlineConn{}
	c := boundedConn{raw}
	start := time.Now()
	_, e := c.Read(make([]byte, 1))
	if raw.read.Before(start.Add(15*time.Second)) || raw.read.After(time.Now().Add(15*time.Second)) {
		t.Fatal("read ceiling changed", raw.read)
	}
	var _ net.Error = e.(*net.OpError)
	if r := errorResult(e, false); r.Status != Infrastructure || r.SQLState != "" || r.AutomaticRetryEligible {
		t.Fatal("unexpired-context transport failure is infrastructure", r)
	}
	if r := errorResult(e, true); r.Status != Unknown || r.AutomaticRetryEligible {
		t.Fatal("commit uncertainty must never become retryable", r)
	}
	if context.Background().Err() != nil {
		t.Fatal("control context invalid")
	}
	_, _ = c.Write([]byte{1})
	if raw.write.Before(start.Add(15*time.Second)) || raw.write.After(time.Now().Add(15*time.Second)) {
		t.Fatal("write ceiling changed", raw.write)
	}
}
