package postgres

import (
	"context"
	"net"
	"time"
)

// A fixed I/O ceiling bounds a stalled socket even if the server cannot accept a
// cancellation connection. Context cancellation is additionally handled by pq.
// This is transport cleanup, never a retry or commit-knowledge oracle.
type boundedDialer struct{}
type boundedConn struct{ net.Conn }

func (b boundedDialer) Dial(network, address string) (net.Conn, error) {
	return b.DialContext(context.Background(), network, address)
}
func (b boundedDialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return b.DialContext(ctx, network, address)
}
func (boundedDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	c, e := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, address)
	if e != nil {
		return nil, e
	}
	return boundedConn{c}, nil
}
func (c boundedConn) Read(b []byte) (int, error) {
	if e := c.Conn.SetReadDeadline(time.Now().Add(15 * time.Second)); e != nil {
		return 0, e
	}
	return c.Conn.Read(b)
}
func (c boundedConn) Write(b []byte) (int, error) {
	if e := c.Conn.SetWriteDeadline(time.Now().Add(15 * time.Second)); e != nil {
		return 0, e
	}
	return c.Conn.Write(b)
}
