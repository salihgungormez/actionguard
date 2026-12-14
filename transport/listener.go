package transport

import (
	"errors"
	"net"
	"sync"
)

// LimitListener bounds accepted live connections, including idle and TLS
// handshakes. Handler concurrency alone cannot impose this bound. Close stops
// acceptance; Server.Shutdown/Close owns the lifetime of accepted connections.
func LimitListener(l net.Listener, max int) (net.Listener, error) {
	if l == nil || max < 1 || max > 512 {
		return nil, errors.New("invalid connection limit")
	}
	return &limitedListener{Listener: l, slots: make(chan struct{}, max), done: make(chan struct{})}, nil
}

type ConnectionStats struct {
	Live, Peak        int
	Accepted          uint64
	Saturated, Closed bool
}

// ListenerStats exposes only bounded aggregate operator diagnostics, no peers.
func ListenerStats(l net.Listener) (ConnectionStats, bool) {
	v, ok := l.(*limitedListener)
	if !ok {
		return ConnectionStats{}, false
	}
	v.statsMu.Lock()
	defer v.statsMu.Unlock()
	s := v.stats
	select {
	case <-v.done:
		s.Closed = true
	default:
	}
	return s, true
}

type limitedListener struct {
	statsMu sync.Mutex
	stats   ConnectionStats
	net.Listener
	slots chan struct{}
	done  chan struct{}
	once  sync.Once
	err   error
}

func (l *limitedListener) Accept() (net.Conn, error) {
	select {
	case <-l.done:
		return nil, net.ErrClosed
	default:
	}
	select {
	case l.slots <- struct{}{}:
	case <-l.done:
		return nil, net.ErrClosed
	}
	c, e := l.Listener.Accept()
	if e != nil {
		<-l.slots
		return nil, e
	}
	select {
	case <-l.done:
		c.Close()
		<-l.slots
		return nil, net.ErrClosed
	default:
	}
	l.statsMu.Lock()
	l.stats.Live++
	if l.stats.Live > l.stats.Peak {
		l.stats.Peak = l.stats.Live
	}
	if l.stats.Accepted == ^uint64(0) {
		l.stats.Saturated = true
	} else {
		l.stats.Accepted++
	}
	l.statsMu.Unlock()
	return &limitedConn{Conn: c, release: func() { l.statsMu.Lock(); l.stats.Live--; l.statsMu.Unlock(); <-l.slots }}, nil
}
func (l *limitedListener) Close() error {
	l.once.Do(func() { close(l.done); l.err = l.Listener.Close() })
	return l.err
}

type limitedConn struct {
	net.Conn
	once    sync.Once
	release func()
	err     error
}

func (c *limitedConn) Close() error {
	c.once.Do(func() { c.err = c.Conn.Close(); c.release() })
	return c.err
}
