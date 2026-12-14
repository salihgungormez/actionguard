package transport

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

type pipeListener struct {
	ready chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ready:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *pipeListener) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }
func TestConnectionLimitAndShutdown(t *testing.T) {
	base := &pipeListener{make(chan net.Conn, 3), make(chan struct{}), sync.Once{}}
	l, e := LimitListener(base, 2)
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	peers := []net.Conn{}
	for i := 0; i < 3; i++ {
		a, b := net.Pipe()
		base.ready <- a
		peers = append(peers, b)
		defer b.Close()
	}
	first, e := l.Accept()
	if e != nil {
		t.Fatal(e)
	}
	second, e := l.Accept()
	if e != nil {
		t.Fatal(e)
	}
	done := make(chan net.Conn, 1)
	go func() { c, _ := l.Accept(); done <- c }()
	// Exact occupied slot state establishes capacity; no timing-based pass.
	if len(l.(*limitedListener).slots) != 2 {
		t.Fatal("unbounded accepted sockets")
	}
	if e = first.Close(); e != nil {
		t.Fatal(e)
	}
	first.Close()
	var third net.Conn
	select {
	case third = <-done:
	case <-time.After(time.Second):
		t.Fatal("connection release did not wake accept")
	}
	if third == nil {
		t.Fatal("missing third")
	}
	canceled := make(chan error, 1)
	go func() { _, e := l.Accept(); canceled <- e }()
	if e = l.Close(); e != nil {
		t.Fatal(e)
	}
	select {
	case e = <-canceled:
		if !errors.Is(e, net.ErrClosed) {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown retained blocked accept")
	}
	second.Close()
	third.Close()
	if len(l.(*limitedListener).slots) != 0 {
		t.Fatal("connection charge leak")
	}
	stats, ok := ListenerStats(l)
	if !ok || stats.Live != 0 || stats.Peak != 2 || stats.Accepted != 3 || !stats.Closed {
		t.Fatal("aggregate lifecycle diagnostics", stats)
	}
}
func TestListenerBounds(t *testing.T) {
	if _, e := LimitListener(nil, 1); e == nil {
		t.Fatal("nil listener")
	}
	l := &pipeListener{make(chan net.Conn), make(chan struct{}), sync.Once{}}
	if _, e := LimitListener(l, 513); e == nil {
		t.Fatal("unbounded listener")
	}
}

func FuzzConnectionLifecycle(f *testing.F) {
	f.Add([]byte{0, 0, 1, 2, 3})
	f.Add([]byte{0, 1, 1, 0, 2})
	f.Fuzz(func(t *testing.T, steps []byte) {
		if len(steps) > 128 {
			return
		}
		base := &pipeListener{make(chan net.Conn, 4), make(chan struct{}), sync.Once{}}
		l, e := LimitListener(base, 4)
		if e != nil {
			t.Fatal(e)
		}
		closed := false
		var conns, peers []net.Conn
		defer func() {
			for _, c := range conns {
				c.Close()
			}
			for _, c := range peers {
				c.Close()
			}
			l.Close()
			if len(l.(*limitedListener).slots) != 0 {
				t.Error("leaked connection charge")
			}
		}()
		for _, step := range steps {
			switch step % 3 {
			case 0:
				if !closed && len(l.(*limitedListener).slots) < 4 {
					a, b := net.Pipe()
					base.ready <- a
					peers = append(peers, b)
					c, e := l.Accept()
					if e != nil {
						t.Fatal(e)
					}
					conns = append(conns, c)
				}
			case 1:
				if len(conns) > 0 {
					conns[len(conns)-1].Close()
					conns[len(conns)-1].Close()
					conns = conns[:len(conns)-1]
				}
			case 2:
				l.Close()
				closed = true
				if _, e := l.Accept(); !errors.Is(e, net.ErrClosed) {
					t.Fatal("accept after close", e)
				}
			}
		}
	})
}

func TestConnectionMetricSaturationAndCopies(t *testing.T) {
	base := &pipeListener{make(chan net.Conn, 1), make(chan struct{}), sync.Once{}}
	listener, e := LimitListener(base, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer listener.Close()
	l := listener.(*limitedListener)
	l.stats.Accepted = ^uint64(0)
	a, b := net.Pipe()
	defer b.Close()
	base.ready <- a
	c, e := listener.Accept()
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	s, ok := ListenerStats(listener)
	if !ok || !s.Saturated || s.Accepted != ^uint64(0) || s.Live != 1 {
		t.Fatal(s)
	}
	s.Live = 999
	again, _ := ListenerStats(listener)
	if again.Live != 1 {
		t.Fatal("aliased diagnostics")
	}
}
