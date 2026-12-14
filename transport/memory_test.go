package transport

import (
	"encoding/json"
	"fmt"
	"net"
	"runtime"
	"sync"
	"testing"
)

// A short, fully reported allocation probe. It is not a throughput benchmark
// or a measurement of production PostgreSQL/TLS load.
func TestReleaseMemoryProbe(t *testing.T) {
	runtime.GC()
	var before, held, after runtime.MemStats
	runtime.ReadMemStats(&before)
	startG := runtime.NumGoroutine()
	base := &pipeListener{make(chan net.Conn, 128), make(chan struct{}), sync.Once{}}
	l, e := LimitListener(base, 128)
	if e != nil {
		t.Fatal(e)
	}
	peers := make([]net.Conn, 0, 128)
	connections := make([]net.Conn, 0, 128)
	buffers := make([][]byte, 128)
	for i := 0; i < 128; i++ {
		a, b := net.Pipe()
		base.ready <- a
		peers = append(peers, b)
		c, e := l.Accept()
		if e != nil {
			t.Fatal(e)
		}
		connections = append(connections, c)
		buffers[i] = make([]byte, 8192)
		buffers[i][0] = 1
	}
	runtime.ReadMemStats(&held)
	g := runtime.NumGoroutine()
	runtime.KeepAlive(buffers)
	for _, c := range connections {
		c.Close()
	}
	for _, c := range peers {
		c.Close()
	}
	l.Close()
	buffers = nil
	connections = nil
	peers = nil
	runtime.GC()
	runtime.ReadMemStats(&after)
	raw, _ := json.Marshal(map[string]any{"scope": "128 bounded net.Pipe connections plus1MiB buffers; no PostgreSQL or TLS", "connections": 128, "heap_before": before.HeapAlloc, "heap_held": held.HeapAlloc, "heap_after_gc": after.HeapAlloc, "goroutines_before": startG, "goroutines_held": g, "charged_connections_after": len(l.(*limitedListener).slots)})
	fmt.Println(string(raw))
	if len(l.(*limitedListener).slots) != 0 {
		t.Fatal("connection charge leaked")
	}
}
