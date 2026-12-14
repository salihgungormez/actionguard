//go:build postgres

package scheduler

import (
	"actionguard.dev/actionguard/postgres"
	"encoding/binary"
	"github.com/lib/pq"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Owned loopback proxy cuts a real PostgreSQL business COMMIT before delivery or
// after observing its real CommandComplete. It fabricates no SQL results.
func commitProxy(t *testing.T, dsn string, delivered bool) (string, *atomic.Bool) {
	t.Helper()
	cfg, e := pq.NewConfig(dsn)
	if e != nil {
		t.Fatal(e)
	}
	if !strings.HasPrefix(cfg.Host, "/") {
		t.Fatal("fault fixture requires dedicated Unix socket target")
	}
	ln, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	observed := &atomic.Bool{}
	var commits atomic.Int32
	var mu sync.Mutex
	all := []net.Conn{}
	var wg sync.WaitGroup
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			client, e := ln.Accept()
			if e != nil {
				return
			}
			server, e := net.DialTimeout("unix", cfg.Host+"/.s.PGSQL."+stringPort(cfg.Port), 3*time.Second)
			if e != nil {
				client.Close()
				continue
			}
			mu.Lock()
			all = append(all, client, server)
			mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer client.Close()
				defer server.Close()
				var armed atomic.Bool
				forwardDone := make(chan struct{})
				go func() {
					defer close(forwardDone)
					defer server.Close()
					header := make([]byte, 4)
					if _, e := io.ReadFull(client, header); e != nil {
						return
					}
					n := int(binary.BigEndian.Uint32(header))
					if n < 8 || n > 1<<20 {
						return
					}
					body := make([]byte, n-4)
					if _, e := io.ReadFull(client, body); e != nil {
						return
					}
					if _, e := server.Write(append(header, body...)); e != nil {
						return
					}
					for {
						h := make([]byte, 5)
						if _, e := io.ReadFull(client, h); e != nil {
							return
						}
						n := int(binary.BigEndian.Uint32(h[1:]))
						if n < 4 || n > 1<<20 {
							return
						}
						b := make([]byte, n-4)
						if _, e := io.ReadFull(client, b); e != nil {
							return
						}
						cut := h[0] == 'Q' && string(b) == "COMMIT\x00" && commits.Add(1) == 2
						if cut {
							armed.Store(true)
							if !delivered {
								client.Close()
								return
							}
						}
						if _, e := server.Write(append(h, b...)); e != nil {
							return
						}
					}
				}()
				for {
					h := make([]byte, 5)
					if _, e := io.ReadFull(server, h); e != nil {
						break
					}
					n := int(binary.BigEndian.Uint32(h[1:]))
					if n < 4 || n > 1<<20 {
						break
					}
					b := make([]byte, n-4)
					if _, e := io.ReadFull(server, b); e != nil {
						break
					}
					if armed.Load() {
						if h[0] == 'C' && string(b) == "COMMIT\x00" {
							observed.Store(true)
						}
						if h[0] == 'Z' {
							break
						}
						continue
					}
					if _, e := client.Write(append(h, b...)); e != nil {
						break
					}
				}
				client.Close()
				server.Close()
				<-forwardDone
			}()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		<-acceptDone
		mu.Lock()
		for _, c := range all {
			c.Close()
		}
		mu.Unlock()
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("owned proxy cleanup timeout")
		}
	})
	return dsn + " host=127.0.0.1 port=" + stringPort(ln.Addr().(*net.TCPAddr).Port) + " sslmode=disable", observed
}
func stringPort[T ~int | ~uint16](n T) string {
	const digits = "0123456789"
	if n == 0 {
		return "0"
	}
	out := ""
	for n > 0 {
		out = string(digits[n%10]) + out
		n /= 10
	}
	return out
}
func TestSchedulerPostgresAmbiguousCommit(t *testing.T) {
	for _, protocol := range []Protocol{V1, V2} {
		for _, delivered := range []bool{false, true} {
			name := string(protocol) + "/before_send"
			if delivered {
				name = string(protocol) + "/after_commit"
			}
			t.Run(name, func(t *testing.T) {
				h := pgHarness(t)
				plan, program := h.plan(t, false)
				if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"a"}, 50); e != nil {
					t.Fatal(e)
				}
				dsn, observed := commitProxy(t, h.runtimeDSN, delivered)
				cut, e := postgres.Open(h.ctx, dsn, h.schema)
				if e != nil {
					t.Fatal(e)
				}
				defer cut.Close()
				c := config()
				c.Protocol = protocol
				c.Policy.MaxAttempts = 4
				s, e := New(cut, c)
				if e != nil {
					t.Fatal(e)
				}
				p, e := Prepare(plan, program, payload("a", "-1", 0, 1), "tenant", "uncertain")
				if e != nil {
					t.Fatal(e)
				}
				o := wait(t, h.ctx, submit(t, s, h.ctx, p))
				shutdown(t, s)
				if o.Result == nil || o.Result.Status != postgres.Unknown || o.Result.AutomaticRetryEligible || o.Result.AdmissionAttempts != 1 || o.Result.BusinessAttempts != 1 {
					t.Fatal("ambiguous outcome or blind retry", o)
				}
				if observed.Load() != delivered {
					t.Fatal("COMMIT observation mismatch")
				}
				r := h.run.Reconcile(h.ctx, "tenant", "uncertain", p.bound.Fingerprint())
				if delivered && r.Status != postgres.Replayed {
					t.Fatal("lost committed receipt", r)
				}
				if !delivered && r.Status != postgres.Unknown {
					t.Fatal("unsent transaction became success", r)
				}
				// Explicit caller resumption, never an automatic scheduler retry.
				s2, e := New(h.run, c)
				if e != nil {
					t.Fatal(e)
				}
				defer shutdown(t, s2)
				resolved := wait(t, h.ctx, submit(t, s2, h.ctx, p))
				want := postgres.Committed
				if delivered {
					want = postgres.Replayed
				}
				if resolved.Result.Status != want || h.value(t, "tenant", "a") != 49 {
					t.Fatal("same-identity reconciliation", resolved)
				}
				evidence(t, map[string]any{"protocol": protocol, "delivered": delivered, "commit_observed": observed.Load(), "outcome": o, "reconcile": r, "resumed": resolved, "final_value": 49, "oracle": "PASS"})
			})
		}
	}
}
