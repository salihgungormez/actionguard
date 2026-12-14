//go:build postgres

package transport

import (
	a "actionguard.dev/actionguard/adaptive"
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/experimental-core/core"
	"actionguard.dev/experimental-core/intent"
	"actionguard.dev/experimental-core/internal/testdb"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReleaseTLSPostgres(t *testing.T) {
	for _, ad := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, policy := range []core.Policy{core.Direct, core.Pairwise, core.Indexed, core.Adaptive} {
			t.Run(fmt.Sprintf("%s/%s", ad, policy), func(t *testing.T) {
				f := testdb.New(t)
				history := map[string]any{"stage": "fixture", "connection_limit": 2}
				t.Cleanup(func() {
					ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
					defer stop()
					history["failed"] = t.Failed()
					rows, e := f.Snapshot(ctx)
					history["rows"] = rows
					if e != nil {
						history["snapshot_error"] = e.Error()
					}
					testdb.Evidence(t, history)
				})
				if e := f.Owner.SeedCounter(f.Ctx, "credits", "tenant", []string{"a"}, 5); e != nil {
					t.Fatal(e)
				}
				store, e := intent.New(filepath.Join(t.TempDir(), "intent"), 16)
				if e != nil {
					t.Fatal(e)
				}
				cfg := core.Config{DSN: f.DSN, Schema: f.Schema, Admission: ad, Policy: policy, Workers: 4, Capacity: 32, Retry: postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}, Store: store}
				if policy == core.Adaptive {
					cfg.Initial = a.Indexed
				}
				h, e := core.Open(f.Ctx, cfg)
				if e != nil {
					t.Fatal(e)
				}
				defer func() {
					ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
					defer stop()
					if e := h.Shutdown(ctx); e != nil {
						t.Error(e)
					}
				}()
				plan, e := h.Compile(f.Ctx, f.Counter)
				if e != nil {
					t.Fatal(e)
				}
				token := strings.Repeat("x", 64)
				handler, e := New(h, Options{Credentials: []Credential{{token, "tenant", []string{plan}, true}}, MaxConcurrent: 4})
				if e != nil {
					t.Fatal(e)
				}
				server := httptest.NewUnstartedServer(handler)
				listener, e := LimitListener(server.Listener, 2)
				if e != nil {
					t.Fatal(e)
				}
				server.Listener = listener
				server.StartTLS()
				defer server.Close()
				client := server.Client()
				defer client.CloseIdleConnections()
				call := func(path, credential string, v any) (int, map[string]json.RawMessage) {
					b, _ := json.Marshal(v)
					r, e := http.NewRequestWithContext(f.Ctx, "POST", server.URL+"/experimental/v1/actions/"+path, bytes.NewReader(b))
					if e != nil {
						t.Fatal(e)
					}
					r.Header.Set("Authorization", "Bearer "+credential)
					r.Header.Set("Content-Type", "application/json")
					response, e := client.Do(r)
					if e != nil {
						t.Fatal(e)
					}
					defer response.Body.Close()
					if response.TLS == nil {
						t.Fatal("not actual TLS")
					}
					raw, e := io.ReadAll(io.LimitReader(response.Body, 65537))
					if e != nil {
						t.Fatal(e)
					}
					var body map[string]json.RawMessage
					if e = json.Unmarshal(raw, &body); e != nil {
						t.Fatal(e)
					}
					return response.StatusCode, body
				}
				input := map[string]any{"api_version": APIVersion, "plan_digest": plan, "request_key": "tls", "inputs": map[string]string{"account": "a", "amount": "1"}}
				if code, _ := call("bind", strings.Repeat("z", 64), input); code != 401 {
					t.Fatal("unauthorized TLS", code)
				}
				code, body := call("bind", token, input)
				if code != 200 {
					t.Fatal(code, body)
				}
				var fp string
				json.Unmarshal(body["fingerprint"], &fp)
				input["fingerprint"] = fp
				code, body = call("execute", token, input)
				var outcome postgres.Result
				json.Unmarshal(body["result"], &outcome)
				if code != 200 || outcome.Status != postgres.Committed {
					t.Fatal(code, outcome)
				}
				code, body = call("reconcile", token, map[string]string{"api_version": APIVersion, "request_key": "tls", "fingerprint": fp})
				var observed postgres.Result
				json.Unmarshal(body["result"], &observed)
				if code != 200 || observed.Status != postgres.Replayed || f.Value(t, "tenant") != 4 {
					t.Fatal(code, observed)
				}
				history["outcome"] = outcome
				history["observation"] = observed
				history["tls"] = true
				history["stage"] = "completed"
			})
		}
	}
}
