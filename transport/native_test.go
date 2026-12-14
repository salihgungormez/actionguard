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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func post(t *testing.T, url, token, path string, body any) (int, map[string]json.RawMessage) {
	t.Helper()
	b, _ := json.Marshal(body)
	r, e := http.NewRequest("POST", url+"/experimental/v1/actions/"+path, bytes.NewReader(b))
	if e != nil {
		t.Fatal(e)
	}
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 35 * time.Second}
	res, e := client.Do(r)
	if e != nil {
		t.Fatal(e)
	}
	defer res.Body.Close()
	raw, e := io.ReadAll(io.LimitReader(res.Body, 65537))
	if e != nil {
		t.Fatal(e)
	}
	var out map[string]json.RawMessage
	if e = json.Unmarshal(raw, &out); e != nil {
		t.Fatal(e, string(raw))
	}
	return res.StatusCode, out
}
func TestCoreHTTPPostgres(t *testing.T) {
	for _, admission := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, policy := range []core.Policy{core.Direct, core.Pairwise, core.Indexed, core.Adaptive} {
			t.Run(fmt.Sprintf("%s/%s", admission, policy), func(t *testing.T) {
				f := testdb.New(t)
				for tenant, n := range map[string]int64{"tenant_a": 5, "tenant_b": 10} {
					if e := f.Owner.SeedCounter(f.Ctx, "credits", tenant, []string{"a"}, n); e != nil {
						t.Fatal(e)
					}
				}
				store, e := intent.New(filepath.Join(t.TempDir(), "intents"), 64)
				if e != nil {
					t.Fatal(e)
				}
				cfg := core.Config{DSN: f.DSN, Schema: f.Schema, Admission: admission, Policy: policy, Workers: 4, Capacity: 32, Retry: postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}, Store: store}
				if policy == core.Adaptive {
					cfg.Initial = a.Indexed
				}
				h, e := core.Open(f.Ctx, cfg)
				if e != nil {
					t.Fatal(e)
				}
				defer func() {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if e := h.Shutdown(ctx); e != nil {
						t.Error(e)
					}
				}()
				credit, e := h.Compile(f.Ctx, f.Counter)
				if e != nil {
					t.Fatal(e)
				}
				appt, e := h.Compile(f.Ctx, f.Appointment)
				if e != nil {
					t.Fatal(e)
				}
				mixed, e := h.Compile(f.Ctx, f.Mixed)
				if e != nil {
					t.Fatal(e)
				}
				ta, tb := strings.Repeat("a", 64), strings.Repeat("b", 64)
				handler, e := New(h, Options{[]Credential{{ta, "tenant_a", []string{credit, appt, mixed}, true}, {tb, "tenant_b", []string{credit, appt, mixed}, true}}, 16, true})
				if e != nil {
					t.Fatal(e)
				}
				server := httptest.NewServer(handler)
				defer server.Close()
				cmd := exec.CommandContext(f.Ctx, nativeNode(), "--experimental-strip-types", "../sdk/native-example.mjs")
				cmd.Env = append(os.Environ(), "AG_EXAMPLE_RUN_ID=", "AG_CORE_HTTP_URL="+server.URL, "AG_CORE_TOKEN="+ta, "AG_CORE_CREDIT_PLAN="+credit, "AG_CORE_APPOINTMENT_PLAN="+appt)
				raw, e := cmd.CombinedOutput()
				if e != nil {
					t.Fatal("actual NodeSDK HTTP/PG example", e, string(raw))
				}
				makeReq := func(plan, key string, inputs map[string]string) map[string]any {
					return map[string]any{"api_version": APIVersion, "plan_digest": plan, "request_key": key, "inputs": inputs}
				}
				invoke := func(token, plan, key string, inputs map[string]string) postgres.Result {
					r := makeReq(plan, key, inputs)
					code, b := post(t, server.URL, token, "bind", r)
					if code != 200 {
						t.Fatal(code, b)
					}
					var fp string
					json.Unmarshal(b["fingerprint"], &fp)
					r["fingerprint"] = fp
					code, b = post(t, server.URL, token, "execute", r)
					if code != 200 {
						t.Fatal(code, b)
					}
					var result postgres.Result
					if e := json.Unmarshal(b["result"], &result); e != nil {
						t.Fatal(e)
					}
					return result
				}
				other := invoke(tb, credit, "credit", map[string]string{"account": "a", "amount": "1"})
				if other.Status != postgres.Committed {
					t.Fatal(other)
				}
				code, cross := post(t, server.URL, ta, "reconcile", map[string]string{"api_version": APIVersion, "request_key": "credit", "fingerprint": other.Fingerprint})
				var crossResult postgres.Result
				json.Unmarshal(cross["result"], &crossResult)
				if code != 200 || crossResult.Status != postgres.Rejected || crossResult.Code != "request_identity_mismatch" {
					t.Fatal("cross tenant receipt disclosure", code, crossResult)
				}
				bad := makeReq(credit, "forged", map[string]string{"account": "a", "amount": "1"})
				bad["tenant"] = "tenant_b"
				if code, _ := post(t, server.URL, ta, "bind", bad); code != 400 {
					t.Fatal("untrusted tenant accepted", code)
				}
				failed := invoke(ta, mixed, "atomic_reject", map[string]string{"account": "a", "amount": "1", "artist": "artist", "start": "2026-12-12T12:30:00Z", "end": "2026-12-12T12:45:00Z"})
				if failed.Status != postgres.Rejected || failed.SQLState != "23P01" {
					t.Fatal(failed)
				}
				adjacent := invoke(ta, appt, "adjacent", map[string]string{"artist": "artist", "start": "2026-12-12T13:00:00Z", "end": "2026-12-12T14:00:00Z"})
				if adjacent.Status != postgres.Committed {
					t.Fatal(adjacent)
				}
				if f.Value(t, "tenant_a") != 4 || f.Value(t, "tenant_b") != 9 {
					t.Fatal("atomic/tenant counter oracle")
				}
				rows := f.Rows(t)
				if len(rows["r_calendar"]) != 2 || len(rows["requests"]) != 5 {
					t.Fatal("receipt/effect counts", len(rows["r_calendar"]), len(rows["requests"]))
				}
				// Real response loss after native completion; no SQL response is fabricated.
				withheld := make(chan []byte, 2)
				lossy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					rr := httptest.NewRecorder()
					handler.ServeHTTP(rr, r)
					withheld <- append([]byte{}, rr.Body.Bytes()...)
					conn, _, e := w.(http.Hijacker).Hijack()
					if e == nil {
						conn.Close()
					}
				}))
				defer lossy.Close()
				request := makeReq(credit, "lost_response", map[string]string{"account": "a", "amount": "1"})
				_, b := post(t, server.URL, ta, "bind", request)
				var fp string
				json.Unmarshal(b["fingerprint"], &fp)
				request["fingerprint"] = fp
				payload, _ := json.Marshal(request)
				req, _ := http.NewRequest("POST", lossy.URL+"/experimental/v1/actions/execute", bytes.NewReader(payload))
				req.Header.Set("Authorization", "Bearer "+ta)
				req.Header.Set("Content-Type", "application/json")
				client := &http.Client{Timeout: 35 * time.Second}
				res, err := client.Do(req)
				if res != nil {
					res.Body.Close()
				}
				if err == nil {
					t.Fatal("response loss not exercised")
				}
				_, observed := post(t, server.URL, ta, "reconcile", map[string]string{"api_version": APIVersion, "request_key": "lost_response", "fingerprint": fp})
				var observedResult postgres.Result
				json.Unmarshal(observed["result"], &observedResult)
				if observedResult.Status != postgres.Replayed || f.Value(t, "tenant_a") != 3 {
					t.Fatal("response loss reconciliation", observedResult)
				}
				testdb.Evidence(t, map[string]any{"admission": admission, "policy": policy, "node_output": string(raw), "cross_tenant": crossResult, "mixed_rejection": failed, "adjacent": adjacent, "response_withheld": string(<-withheld), "reconciled": observedResult, "rows": f.Rows(t), "http_stats": handler.Stats(), "core_metrics": h.Metrics()})
			})
		}
	}
}

func nativeNode() string {
	if n := os.Getenv("ACTIONGUARD_NODE"); n != "" {
		return n
	}
	return "node"
}
