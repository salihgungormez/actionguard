package transport

import (
	"actionguard.dev/actionguard/postgres"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

type fakeGateway struct {
	binds, executes, observes int
	tenant                    string
}

var d = "sha256:" + strings.Repeat("a", 64)
var secret = strings.Repeat("b", 64)

func (f *fakeGateway) bind(_ context.Context, p string, _ []byte, tenant, _ string) (bound, error) {
	f.binds++
	f.tenant = tenant
	return bound{plan: p, fp: d}, nil
}
func (f *fakeGateway) execute(_ context.Context, _ bound) (postgres.Result, error) {
	f.executes++
	return postgres.Result{Status: postgres.Committed, Code: "acknowledged", PlanDigest: d, Fingerprint: d, AdmissionAttempts: 1, BusinessAttempts: 1}, nil
}
func (f *fakeGateway) observe(_ context.Context, tenant, _, fp string) (postgres.Result, error) {
	f.observes++
	f.tenant = tenant
	return postgres.Result{Status: postgres.Unknown, Code: "reconciliation_unresolved", Fingerprint: fp}, nil
}
func fixture(t *testing.T) (*Handler, *fakeGateway) {
	t.Helper()
	f := &fakeGateway{}
	h, e := newHandler(f, Options{[]Credential{{secret, "trusted_tenant", []string{d}, true}}, 2, true})
	if e != nil {
		t.Fatal(e)
	}
	return h, f
}
func request(h *Handler, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "http://localhost/experimental/v1/actions/"+path, strings.NewReader(body))
	r.RemoteAddr = "127.0.0.1:1000"
	r.Header.Set("Authorization", "Bearer "+secret)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}
func validBody() string {
	return `{"api_version":"actionguard.experimental/v1","plan_digest":"` + d + `","request_key":"key","inputs":{"amount":"1"}}`
}
func TestAuthenticatedBindExecuteObserve(t *testing.T) {
	h, f := fixture(t)
	w := request(h, "bind", validBody())
	if w.Code != 200 || f.tenant != "trusted_tenant" || f.executes != 0 {
		t.Fatal(w.Code, w.Body.String(), f)
	}
	var b map[string]string
	if e := json.Unmarshal(w.Body.Bytes(), &b); e != nil || b["fingerprint"] != d {
		t.Fatal(b, e)
	}
	execute := strings.TrimSuffix(validBody(), "}") + `,"fingerprint":"` + d + `"}`
	w = request(h, "execute", execute)
	if w.Code != 200 || f.executes != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	w = request(h, "reconcile", `{"api_version":"actionguard.experimental/v1","request_key":"key","fingerprint":"`+d+`"}`)
	if w.Code != 200 || f.observes != 1 {
		t.Fatal(w.Code)
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("sensitive response cached")
	}
}
func TestAmbiguityAndTenantAreRejected(t *testing.T) {
	h, f := fixture(t)
	cases := []string{strings.TrimSuffix(validBody(), "}") + `,"tenant":"evil"}`, strings.Replace(validBody(), `"request_key":"key"`, `"request_key":"first","request_key":"key"`, 1), strings.Replace(validBody(), `"amount":"1"`, `"amount":1`, 1), strings.Replace(validBody(), `"api_version":"actionguard.experimental/v1"`, `"api_version":"other"`, 1)}
	for _, body := range cases {
		if w := request(h, "bind", body); w.Code != 400 {
			t.Fatal(w.Code, body)
		}
	}
	if f.binds != 0 {
		t.Fatal("invalid request reached binder")
	}
}
func TestNoProxyTrustOrDuplicateAuthorization(t *testing.T) {
	h, f := fixture(t)
	for _, which := range []int{0, 1} {
		r := httptest.NewRequest("POST", "http://localhost/experimental/v1/actions/bind", strings.NewReader(validBody()))
		r.RemoteAddr = "192.0.2.1:1000"
		r.Header.Set("Authorization", "Bearer "+secret)
		r.Header.Set("X-Forwarded-For", "127.0.0.1")
		if which == 1 {
			r.RemoteAddr = "127.0.0.1:1000"
			r.Header.Add("Authorization", "Bearer "+secret)
		}
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 401 {
			t.Fatal(w.Code)
		}
	}
	if f.binds != 0 {
		t.Fatal(f)
	}
}
func TestBoundsAndPlanScope(t *testing.T) {
	h, f := fixture(t)
	bad := strings.Replace(validBody(), d, "sha256:"+strings.Repeat("c", 64), 1)
	if request(h, "bind", bad).Code != 400 {
		t.Fatal("plan scope bypass")
	}
	h.sem <- struct{}{}
	h.sem <- struct{}{}
	if request(h, "bind", validBody()).Code != 429 {
		t.Fatal("HTTP backpressure")
	}
	<-h.sem
	<-h.sem
	if f.binds != 0 {
		t.Fatal(f)
	}
	if h.Stats().Busy != 1 {
		t.Fatal(h.Stats())
	}
}
func TestFingerprintMismatchDoesNotExecute(t *testing.T) {
	h, f := fixture(t)
	bad := strings.TrimSuffix(validBody(), "}") + `,"fingerprint":"sha256:` + strings.Repeat("c", 64) + `"}`
	if request(h, "execute", bad).Code != 409 || f.executes != 0 {
		t.Fatal(f)
	}
}
func TestCredentialAliasingAndNoPlaintext(t *testing.T) {
	f := &fakeGateway{}
	opts := Options{[]Credential{{secret, "tenant", []string{d}, true}}, 1, false}
	h, e := newHandler(f, opts)
	if e != nil {
		t.Fatal(e)
	}
	opts.Credentials[0].Plans[0] = "changed"
	if !h.principals[0].plans[d] {
		t.Fatal("scope alias")
	}
	if request(h, "bind", validBody()).Code != 401 {
		t.Fatal("plaintext allowed without opt-in")
	}
	opts.Credentials = append(opts.Credentials, opts.Credentials[0])
	if _, e = newHandler(f, opts); e == nil {
		t.Fatal("ambiguous credential")
	}
}
func FuzzHTTPEnvelope(f *testing.F) {
	f.Add(validBody())
	f.Add(`{"tenant":"evil"}`)
	f.Fuzz(func(t *testing.T, body string) {
		if len(body) > 256*1024+1 {
			return
		}
		h, _ := fixture(t)
		w := request(h, "execute", body)
		if w.Code < 200 || w.Code >= 500 {
			t.Fatal("unbounded/parser server failure", w.Code)
		}
	})
}
