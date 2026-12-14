// Package transport exposes an experimental single-host HTTP boundary.
package transport

import (
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/experimental-core/core"
	"actionguard.dev/experimental-core/internal/wirejson"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
)

const APIVersion = "actionguard.experimental/v1"

type Credential struct {
	Token, Tenant  string
	Plans          []string
	AllowReconcile bool
}
type Options struct {
	Credentials           []Credential
	MaxConcurrent         int
	AllowInsecureLoopback bool
}
type bound struct {
	native   *core.Request
	plan, fp string
}
type gateway interface {
	bind(context.Context, string, []byte, string, string) (bound, error)
	execute(context.Context, bound) (postgres.Result, error)
	observe(context.Context, string, string, string) (postgres.Result, error)
}
type nativeGateway struct{ h *core.Engine }

func (g nativeGateway) bind(c context.Context, p string, i []byte, t, k string) (bound, error) {
	r, e := g.h.Bind(c, p, i, t, k)
	if e != nil {
		return bound{}, e
	}
	return bound{r, r.PlanDigest(), r.Fingerprint()}, nil
}
func (g nativeGateway) execute(c context.Context, b bound) (postgres.Result, error) {
	return g.h.Execute(c, b.native)
}
func (g nativeGateway) observe(c context.Context, t, k, f string) (postgres.Result, error) {
	return g.h.Observe(c, t, k, f)
}

type principal struct {
	hash    [32]byte
	tenant  string
	plans   map[string]bool
	observe bool
}
type Stats struct {
	Requests, Rejected, Busy, WriteFailures uint64
	Saturated                               bool
}
type Handler struct {
	g          gateway
	principals []principal
	sem        chan struct{}
	loopback   bool
	mu         sync.Mutex
	stats      Stats
}

var digest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
var token = regexp.MustCompile(`^[A-Za-z0-9_-]{32,128}$`)

func New(h *core.Engine, o Options) (*Handler, error) {
	if h == nil {
		return nil, core.ErrInvalid
	}
	return newHandler(nativeGateway{h}, o)
}
func newHandler(g gateway, o Options) (*Handler, error) {
	if g == nil || o.MaxConcurrent < 1 || o.MaxConcurrent > 128 || len(o.Credentials) < 1 || len(o.Credentials) > 64 {
		return nil, core.ErrInvalid
	}
	h := &Handler{g: g, sem: make(chan struct{}, o.MaxConcurrent), loopback: o.AllowInsecureLoopback}
	seen := map[[32]byte]bool{}
	for _, c := range o.Credentials {
		if !token.MatchString(c.Token) || len(c.Plans) > 16 || len(c.Plans) == 0 && !c.AllowReconcile {
			return nil, core.ErrInvalid
		}
		if _, e := expr.Scalar(expr.ID, c.Tenant); e != nil {
			return nil, core.ErrInvalid
		}
		sum := sha256.Sum256([]byte(c.Token))
		if seen[sum] {
			return nil, core.ErrInvalid
		}
		seen[sum] = true
		p := principal{sum, c.Tenant, map[string]bool{}, c.AllowReconcile}
		for _, d := range c.Plans {
			if !digest.MatchString(d) {
				return nil, core.ErrInvalid
			}
			p.plans[d] = true
		}
		h.principals = append(h.principals, p)
	}
	return h, nil
}
func (h *Handler) inc(f func(*Stats) *uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := f(&h.stats)
	if *p == ^uint64(0) {
		h.stats.Saturated = true
	} else {
		*p++
	}
}
func (h *Handler) Stats() Stats { h.mu.Lock(); defer h.mu.Unlock(); return h.stats }
func (h *Handler) write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	if e := json.NewEncoder(w).Encode(v); e != nil {
		h.inc(func(s *Stats) *uint64 { return &s.WriteFailures })
	}
}
func (h *Handler) reject(w http.ResponseWriter, status int) {
	h.inc(func(s *Stats) *uint64 { return &s.Rejected })
	h.write(w, status, map[string]string{"error": "request_rejected"})
}
func (h *Handler) authenticate(r *http.Request) (*principal, bool) {
	if r.TLS == nil {
		ip, _, e := net.SplitHostPort(r.RemoteAddr)
		if !h.loopback || e != nil || !net.ParseIP(ip).IsLoopback() {
			return nil, false
		}
	}
	values := r.Header.Values("Authorization")
	if len(values) != 1 || !strings.HasPrefix(values[0], "Bearer ") {
		return nil, false
	}
	v := strings.TrimPrefix(values[0], "Bearer ")
	if !token.MatchString(v) {
		return nil, false
	}
	sum := sha256.Sum256([]byte(v))
	found := -1
	for i, p := range h.principals {
		if subtle.ConstantTimeCompare(sum[:], p.hash[:]) == 1 {
			found = i
		}
	}
	if found < 0 {
		return nil, false
	}
	return &h.principals[found], true
}

type bindingBody struct {
	Version string            `json:"api_version"`
	Plan    string            `json:"plan_digest"`
	Key     string            `json:"request_key"`
	Inputs  map[string]string `json:"inputs"`
}
type executeBody struct {
	Version     string            `json:"api_version"`
	Plan        string            `json:"plan_digest"`
	Fingerprint string            `json:"fingerprint"`
	Key         string            `json:"request_key"`
	Inputs      map[string]string `json:"inputs"`
}
type observeBody struct {
	Version     string `json:"api_version"`
	Key         string `json:"request_key"`
	Fingerprint string `json:"fingerprint"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.inc(func(s *Stats) *uint64 { return &s.Requests })
	p, ok := h.authenticate(r)
	if !ok {
		h.reject(w, 401)
		return
	}
	if r.Method != "POST" || r.URL.RawQuery != "" {
		h.reject(w, 405)
		return
	}
	select {
	case h.sem <- struct{}{}:
		defer func() { <-h.sem }()
	default:
		h.inc(func(s *Stats) *uint64 { return &s.Busy })
		h.reject(w, 429)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	defer r.Body.Close()
	cts := r.Header.Values("Content-Type")
	if len(cts) != 1 || !strings.EqualFold(strings.TrimSpace(strings.Split(cts[0], ";")[0]), "application/json") {
		h.reject(w, 415)
		return
	}
	body, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 256*1024))
	if e != nil {
		h.reject(w, 413)
		return
	}
	if r.URL.Path == "/experimental/v1/actions/reconcile" {
		var b observeBody
		if wirejson.Decode(body, &b) != nil || b.Version != APIVersion || !digest.MatchString(b.Fingerprint) || !validKey(b.Key) || !p.observe {
			h.reject(w, 400)
			return
		}
		result, e := h.g.observe(ctx, p.tenant, b.Key, b.Fingerprint)
		if e != nil {
			h.reject(w, 503)
			return
		}
		h.write(w, 200, map[string]any{"api_version": APIVersion, "request_key": b.Key, "result": result})
		return
	}
	var version, plan, key, fp string
	var inputs map[string]string
	switch r.URL.Path {
	case "/experimental/v1/actions/bind":
		var b bindingBody
		if wirejson.Decode(body, &b) != nil {
			h.reject(w, 400)
			return
		}
		version, plan, key, inputs = b.Version, b.Plan, b.Key, b.Inputs
	case "/experimental/v1/actions/execute":
		var b executeBody
		if wirejson.Decode(body, &b) != nil || !digest.MatchString(b.Fingerprint) {
			h.reject(w, 400)
			return
		}
		version, plan, key, inputs, fp = b.Version, b.Plan, b.Key, b.Inputs, b.Fingerprint
	default:
		h.reject(w, 404)
		return
	}
	if version != APIVersion || !digest.MatchString(plan) || !validKey(key) || inputs == nil || len(inputs) > 64 || !p.plans[plan] {
		h.reject(w, 400)
		return
	}
	for k, v := range inputs {
		if !parameter.MatchString(k) || len(v) > 4096 {
			h.reject(w, 400)
			return
		}
	}
	raw, _ := json.Marshal(inputs)
	b, e := h.g.bind(ctx, plan, raw, p.tenant, key)
	if e != nil {
		h.reject(w, 400)
		return
	}
	if fp == "" {
		h.write(w, 200, map[string]string{"api_version": APIVersion, "request_key": key, "plan_digest": b.plan, "fingerprint": b.fp})
		return
	}
	if b.plan != plan || b.fp != fp {
		h.reject(w, 409)
		return
	}
	result, e := h.g.execute(ctx, b)
	if e != nil {
		status := 503
		if errors.Is(e, context.Canceled) {
			status = 408
		}
		h.reject(w, status)
		return
	}
	h.write(w, 200, map[string]any{"api_version": APIVersion, "request_key": key, "result": result})
}

var keyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
var parameter = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

func validKey(s string) bool { return keyPattern.MatchString(s) }
func Server(h *Handler) *http.Server {
	return &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 35 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 * 1024}
}
