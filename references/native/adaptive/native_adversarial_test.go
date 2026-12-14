//go:build postgres

package adaptive

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
)

// Reservation-only contracts exercise actual index support, unlike implicit
// counter read guards, which correctly trigger pairwise fallback.
func reservationPlan(t *testing.T, h *pgFixture) (*postgres.Plan, *compiler.Program) {
	t.Helper()
	raw := reservationSource(t)
	h.source = raw
	p, err := h.owner.Register(h.ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := h.run.Compile(h.ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	return plan, p
}
func reservationInput(key string, start, end int) []byte {
	b, _ := json.Marshal(map[string]string{"key": key, "start": fmt.Sprintf("2026-12-11T10:%02d:00Z", start), "end": fmt.Sprintf("2026-12-11T10:%02d:00Z", end)})
	return b
}
func nativePrepared(t *testing.T, h *pgFixture, plan *postgres.Plan, p *compiler.Program, resource, key, tenant string, start, end int) *Prepared {
	t.Helper()
	b, err := Prepare(plan, p, reservationInput(resource, start, end), tenant, key)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func nativeEngine(t *testing.T, h *pgFixture, c Config) *Engine {
	t.Helper()
	e, err := New(h.run, c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := e.Shutdown(ctx); err != nil && err != ErrUnresolved {
			t.Error("native engine cleanup", err)
		}
	})
	return e
}
func waitNative(t *testing.T, ctx context.Context, condition func() bool) {
	t.Helper()
	timer := time.NewTicker(5 * time.Millisecond)
	defer timer.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatal("native synchronization", ctx.Err())
		case <-timer.C:
		}
	}
}
func nativeOutcome(t *testing.T, ctx context.Context, h *Handle) Outcome {
	t.Helper()
	o, err := h.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return o
}
func nativeSubmit(t *testing.T, ctx context.Context, e *Engine, p *Prepared) *Handle {
	t.Helper()
	h, err := e.Submit(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	return h
}
func assertRows(t *testing.T, h *pgFixture, reservations, committed, accepted int) {
	t.Helper()
	var n, c, a int
	if err := h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("r_calendar")).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if err := h.sql.QueryRowContext(h.ctx, "SELECT count(*) FILTER(WHERE status='committed'),count(*) FILTER(WHERE status='accepted') FROM "+h.tab("requests")).Scan(&c, &a); err != nil {
		t.Fatal(err)
	}
	if n != reservations || c != committed || a != accepted {
		t.Fatalf("independent row counts ranges=%d committed=%d accepted=%d; want %d/%d/%d", n, c, a, reservations, committed, accepted)
	}
	var overlaps int
	if err := h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("r_calendar")+" a JOIN "+h.tab("r_calendar")+" b ON a.tenant_id=b.tenant_id AND a.key_tuple=b.key_tuple AND (a.request_key,a.operation_index)<(b.request_key,b.operation_index) AND a.during && b.during").Scan(&overlaps); err != nil || overlaps != 0 {
		t.Fatal("independent interval invariant", overlaps, err)
	}
}
func assertReceipt(t *testing.T, h *pgFixture, p *Prepared, tenant, key, status string) {
	t.Helper()
	var fp, st string
	if err := h.sql.QueryRowContext(h.ctx, "SELECT fingerprint,status FROM "+h.tab("requests")+" WHERE tenant_id=$1 AND request_key=$2", tenant, key).Scan(&fp, &st); err != nil {
		t.Fatal(err)
	}
	if st != status || fp != p.bound.Fingerprint() {
		t.Fatal("independent receipt identity mismatch", st, fp)
	}
}

// This is a test-only completion barrier. Native transactions really execute;
// only notification to the controller is held. It is not network fault injection.
type nativeEpochBarrier struct {
	backend
	ctx      context.Context
	release  <-chan struct{}
	returned chan<- Outcome
}

func (b *nativeEpochBarrier) submit(r *request) (<-chan Outcome, error) {
	in, err := b.backend.submit(r)
	if err != nil {
		return nil, err
	}
	out := make(chan Outcome, 1)
	go func() {
		defer close(out)
		o, ok := <-in
		if !ok {
			o = Outcome{Local: "execution_outcome_unavailable"}
		}
		b.returned <- o
		select {
		case <-b.release:
		case <-b.ctx.Done():
		}
		out <- o
	}()
	return out, nil
}
func TestAdaptiveNativeEpochSwitch(t *testing.T) {
	for _, admission := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		t.Run(string(admission), func(t *testing.T) {
			h := pgHarness(t)
			plan, p := reservationPlan(t, h)
			c := testConfig()
			c.Admission = admission
			c.Workers = 1
			releases := []chan struct{}{make(chan struct{}), make(chan struct{}), make(chan struct{})}
			returned := make(chan Outcome, 32)
			var mu sync.Mutex
			created := 0
			factory := nativeFactory(h.run, c)
			e, err := newEngine(c, func(policy Policy) (backend, error) {
				b, err := factory(policy)
				if err != nil {
					return nil, err
				}
				mu.Lock()
				i := created
				created++
				mu.Unlock()
				if i >= len(releases) {
					b.close()
					return nil, ErrInvalid
				}
				return &nativeEpochBarrier{b, h.ctx, releases[i], returned}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			// Always release barriers before shutdown, including on a failed assertion.
			t.Cleanup(func() {
				for _, ch := range releases {
					select {
					case <-ch:
					default:
						close(ch)
					}
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := e.Shutdown(ctx); err != nil {
					t.Error(err)
				}
			})
			handles := []*Handle{}
			prepared := []*Prepared{}
			for i := 0; i < 17; i++ {
				prepared = append(prepared, nativePrepared(t, h, plan, p, fmt.Sprint("resource_", i), fmt.Sprint("switch_", i), "tenant", 0, 1))
			}
			handles = append(handles, nativeSubmit(t, h.ctx, e, prepared[0]))
			select {
			case o := <-returned:
				if o.Result == nil || o.Result.Status != postgres.Committed {
					t.Fatal(o)
				}
			case <-h.ctx.Done():
				t.Fatal(h.ctx.Err())
			}
			for i := 1; i < 17; i++ {
				handles = append(handles, nativeSubmit(t, h.ctx, e, prepared[i]))
			}
			for epoch, n := range []int{1, 8, 8} {
				if epoch > 0 {
					for j := 0; j < n; j++ {
						select {
						case o := <-returned:
							if o.Result == nil || o.Result.Status != postgres.Committed {
								t.Fatal(o)
							}
						case <-h.ctx.Done():
							t.Fatal(h.ctx.Err())
						}
					}
				}
				s := e.Snapshot()
				if s.Epoch != uint64(epoch+1) || s.EpochRemaining != n {
					t.Fatal("cohort notification barrier", s)
				}
				if epoch < 2 && s.Policy != Pairwise {
					t.Fatal("premature strategy transition", s)
				}
				if epoch == 2 && s.Policy != Indexed {
					t.Fatal("expected actual indexed third epoch", s)
				}
				close(releases[epoch])
			}
			outcomes := []Outcome{}
			for i, x := range handles {
				o := nativeOutcome(t, h.ctx, x)
				outcomes = append(outcomes, o)
				if o.Result == nil || o.Result.Status != postgres.Committed {
					t.Fatal(o)
				}
				assertReceipt(t, h, prepared[i], "tenant", fmt.Sprint("switch_", i), "committed")
			}
			waitNative(t, h.ctx, func() bool { return e.Snapshot().CompletedEpochs == 3 })
			s := e.Snapshot()
			if s.Outstanding != 0 || s.Quarantined != 0 || len(s.Decisions) != 3 || s.Decisions[2].Reason != "two_cohort_hysteresis" || s.Decisions[2].Metrics.UnsupportedIndex {
				t.Fatal(s)
			}
			assertRows(t, h, 17, 17, 0)
			evidence(t, map[string]any{"kind": "actual_native_epochs_test_notification_barrier", "config": c, "outcomes": outcomes, "snapshot": s, "rows": captureRows(t, h)})
		})
	}
}
func holdReservationGate(t *testing.T, h *pgFixture, p *Prepared) (*sql.Tx, int) {
	t.Helper()
	raw, err := postgres.ExplainResourcePrelockV1(p.bound)
	if err != nil {
		t.Fatal(err)
	}
	var explanation struct {
		Gates []string `json:"signed_gate_ids"`
	}
	if err = json.Unmarshal(raw, &explanation); err != nil || len(explanation.Gates) != 1 {
		t.Fatal(string(raw), err)
	}
	gate, err := strconv.ParseInt(explanation.Gates[0], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := h.sql.BeginTx(h.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	var pid int
	if err = tx.QueryRowContext(h.ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(h.ctx, "SELECT pg_advisory_xact_lock($1::bigint)", gate); err != nil {
		t.Fatal(err)
	}
	return tx, pid
}
func blockedRuntime(t *testing.T, h *pgFixture, locker int) int {
	t.Helper()
	var worker int
	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	waitNative(t, ctx, func() bool {
		err := h.sql.QueryRowContext(ctx, "SELECT pid FROM pg_stat_activity WHERE usename=$1 AND $2=ANY(pg_blocking_pids(pid)) AND wait_event_type='Lock' AND query LIKE '%pg_advisory_xact_lock%'", h.role, locker).Scan(&worker)
		if err == sql.ErrNoRows {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		return true
	})
	return worker
}
func TestAdaptiveNativeInterruptedGate(t *testing.T) {
	for _, policy := range []Policy{SerialDirect, Pairwise, Indexed} {
		for _, terminate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/terminate_%t", policy, terminate), func(t *testing.T) {
				h := pgHarness(t)
				plan, p := reservationPlan(t, h)
				c := testConfig()
				c.Mode = Fixed
				c.Policy = policy
				e := nativeEngine(t, h, c)
				prep := nativePrepared(t, h, plan, p, "artist", "blocked", "tenant", 0, 1)
				tx, pid := holdReservationGate(t, h, prep)
				ctx, cancel := context.WithCancel(h.ctx)
				defer cancel()
				active := nativeSubmit(t, ctx, e, prep)
				worker := blockedRuntime(t, h, pid)
				queued := nativePrepared(t, h, plan, p, "artist", "queued_cancel", "tenant", 0, 1)
				qh := nativeSubmit(t, h.ctx, e, queued)
				qh.Cancel()
				qo := nativeOutcome(t, h.ctx, qh)
				if qo.Local != "canceled_before_start" || qo.Result != nil {
					t.Fatal("ingress cancellation was dispatched", qo)
				}
				if terminate {
					var stopped bool
					if err := h.sql.QueryRowContext(h.ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid=$1 AND usename=$2", worker, h.role).Scan(&stopped); err != nil || !stopped {
						t.Fatal("terminate ONLY owned runtime backend", stopped, err)
					}
				} else {
					cancel()
				}
				o := nativeOutcome(t, h.ctx, active)
				want := postgres.Canceled
				if terminate {
					want = postgres.Infrastructure
				}
				if o.Result == nil || o.Result.Status != want {
					t.Fatal("known precommit interruption", o)
				}
				assertRows(t, h, 0, 0, 1)
				assertReceipt(t, h, prep, "tenant", "blocked", "accepted")
				r := h.run.Reconcile(h.ctx, "tenant", "blocked", prep.bound.Fingerprint())
				if r.Status != postgres.Unknown {
					t.Fatal("accepted receipt proves neither abort nor commit", r)
				}
				if err := tx.Rollback(); err != nil {
					t.Fatal(err)
				}
				next := nativePrepared(t, h, plan, p, "artist", "after_interruption", "tenant", 0, 1)
				out := nativeOutcome(t, h.ctx, nativeSubmit(t, h.ctx, e, next))
				if out.Result == nil || out.Result.Status != postgres.Committed {
					t.Fatal("existing engine/pool did not recover", out)
				}
				assertRows(t, h, 1, 1, 1)
				assertReceipt(t, h, next, "tenant", "after_interruption", "committed")
				waitNative(t, h.ctx, func() bool {
					var n int
					if err := h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND (state='idle in transaction' OR wait_event_type='Lock')", h.role).Scan(&n); err != nil {
						t.Fatal(err)
					}
					return n == 0
				})
				evidence(t, map[string]any{"kind": "real_native_gate_interruption", "terminate": terminate, "owned_worker_pid": worker, "outcomes": []Outcome{qo, o, out}, "reconcile": r, "rows": captureRows(t, h), "snapshot": e.Snapshot()})
			})
		}
	}
}
func TestAdaptiveNativeDuplicateDomains(t *testing.T) {
	for _, admission := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		t.Run(string(admission), func(t *testing.T) {
			h := pgHarness(t)
			plan, p := reservationPlan(t, h)
			c := testConfig()
			c.Mode = Fixed
			c.Policy = Indexed
			c.Admission = admission
			a, b := nativeEngine(t, h, c), nativeEngine(t, h, c) // independent process-local admission domains sharing native authority
			prep := nativePrepared(t, h, plan, p, "artist", "duplicate", "tenant", 0, 1)
			handles := make([]*Handle, 16)
			for i := range handles {
				e := a
				if i%2 == 1 {
					e = b
				}
				handles[i] = nativeSubmit(t, h.ctx, e, prep)
			}
			commits, replays := 0, 0
			outcomes := []Outcome{}
			for _, x := range handles {
				o := nativeOutcome(t, h.ctx, x)
				outcomes = append(outcomes, o)
				if o.Result == nil {
					t.Fatal(o)
				}
				switch o.Result.Status {
				case postgres.Committed:
					commits++
				case postgres.Replayed:
					replays++
				default:
					t.Fatal(o)
				}
			}
			if commits != 1 || replays != 15 {
				t.Fatal(commits, replays)
			}
			assertReceipt(t, h, prep, "tenant", "duplicate", "committed")
			// Same identity with a different interval must never replay the winner.
			other := nativePrepared(t, h, plan, p, "artist", "duplicate", "tenant", 1, 2)
			mismatch := nativeOutcome(t, h.ctx, nativeSubmit(t, h.ctx, b, other))
			if mismatch.Result == nil || mismatch.Result.Status != postgres.Rejected || mismatch.Result.Code != "request_identity_mismatch" {
				t.Fatal(mismatch)
			}
			cross := nativePrepared(t, h, plan, p, "artist", "duplicate", "other_tenant", 0, 1)
			co := nativeOutcome(t, h.ctx, nativeSubmit(t, h.ctx, b, cross))
			if co.Result == nil || co.Result.Status != postgres.Committed {
				t.Fatal("tenant domains aliased", co)
			}
			assertReceipt(t, h, cross, "other_tenant", "duplicate", "committed")
			assertRows(t, h, 2, 2, 0)
			evidence(t, map[string]any{"kind": "two_engines_same_process_not_separate_OS_processes", "admission": admission, "duplicates": outcomes, "mismatch": mismatch, "cross_tenant": co, "rows": captureRows(t, h)})
		})
	}
}
func TestAdaptiveNativeCatalogFence(t *testing.T) {
	for _, admission := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		t.Run(string(admission), func(t *testing.T) {
			h := pgHarness(t)
			plan, p := reservationPlan(t, h)
			c := testConfig()
			c.Admission = admission
			c.Mode = Fixed
			c.Policy = Indexed
			e := nativeEngine(t, h, c)
			prep := nativePrepared(t, h, plan, p, "artist", "before_migration", "tenant", 0, 1)
			tx, locker := holdReservationGate(t, h, prep)
			handle := nativeSubmit(t, h.ctx, e, prep)
			worker := blockedRuntime(t, h, locker)
			next := h.def.Definition()
			next.Version = "2"
			def, err := catalog.New(next)
			if err != nil {
				t.Fatal(err)
			}
			migration := make(chan error, 1)
			go func() { migration <- h.owner.ChangeCatalog(h.ctx, 1, def) }()
			ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
			defer cancel()
			var migrationPID int
			waitNative(t, ctx, func() bool {
				err := h.sql.QueryRowContext(ctx, "SELECT pid FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND $1=ANY(pg_blocking_pids(pid)) AND query LIKE '%FOR UPDATE%'", worker).Scan(&migrationPID)
				if err == sql.ErrNoRows {
					return false
				}
				if err != nil {
					t.Fatal(err)
				}
				return true
			})
			if err = tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			first := nativeOutcome(t, h.ctx, handle)
			if first.Result == nil || first.Result.Status != postgres.Committed {
				t.Fatal(first)
			}
			err = <-migration
			// Catalog publication is a separate owner operation; retry only explicit SSI aborts.
			for n := 0; err != nil && n < 3; n++ {
				if state, ok := err.(interface{ SQLState() string }); !ok || state.SQLState() != "40001" {
					break
				}
				err = h.owner.ChangeCatalog(h.ctx, 1, def)
			}
			if err != nil {
				t.Fatal(err)
			}
			stale := nativePrepared(t, h, plan, p, "artist", "after_migration", "tenant", 1, 2)
			o := nativeOutcome(t, h.ctx, nativeSubmit(t, h.ctx, e, stale))
			if o.Result == nil || o.Result.Status != postgres.Stale {
				t.Fatal(o)
			}
			assertRows(t, h, 1, 1, 0)
			assertReceipt(t, h, prep, "tenant", "before_migration", "committed")
			evidence(t, map[string]any{"kind": "actual_catalog_lock_graph", "migration_pid": migrationPID, "worker_pid": worker, "outcomes": []Outcome{first, o}, "rows": captureRows(t, h)})
		})
	}
}

func reservationSource(t testing.TB) []byte {
	t.Helper()
	key := expr.Source{Op: "param", Name: ptr("key")}
	start := expr.Source{Op: "param", Name: ptr("start")}
	end := expr.Source{Op: "param", Name: ptr("end")}
	s := contract.Source{Language: contract.Language, Name: "reservations", Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{{Name: "key", Type: expr.ID}, {Name: "start", Type: expr.Instant}, {Name: "end", Type: expr.Instant}}, Resources: []contract.Resource{{Name: "calendar", Kind: "reservations", KeyArity: 1}}, Invariants: []contract.Invariant{{Kind: "non_overlapping", Resource: "calendar"}}, Operations: []contract.Operation{{Kind: "reserve_interval", Resource: "calendar", Keys: []expr.Source{key}, Start: &start, End: &end}}}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// Executes without PostgreSQL. Validates the semantic assumptions used by the
// controlled native epoch test; it is not a native database acceptance test.
func TestAdaptiveNativeMetadata(t *testing.T) {
	raw := reservationSource(t)
	p, di := compiler.Compile(raw)
	if len(di) != 0 {
		t.Fatal(di)
	}
	def, err := catalog.New(catalog.Definition{Name: "inkwise", ID: "native_metadata", Version: "1", Resources: []catalog.Resource{{Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	tm, err := conflict.NewTemplate(p, def, conflict.Context{DatabaseIdentity: "db", Epoch: 1, SchemaDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
	if err != nil {
		t.Fatal(err)
	}
	batch := []*request{}
	for i := 0; i < 8; i++ {
		a, err := tm.Bind(reservationInput(fmt.Sprint("resource_", i), 0, 1), "tenant", fmt.Sprint("key_", i))
		if err != nil {
			t.Fatal(err)
		}
		batch = append(batch, &request{p: &Prepared{action: a, footprints: len(a.Footprints())}})
	}
	m := metrics(batch, 8, 0)
	if m.UnsupportedIndex || m.SampleConflicts != 0 || recommend(m) != Indexed {
		t.Fatal("native sparse workload cannot recommend indexed", m)
	}
	a, err := tm.Bind(reservationInput("same", 0, 1), "tenant", "adjacent_a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := tm.Bind(reservationInput("same", 1, 2), "tenant", "adjacent_b")
	if err != nil {
		t.Fatal(err)
	}
	if !conflict.Classify(a, b).CanOmitEdge() {
		t.Fatal("canonical half-open adjacent intervals conflicted")
	}
}
