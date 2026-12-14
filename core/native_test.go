//go:build postgres

package core

import (
	a "actionguard.dev/actionguard/adaptive"
	"actionguard.dev/actionguard/catalog"
	idx "actionguard.dev/actionguard/indexed"
	"actionguard.dev/actionguard/postgres"
	pair "actionguard.dev/actionguard/scheduler"
	"actionguard.dev/experimental-core/intent"
	"actionguard.dev/experimental-core/internal/testdb"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func nativeConfig(f *testdb.Fixture, admission postgres.AdmissionProtocol, policy Policy, s *intent.Store) Config {
	c := Config{DSN: f.DSN, Schema: f.Schema, Admission: admission, Policy: policy, Workers: 4, Capacity: 32, Retry: postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}, Store: s}
	if policy == Adaptive {
		c.Initial = a.Indexed
	}
	return c
}
func closeCore(t *testing.T, h *Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	e := h.Shutdown(ctx)
	if e != nil && !errors.Is(e, a.ErrUnresolved) && !errors.Is(e, pair.ErrUnresolved) && !errors.Is(e, idx.ErrUnresolved) {
		t.Error(e)
	}
}
func TestCoreCommitUncertainty(t *testing.T) {
	for _, ad := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, policy := range []Policy{Direct, Pairwise, Indexed, Adaptive} {
			for _, delivered := range []bool{false, true} {
				label := "before_send"
				if delivered {
					label = "after_commit"
				}
				t.Run(fmt.Sprintf("%s/%s/%s", ad, policy, label), func(t *testing.T) {
					f := testdb.New(t)
					history := map[string]any{"admission": ad, "policy": policy, "delivered": delivered, "stage": "fixture"}
					t.Cleanup(func() {
						history["failed"] = t.Failed()
						ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
						defer stop()
						rows, err := f.Snapshot(ctx)
						history["rows"] = rows
						if err != nil {
							history["snapshot_error"] = err.Error()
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
					dsn, seen := commitProxy(t, f.DSN, delivered)
					c := nativeConfig(f, ad, policy, store)
					c.DSN = dsn
					h, e := Open(f.Ctx, c)
					if e != nil {
						t.Fatal(e)
					}
					defer closeCore(t, h)
					digest, e := h.Compile(f.Ctx, f.Counter)
					if e != nil {
						t.Fatal(e)
					}
					r, e := h.Bind(f.Ctx, digest, []byte(`{"account":"a","amount":"1"}`), "tenant", "uncertain")
					if e != nil {
						t.Fatal(e)
					}
					result, e := h.Execute(f.Ctx, r)
					history["stage"] = "execute_returned"
					history["outcome"] = result
					history["server_commit_seen"] = seen.Load()
					snap, scheduled := h.SchedulingSnapshot()
					history["scheduled"] = scheduled
					history["quarantine_after_return"] = snap
					if e != nil || result.Status != postgres.Unknown || result.AutomaticRetryEligible || result.AdmissionAttempts != 1 || result.BusinessAttempts != 1 || seen.Load() != delivered {
						t.Fatal("actual business COMMIT cut", result, e, seen.Load())
					}
					reader, e := Open(f.Ctx, nativeConfig(f, ad, Direct, store))
					if e != nil {
						t.Fatal(e)
					}
					defer closeCore(t, reader)
					records, cursor, e := store.Page("", 16)
					if e != nil || cursor != "" || len(records) != 1 {
						t.Fatal(records, cursor, e)
					}
					history["intentions"] = records
					observation, e := reader.Observe(f.Ctx, "tenant", "uncertain", r.Fingerprint())
					history["observation"] = observation
					if e != nil {
						history["observation_error"] = e.Error()
					}
					want := postgres.Unknown
					value := int64(5)
					if delivered {
						want = postgres.Replayed
						value = 4
					}
					if e != nil || observation.Status != want || f.Value(t, "tenant") != value {
						t.Fatal(observation, e)
					}
					before := f.Rows(t)
					history["observation"] = observation
					history["before_resume"] = before
					history["stage"] = "observed_before_resume"
					if policy != Direct {
						snapshot, ok := h.SchedulingSnapshot()
						if !ok || snapshot.Quarantined != 1 || snapshot.Outstanding != 1 || !snapshot.Closed {
							t.Fatal("scheduled uncertainty ownership lost", snapshot)
						}
						if snapshot.Policy != a.Policy(policy) && policy != Adaptive {
							t.Fatal("fixed policy switched", snapshot)
						}
						history["quarantine_after_observe"] = snapshot
					}
					if _, e = reader.Compile(f.Ctx, f.Counter); e != nil {
						t.Fatal(e)
					}
					resume, e := reader.BindIntention(f.Ctx, records[0])
					if e != nil {
						t.Fatal(e)
					}
					final, e := reader.Execute(f.Ctx, resume)
					want = postgres.Committed
					if delivered {
						want = postgres.Replayed
					}
					if e != nil || final.Status != want || f.Value(t, "tenant") != 4 {
						t.Fatal(final, e)
					}
					history["explicit_resume"] = final
					history["stage"] = "explicit_resume_completed"
					if policy != Direct {
						snapshot, _ := h.SchedulingSnapshot()
						history["quarantine_after_explicit_resume"] = snapshot
						if snapshot.Quarantined != 1 || snapshot.Outstanding != 1 || !snapshot.Closed {
							t.Fatal("separate-owner resumption cleared original quarantine", snapshot)
						}
						rejected, err := h.Execute(f.Ctx, r)
						history["original_owner_rejected"] = rejected
						if err != nil || rejected.Status != postgres.Rejected || rejected.AdmissionAttempts != 0 || rejected.BusinessAttempts != 0 || rejected.AutomaticRetryEligible {
							t.Fatal("old controller executed after quarantine", rejected, err)
						}
						shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
						defer stop()
						if err = h.Shutdown(shutdown); !errors.Is(err, a.ErrUnresolved) {
							t.Fatal("unknown shutdown lost ownership", err)
						}
					}
				})
			}
		}
	}
}
func TestCoreCatalogFencing(t *testing.T) {
	for _, ad := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		t.Run(string(ad), func(t *testing.T) {
			f := testdb.New(t)
			if e := f.Owner.SeedCounter(f.Ctx, "credits", "tenant", []string{"a"}, 5); e != nil {
				t.Fatal(e)
			}
			store, _ := intent.New(filepath.Join(t.TempDir(), "i"), 16)
			h, e := Open(f.Ctx, nativeConfig(f, ad, Direct, store))
			if e != nil {
				t.Fatal(e)
			}
			defer closeCore(t, h)
			digest, e := h.Compile(f.Ctx, f.Counter)
			if e != nil {
				t.Fatal(e)
			}
			r, e := h.Bind(f.Ctx, digest, []byte(`{"account":"a","amount":"99"}`), "tenant", "accepted")
			if e != nil {
				t.Fatal(e)
			}
			result, e := h.Execute(f.Ctx, r)
			if e != nil || result.Status != postgres.Rejected {
				t.Fatal(result, e)
			}
			d := f.Def.Definition()
			d.Version = "2"
			next, e := catalog.New(d)
			if e != nil {
				t.Fatal(e)
			}
			if e = f.Owner.ChangeCatalog(f.Ctx, 1, next); e != nil {
				t.Fatal(e)
			}
			stale, e := h.Execute(f.Ctx, r)
			if e != nil || stale.Status != postgres.Stale || f.Value(t, "tenant") != 5 {
				t.Fatal(stale, e)
			}
			fresh, e := Open(f.Ctx, nativeConfig(f, ad, Direct, store))
			if e != nil {
				t.Fatal(e)
			}
			defer closeCore(t, fresh)
			if _, e = fresh.BindIntention(f.Ctx, r.Intention()); e != ErrPlan {
				t.Fatal("stale intention silently rebound", e)
			}
			o, e := fresh.Observe(f.Ctx, "tenant", "accepted", r.Fingerprint())
			if e != nil || o.Status != postgres.Unknown {
				t.Fatal(o, e)
			}
			testdb.Evidence(t, map[string]any{"stale": stale, "observation": o, "rows": f.Rows(t)})
		})
	}
}
