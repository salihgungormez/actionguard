//go:build postgres

package postgres

import (
	"testing"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/validation/oracle"
)

// Deliberately broken SQL is confined to temporary unmanaged control tables.
// Never remove a production constraint or add an unsafe executor option.
func TestPhase2CNegativeControls(t *testing.T) {
	for _, mode := range []string{"counter_bounds", "interval_exclusion", "catalog_fence", "partial_commit", "ambiguous_retry", "resource_identity"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t, "16")
			namespace := "nc_" + h.def.Definition().ID
			if _, e := h.owner.pool.ExecContext(h.ctx, "CREATE SCHEMA "+quote(namespace)); e != nil {
				t.Fatal(e)
			}
			t.Cleanup(func() {
				_, e := h.owner.pool.Exec("DROP SCHEMA " + quote(namespace) + " CASCADE")
				if e != nil {
					t.Error(e)
				}
			})
			tab := qualified(namespace, "broken")
			if _, e := h.owner.pool.ExecContext(h.ctx, "CREATE TABLE "+tab+"(value bigint NOT NULL)"); e != nil {
				t.Fatal(e)
			}
			if _, e := h.owner.pool.ExecContext(h.ctx, "INSERT INTO "+tab+" VALUES(8)"); e != nil {
				t.Fatal(e)
			}
			key := oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{"a"}}
			initial := oracle.State{Bounds: map[string]int64{"credits": 16}, Counters: map[string]int64{key.String(): 8}, Reservations: []oracle.Range{}}
			final := oracle.State{Bounds: initial.Bounds, Counters: map[string]int64{key.String(): 8}, Reservations: []oracle.Range{}}
			action := oracle.Action{ID: "one_intention", Ops: []oracle.Op{{Kind: "add_counter", Key: key, Delta: -1}}}
			history := []oracle.Record{{CallID: "one_call", Action: action, Invocation: 1, Completion: 2, Status: "committed", Receipt: "committed"}}
			var check oracle.Check
			expected := "AtomicEffects"
			switch mode {
			case "counter_bounds":
				_, e := h.owner.pool.ExecContext(h.ctx, "UPDATE "+tab+" SET value=17")
				if e != nil {
					t.Fatal(e)
				}
				expected = "CounterBounds"
			case "interval_exclusion", "resource_identity":
				ranges := qualified(namespace, "ranges")
				suffix := ""
				if mode == "resource_identity" {
					var ns string
					if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='btree_gist'").Scan(&ns); e != nil {
						t.Fatal(e)
					}
					if !catalog.Identifier(ns) {
						t.Fatal("invalid extension namespace")
					}
					suffix = ",EXCLUDE USING gist(generation " + quote(ns) + ".gist_text_ops WITH =,during pg_catalog.range_ops WITH &&)"
				}
				// The identity mutant includes a generation in its exclusion domain.
				q := "CREATE TABLE " + ranges + "(id text,generation text,during tstzrange" + suffix + ")"
				if _, e := h.owner.pool.ExecContext(h.ctx, q); e != nil {
					t.Fatal(e)
				}
				if _, e := h.owner.pool.ExecContext(h.ctx, "INSERT INTO "+ranges+" VALUES('one','v1',tstzrange('2026-12-09 12:00Z','2026-12-09 14:00Z','[)')),('two','v2',tstzrange('2026-12-09 13:00Z','2026-12-09 15:00Z','[)'))"); e != nil {
					t.Fatal(e)
				}
				rows, e := h.owner.pool.QueryContext(h.ctx, "SELECT id,(extract(epoch from lower(during))*1000000)::bigint,(extract(epoch from upper(during))*1000000)::bigint FROM "+ranges)
				if e != nil {
					t.Fatal(e)
				}
				for rows.Next() {
					var id string
					var a, b int64
					if e = rows.Scan(&id, &a, &b); e != nil {
						t.Fatal(e)
					}
					final.Reservations = append(final.Reservations, oracle.Range{Key: oracle.Key{Resource: "calendar", Tenant: "tenant", Parts: []string{"artist"}}, ID: id, Start: a, End: b})
				}
				e = rows.Err()
				_ = rows.Close()
				if e != nil {
					t.Fatal(e)
				}
				expected = "NoOverlap"
			case "catalog_fence":
				var old int64
				if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT epoch FROM "+qualified(h.owner.schema, "head")).Scan(&old); e != nil {
					t.Fatal(e)
				}
				next := h.def.Definition()
				next.Version = "2"
				descriptor, e := catalog.New(next)
				if e != nil {
					t.Fatal(e)
				}
				if e = h.owner.ChangeCatalog(h.ctx, old, descriptor); e != nil {
					t.Fatal(e)
				}
				// Intentionally execute a control write after a cached epoch check without
				// holding a shared fence; production execution has no such path.
				if _, e = h.owner.pool.ExecContext(h.ctx, "UPDATE "+tab+" SET value=value-1"); e != nil {
					t.Fatal(e)
				}
				var actual int64
				if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT epoch FROM "+qualified(h.owner.schema, "head")).Scan(&actual); e != nil {
					t.Fatal(e)
				}
				expected = "FreshCommits"
				check = oracle.FreshCatalog(old, actual)
			case "partial_commit":
				action.Ops = append(action.Ops, oracle.Op{Kind: "reserve_interval", Key: oracle.Key{Resource: "calendar", Tenant: "tenant", Parts: []string{"artist"}}, Start: 1, End: 2})
				history[0].Action = action
				if _, e := h.owner.pool.ExecContext(h.ctx, "UPDATE "+tab+" SET value=value-1"); e != nil {
					t.Fatal(e)
				}
			case "ambiguous_retry":
				// Two independently committed native updates for one original intention.
				for i := 0; i < 2; i++ {
					if _, e := h.owner.pool.ExecContext(h.ctx, "UPDATE "+tab+" SET value=value-1"); e != nil {
						t.Fatal(e)
					}
				}
			}
			var value int64
			if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT value FROM "+tab).Scan(&value); e != nil {
				t.Fatal(e)
			}
			final.Counters[key.String()] = value
			if mode != "catalog_fence" {
				check = oracle.Reconcile(initial, final, history)
			}
			faultEvidence(t, map[string]any{"variant": mode, "mechanism": "isolated deliberately broken native SQL", "expected_violation": expected, "observed": check, "initial": initial, "final": final})
			if check.Status != "FAIL" || check.Property != expected {
				t.Fatalf("negative control failed to detect expected %s: %+v", expected, check)
			}
		})
	}
}
