//go:build postgres

package adaptive

import (
	"actionguard.dev/actionguard/postgres"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"
)

func holdPreparedGates(t *testing.T, h *pgFixture, ps []*Prepared) *sql.Tx {
	t.Helper()
	ids := map[int64]bool{}
	for _, p := range ps {
		raw, err := postgres.ExplainResourcePrelockV1(p.bound)
		if err != nil {
			t.Fatal(err)
		}
		var j struct {
			Gates []string `json:"signed_gate_ids"`
		}
		if err = json.Unmarshal(raw, &j); err != nil {
			t.Fatal(err)
		}
		for _, s := range j.Gates {
			id, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			ids[id] = true
		}
	}
	sorted := []int64{}
	for id := range ids {
		sorted = append(sorted, id)
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	tx, err := h.sql.BeginTx(h.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	for _, id := range sorted {
		if _, err = tx.ExecContext(h.ctx, "SELECT pg_advisory_xact_lock($1::bigint)", id); err != nil {
			t.Fatal(err)
		}
	}
	return tx
}
func blockedNativeCount(t *testing.T, h *pgFixture, atLeast int) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	var n int
	waitNative(t, ctx, func() bool {
		err := h.sql.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND wait_event_type='Lock' AND cardinality(pg_blocking_pids(pid))>0 AND query LIKE '%pg_advisory_xact_lock%'", h.role).Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		return n >= atLeast
	})
	return n
}
func TestAdaptiveClosureMultiworker(t *testing.T) {
	for _, admission := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		t.Run(string(admission), func(t *testing.T) {
			h := pgHarness(t)
			plan, p := reservationPlan(t, h)
			c := testConfig()
			c.Admission = admission
			c.Policy = Indexed
			c.Workers = 4
			ps := []*Prepared{nativePrepared(t, h, plan, p, "warm", "mw_0", "tenant", 0, 1)}
			for phase := 1; phase <= 2; phase++ {
				for i := 0; i < 8; i++ {
					key := fmt.Sprintf("phase%d_independent_%d", phase, i)
					if i < 3 {
						key = fmt.Sprint("phase", phase, "_hot")
					}
					ps = append(ps, nativePrepared(t, h, plan, p, key, fmt.Sprint("mw_", len(ps)), "tenant", 0, 1))
				}
			}
			guards := []*sql.Tx{holdPreparedGates(t, h, ps[1:9]), holdPreparedGates(t, h, ps[9:17])}
			release := []chan struct{}{make(chan struct{}), make(chan struct{}), make(chan struct{})}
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
				if i >= 3 {
					b.close()
					return nil, ErrInvalid
				}
				return &nativeEpochBarrier{b, h.ctx, release[i], returned}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				for _, g := range guards {
					_ = g.Rollback()
				}
				for _, ch := range release {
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
			handles := []*Handle{nativeSubmit(t, h.ctx, e, ps[0])}
			select {
			case o := <-returned:
				if o.Result == nil || o.Result.Status != postgres.Committed {
					t.Fatal(o)
				}
			case <-h.ctx.Done():
				t.Fatal(h.ctx.Err())
			}
			for i := 1; i < 17; i++ {
				handles = append(handles, nativeSubmit(t, h.ctx, e, ps[i]))
			}
			close(release[0])
			parallel := []int{}
			for phase := 0; phase < 2; phase++ {
				parallel = append(parallel, blockedNativeCount(t, h, 2))
				s := e.Snapshot()
				if s.Epoch != uint64(phase+2) || s.EpochRemaining != 8 {
					t.Fatal("overlapping epochs or wrong cohort", s)
				}
				var rows int
				if err := h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("requests")+" WHERE request_key LIKE 'mw_%'").Scan(&rows); err != nil {
					t.Fatal(err)
				}
				if rows > 1+8*(phase+1) {
					t.Fatal("later epoch admitted before prior drain", rows)
				}
				if err := guards[phase].Rollback(); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 8; i++ {
					select {
					case <-returned:
					case <-h.ctx.Done():
						t.Fatal(h.ctx.Err())
					}
				}
				close(release[phase+1])
			}
			os := []Outcome{}
			commits, rejected := 0, 0
			for i, x := range handles {
				o := nativeOutcome(t, h.ctx, x)
				os = append(os, o)
				expectedEpoch, expectedPolicy := uint64(1), Indexed
				if i > 0 {
					expectedEpoch = 2
				}
				if i > 8 {
					expectedEpoch = 3
					expectedPolicy = Pairwise
				}
				if o.Sequence != uint64(i+1) || o.Result == nil || o.Epoch != expectedEpoch || o.Policy != expectedPolicy {
					t.Fatal(o)
				}
				switch o.Result.Status {
				case postgres.Committed:
					commits++
					assertReceipt(t, h, ps[i], "tenant", fmt.Sprint("mw_", i), "committed")
				case postgres.Rejected:
					if o.Result.SQLState != "23P01" {
						t.Fatal(o)
					}
					rejected++
					assertReceipt(t, h, ps[i], "tenant", fmt.Sprint("mw_", i), "accepted")
				default:
					t.Fatal(o)
				}
			}
			waitNative(t, h.ctx, func() bool { return e.Snapshot().CompletedEpochs == 3 })
			s := e.Snapshot()
			if commits != 13 || rejected != 4 || s.Outstanding != 0 || s.Quarantined != 0 || len(s.Decisions) != 3 || s.Decisions[2].Selected != Pairwise || s.Decisions[2].Reason != "two_cohort_hysteresis" {
				t.Fatal("multiworker transition", s, commits, rejected)
			}
			assertRows(t, h, 13, 13, 4)
			evidence(t, map[string]any{"config": c, "native_blocked_worker_counts": parallel, "outcomes": os, "snapshot": s, "rows": captureRows(t, h), "synchronization": "actual PostgreSQL gate waits plus completion-notification barriers"})
		})
	}
}
