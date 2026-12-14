package core

import (
	a "actionguard.dev/actionguard/adaptive"
	"actionguard.dev/actionguard/postgres"
	"context"
	"testing"
	"time"
)

func TestConfigAndClosedValues(t *testing.T) {
	c := Config{DSN: "x", Schema: "ag_test", Admission: postgres.AdmissionV2, Policy: Adaptive, Initial: a.Indexed, Workers: 4, Capacity: 32, Retry: postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}}
	if Validate(c) != nil {
		t.Fatal("valid candidate")
	}
	for _, bad := range []Policy{"legacy", "unknown"} {
		c.Policy = bad
		if Validate(c) == nil {
			t.Fatal("silent fallback")
		}
	}
	if _, e := (&Engine{}).Observe(context.Background(), "t", "k", "fp"); e != ErrInvalid {
		t.Fatal(e)
	}
	if _, e := (&Engine{}).Execute(context.Background(), &Request{}); e != ErrInvalid {
		t.Fatal(e)
	}
}
func TestMetricsSaturationIsExplicit(t *testing.T) {
	h := &Engine{}
	h.metrics[2] = ^uint64(0)
	h.recordStatus(postgres.Rejected)
	if !h.MetricsSaturated() || h.Metrics()[2] != ^uint64(0) {
		t.Fatal("silent telemetry wrap")
	}
	v := h.Metrics()
	v[2] = 0
	if h.Metrics()[2] == 0 {
		t.Fatal("metric alias")
	}
}

func TestScheduledPolicyUsesUncertaintyController(t *testing.T) {
	for _, ad := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, policy := range []Policy{Pairwise, Indexed, Adaptive} {
			c := Config{DSN: "x", Schema: "ag_x", Admission: ad, Policy: policy, Workers: 4, Capacity: 32, Retry: postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}}
			if policy == Adaptive {
				c.Initial = a.Indexed
			}
			cfg, e := schedulingConfig(c)
			if e != nil {
				t.Fatal(e)
			}
			mode, p := a.Fixed, a.Policy(policy)
			if policy == Adaptive {
				mode, p = a.Adaptive, c.Initial
			}
			if cfg.Mode != mode || cfg.Policy != p || cfg.Admission != ad || cfg.Locking != postgres.PrelockV1Locking || cfg.Retry != c.Retry || cfg.Workers != 4 || cfg.BatchSize != 8 || cfg.MaxOutstanding != 32 {
				t.Fatal("incorrect policy/lifecycle composition", cfg)
			}
		}
	}
	if _, ok := (&Engine{}).SchedulingSnapshot(); ok {
		t.Fatal("invented direct controller")
	}
}
