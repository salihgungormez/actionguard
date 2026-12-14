// Package adaptive implements an experimental finite-cohort scheduling policy.
// PostgreSQL and the selected native executor remain the correctness authority.
package adaptive

import (
	"actionguard.dev/actionguard/conflict"
	"errors"
)

type Policy string

const (
	SerialDirect Policy = "serial_direct"
	Pairwise     Policy = "pairwise"
	Indexed      Policy = "indexed"
)

type Mode string

const (
	Fixed    Mode = "fixed"
	Adaptive Mode = "adaptive"
)

var (
	ErrInvalid      = errors.New("invalid adaptive configuration or prepared request")
	ErrBackpressure = errors.New("adaptive ingress capacity exhausted")
	ErrClosed       = errors.New("adaptive admission closed")
	ErrUnresolved   = errors.New("adaptive epoch outcome unresolved; ownership retained")
)

func validPolicy(p Policy) bool { return p == SerialDirect || p == Pairwise || p == Indexed }

type Metrics struct {
	Queued, Footprints, SamplePairs, SampleConflicts, PriorCalls, PriorExtraAttempts int
	UnsupportedIndex                                                                 bool
}
type Decision struct {
	Epoch                           uint64
	Previous, Recommended, Selected Policy
	Reason                          string
	Metrics                         Metrics
}
type controller struct {
	current, candidate    Policy
	streak                int
	completed, lastSwitch uint64
}

func recommend(m Metrics) Policy {
	if m.Queued <= 2 && m.PriorExtraAttempts == 0 {
		return SerialDirect
	}
	if m.UnsupportedIndex || (m.SamplePairs > 0 && m.SampleConflicts*4 >= m.SamplePairs) || (m.PriorCalls > 0 && m.PriorExtraAttempts >= m.PriorCalls) {
		return Pairwise
	}
	if m.Queued >= 8 {
		return Indexed
	}
	return Pairwise
}
func (c *controller) choose(mode Mode, fixed Policy, m Metrics, epoch uint64) Decision {
	rec := fixed
	if mode == Adaptive {
		rec = recommend(m)
	}
	d := Decision{Epoch: epoch, Previous: c.current, Recommended: rec, Selected: c.current, Metrics: m, Reason: "hold"}
	if mode == Fixed {
		c.current = fixed
		d.Selected = fixed
		d.Reason = "manual_fixed"
		return d
	}
	if rec == c.candidate {
		if c.streak < 2 {
			c.streak++
		}
	} else {
		c.candidate = rec
		c.streak = 1
	}
	if rec != c.current && c.streak >= 2 && c.completed-c.lastSwitch >= 2 {
		c.current = rec
		c.lastSwitch = c.completed
		c.streak = 0
		d.Reason = "two_cohort_hysteresis"
	}
	d.Selected = c.current
	return d
}
func metrics(batch []*request, lastCalls, lastExtra int) Metrics {
	m := Metrics{Queued: len(batch), PriorCalls: lastCalls, PriorExtraAttempts: lastExtra}
	for _, r := range batch {
		m.Footprints += r.p.footprints
		for _, f := range r.p.action.Footprints() {
			if f.Kind != "add_counter" && f.Kind != "reserve_interval" {
				m.UnsupportedIndex = true
			}
		}
	}
	for i := 1; i < len(batch) && i <= 8; i++ {
		m.SamplePairs++
		if !conflict.Classify(batch[i-1].p.action, batch[i].p.action).CanOmitEdge() {
			m.SampleConflicts++
		}
	}
	return m
}
