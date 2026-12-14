// Package oracle is an independent, bounded test oracle. It imports no
// ActionGuard compiler, catalog, resource or execution packages.
package oracle

import (
	"encoding/json"
	"fmt"
	"math/big"
	"reflect"
	"sort"
)

type Key struct {
	Resource string   `json:"resource"`
	Tenant   string   `json:"tenant"`
	Parts    []string `json:"parts"`
}

func (k Key) String() string { b, _ := json.Marshal(k); return string(b) }

type Range struct {
	Key   Key    `json:"key"`
	ID    string `json:"id"`
	Start int64  `json:"start"`
	End   int64  `json:"end"`
}
type State struct {
	Bounds       map[string]int64 `json:"bounds"`
	Counters     map[string]int64 `json:"counters"`
	Reservations []Range          `json:"reservations"`
}
type Op struct {
	Kind  string `json:"kind"`
	Key   Key    `json:"key"`
	Delta int64  `json:"delta,omitempty"`
	Start int64  `json:"start,omitempty"`
	End   int64  `json:"end,omitempty"`
}
type Action struct {
	ID  string `json:"id"`
	Ops []Op   `json:"ops"`
}
type Record struct {
	Input             json.RawMessage `json:"input,omitempty"`
	SQLState          string          `json:"sqlstate,omitempty"`
	Constraint        string          `json:"constraint,omitempty"`
	CallID            string          `json:"call_id"`
	Action            Action          `json:"action"`
	Invocation        uint64          `json:"invocation"`
	Completion        uint64          `json:"completion"`
	Status            string          `json:"status"`
	Code              string          `json:"code"`
	AdmissionAttempts int             `json:"admission_attempts"`
	BusinessAttempts  int             `json:"business_attempts"`
	Receipt           string          `json:"receipt"`
	Fingerprint       string          `json:"fingerprint"`
}
type Check struct {
	Status   string   `json:"status"`
	Property string   `json:"property"`
	Detail   string   `json:"detail,omitempty"`
	Witness  []string `json:"witness,omitempty"`
	Explored int      `json:"explored,omitempty"`
}

func clone(s State) State {
	b, _ := json.Marshal(s)
	var out State
	_ = json.Unmarshal(b, &out)
	if out.Reservations == nil {
		out.Reservations = []Range{}
	}
	return out
}

const MinInstant int64 = -62135596800000000
const MaxInstant int64 = 253402300799999999

func validRange(r Range) bool { return r.Start >= MinInstant && r.End <= MaxInstant && r.Start < r.End }

func overlap(a, b Range) bool {
	return a.Key.String() == b.Key.String() && a.Start < b.End && b.Start < a.End
}
func Invariants(s State) Check {
	counterKeys := make([]string, 0, len(s.Counters))
	for k := range s.Counters {
		counterKeys = append(counterKeys, k)
	}
	sort.Strings(counterKeys)
	for _, k := range counterKeys {
		v := s.Counters[k]
		var key Key
		if json.Unmarshal([]byte(k), &key) != nil {
			return Check{"FAIL", "Identity", "invalid counter key", nil, 0}
		}
		max, ok := s.Bounds[key.Resource]
		if !ok || max < 0 || v < 0 || v > max {
			return Check{"FAIL", "CounterBounds", k, nil, 0}
		}
	}
	for i, a := range s.Reservations {
		if !validRange(a) {
			return Check{"FAIL", "FiniteNonemptyRange", a.ID, nil, 0}
		}
		for j := 0; j < i; j++ {
			b := s.Reservations[j]
			if a.ID == b.ID && a.Key.Resource == b.Key.Resource && a.Key.Tenant == b.Key.Tenant {
				return Check{"FAIL", "ReservationIdentity", a.ID, nil, 0}
			}
			if overlap(a, b) {
				return Check{"FAIL", "NoOverlap", a.ID + "/" + b.ID, nil, 0}
			}
		}
	}
	return Check{Status: "PASS", Property: "Invariants"}
}

// Apply checks each source-order step on a private copy, using mathematical
// integer arithmetic. Rejection returns the original state, never a prefix.
func Apply(s State, a Action) (State, bool, string) {
	w := clone(s)
	for i, o := range a.Ops {
		key := o.Key.String()
		switch o.Kind {
		case "read_counter":
			if _, ok := w.Counters[key]; !ok {
				return s, false, "counter_missing"
			}
		case "add_counter":
			v, ok := w.Counters[key]
			if !ok {
				return s, false, "counter_missing"
			}
			max, ok := w.Bounds[o.Key.Resource]
			if !ok {
				return s, false, "unknown_resource"
			}
			n := new(big.Int).Add(big.NewInt(v), big.NewInt(o.Delta))
			if !n.IsInt64() || n.Sign() < 0 || n.Cmp(big.NewInt(max)) > 0 {
				return s, false, "counter_bounds"
			}
			w.Counters[key] = n.Int64()
		case "reserve_interval", "read_reservations":
			r := Range{o.Key, fmt.Sprintf("%s/%d", a.ID, i), o.Start, o.End}
			if !validRange(r) {
				return s, false, "invalid_range"
			}
			if o.Kind == "reserve_interval" {
				for _, old := range w.Reservations {
					if overlap(r, old) {
						return s, false, "reservation_conflict"
					}
				}
				w.Reservations = append(w.Reservations, r)
			}
		default:
			return s, false, "unsupported_op"
		}
	}
	return w, true, ""
}
func Equivalent(a, b State) bool {
	normalize := func(s State) State {
		x := clone(s)
		sort.Slice(x.Reservations, func(i, j int) bool { return x.Reservations[i].ID < x.Reservations[j].ID })
		return x
	}
	return reflect.DeepEqual(normalize(a), normalize(b))
}

// Reconcile validates final effects from authoritative committed receipts.
// Unique request IDs are folded once; duplicate calls must have identical actions.
// It checks totals/records, not serialization order or rejected snapshot choices.
func Reconcile(initial, final State, history []Record) Check {
	if c := Invariants(final); c.Status != "PASS" {
		return c
	}
	expected := clone(initial)
	unique := map[string]Action{}
	committed := map[string]bool{}
	possibleCommit := map[string]bool{}
	for _, r := range history {
		if r.Invocation == 0 || r.Completion <= r.Invocation {
			return Check{"FAIL", "HistoryIntervals", r.CallID, nil, 0}
		}
		old, seen := unique[r.Action.ID]
		if seen && !reflect.DeepEqual(old, r.Action) {
			return Check{"FAIL", "RequestIdentity", r.Action.ID, nil, 0}
		}
		unique[r.Action.ID] = r.Action
		switch r.Status {
		case "committed", "replayed":
			if r.Receipt != "committed" {
				return Check{"FAIL", "ReceiptAtomic", r.CallID, nil, 0}
			}
		case "rejected", "aborted", "exhausted", "stale", "canceled", "infrastructure", "invalid":
		case "unknown":
		default:
			return Check{"FAIL", "Outcome", r.Status, nil, 0}
		}
		if r.Status == "committed" || r.Status == "replayed" || r.Status == "unknown" {
			possibleCommit[r.Action.ID] = true
		}
		if r.Receipt == "committed" {
			committed[r.Action.ID] = true
		}
	}
	for id := range committed {
		if !possibleCommit[id] {
			return Check{"FAIL", "KnownAbortChangedState", id, nil, 0}
		}
	}
	// Totals are computed independently of source-order guards; a separate bounded
	// history search checks those guards. math/big prevents an oracle overflow.
	totals := map[string]*big.Int{}
	for k, v := range initial.Counters {
		totals[k] = big.NewInt(v)
	}
	ids := make([]string, 0, len(committed))
	for id := range committed {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		a := unique[id]
		for i, o := range a.Ops {
			switch o.Kind {
			case "add_counter":
				v, ok := totals[o.Key.String()]
				if !ok {
					return Check{"FAIL", "AtomicEffects", "missing initialized counter", nil, 0}
				}
				v.Add(v, big.NewInt(o.Delta))
			case "reserve_interval":
				expected.Reservations = append(expected.Reservations, Range{o.Key, fmt.Sprintf("%s/%d", id, i), o.Start, o.End})
			}
		}
	}
	for k, v := range totals {
		if !v.IsInt64() {
			return Check{"FAIL", "AtomicEffects", "total overflow", nil, 0}
		}
		expected.Counters[k] = v.Int64()
	}
	if !Equivalent(expected, final) {
		return Check{"FAIL", "AtomicEffects", "receipt effects do not equal independently queried state", nil, 0}
	}
	return Check{Status: "PASS", Property: "AtomicEffects"}
}

// Search checks small, unique-intention histories exactly. With realTime=false,
// this checks an outcome-explaining sequential order, stronger than checking
// invariants alone. With realTime=true, nonoverlapping call order is also imposed.
// SSI does not by itself promise full-outcome linearizability of aborted reads.
func Search(initial, final State, history []Record, realTime bool, budget int) Check {
	name := "SequentialOutcomeExplanation"
	if realTime {
		name = "Linearizability"
	}
	if len(history) > 10 {
		return Check{"BLOCKED", name, "exact search limited to ten calls", nil, 0}
	}
	seen := map[string]bool{}
	for _, r := range history {
		if seen[r.Action.ID] {
			return Check{"BLOCKED", name, "duplicate intentions require receipt reconciliation, not this unique-call search", nil, 0}
		}
		seen[r.Action.ID] = true
	}
	explored := 0
	blocked := false
	var witness []string
	var dfs func(State, uint64, []string) bool
	dfs = func(s State, mask uint64, path []string) bool {
		explored++
		if explored > budget {
			blocked = true
			return false
		}
		if mask == (uint64(1)<<len(history))-1 {
			if Equivalent(s, final) {
				witness = append([]string(nil), path...)
				return true
			}
			return false
		}
		for i, r := range history {
			bit := uint64(1) << i
			if mask&bit != 0 {
				continue
			}
			if realTime {
				ready := true
				for j, other := range history {
					if mask&(uint64(1)<<j) == 0 && j != i && other.Completion < r.Invocation {
						ready = false
						break
					}
				}
				if !ready {
					continue
				}
			}
			next := s
			allowed := true
			switch r.Status {
			case "committed", "replayed":
				var ok bool
				next, ok, _ = Apply(s, r.Action)
				allowed = ok
			case "unknown":
				if r.Receipt == "committed" {
					var ok bool
					next, ok, _ = Apply(s, r.Action)
					allowed = ok
				}
			case "rejected":
				_, ok, reason := Apply(s, r.Action)
				allowed = !ok && (r.Code == "" || r.Code == reason)
			case "aborted", "exhausted", "canceled", "infrastructure", "stale", "invalid":
			default:
				allowed = false
			}
			if allowed && dfs(next, mask|bit, append(path, r.CallID)) {
				return true
			}
		}
		return false
	}
	if dfs(clone(initial), 0, nil) {
		return Check{"PASS", name, "", witness, explored}
	}
	if blocked {
		return Check{"BLOCKED", name, "state-search budget exhausted", nil, explored}
	}
	return Check{"FAIL", name, "no explaining order in complete bounded search", nil, explored}
}

// Minimize computes a one-deletion-minimal failing input under the supplied
// independent replay predicate; it does not pretend arbitrary DB schedules shrink.
func Minimize(a []Record, fails func([]Record) bool) []Record {
	out := append([]Record(nil), a...)
	for changed := true; changed; {
		changed = false
		for i := range out {
			candidate := append(append([]Record(nil), out[:i]...), out[i+1:]...)
			if fails(candidate) {
				out = candidate
				changed = true
				break
			}
		}
	}
	return out
}

func FreshCatalog(plan, current int64) Check {
	if plan < 1 || plan != current {
		return Check{"FAIL", "FreshCommits", fmt.Sprintf("plan=%d current=%d", plan, current), nil, 0}
	}
	return Check{Status: "PASS", Property: "FreshCommits"}
}
