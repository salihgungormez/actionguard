//go:build postgres && agcalibration

package phase4

import (
	"actionguard.dev/actionguard/internal/benchrecord"
	"actionguard.dev/actionguard/internal/calibration"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

// Conservative retained-content accounting. The multiplier and fixed allowance
// cover allocator rounding; this is explicitly not total-process RSS accounting.
func historyCharge(c *perfCall) int64 {
	bytes := int64(unsafe.Sizeof(*c)) + int64(len(c.ID)+len(c.Error)) + int64(cap(c.Operation.Keys))*int64(unsafe.Sizeof(""))
	for _, key := range c.Operation.Keys {
		bytes += int64(len(key))
	}
	r := c.Result
	bytes += int64(len(r.Status) + len(r.Code) + len(r.SQLState) + len(r.Constraint) + len(r.PlanDigest) + len(r.Fingerprint))
	if s := c.Observation; s != nil {
		bytes += int64(unsafe.Sizeof(*s)) + int64(cap(s.Errors))*int64(unsafe.Sizeof(calibration.Event{}))
		for _, e := range s.Errors {
			bytes += int64(len(e.Stage) + len(e.State))
		}
	}
	charge := 2*bytes + 512
	if charge < benchrecord.BaseCharge {
		return benchrecord.BaseCharge
	}
	return charge
}
func verifySynthetic(path string, count int) error {
	f, e := os.Open(path)
	if e != nil {
		return e
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	token, e := dec.Token()
	if e != nil || token != json.Delim('{') {
		return fmt.Errorf("object: %v", e)
	}
	seen := false
	for dec.More() {
		key, e := dec.Token()
		if e != nil {
			return e
		}
		if key != "history" {
			var ignored json.RawMessage
			if e = dec.Decode(&ignored); e != nil {
				return e
			}
			continue
		}
		if seen {
			return fmt.Errorf("duplicate history")
		}
		seen = true
		token, e = dec.Token()
		if e != nil || token != json.Delim('[') {
			return fmt.Errorf("array: %v", e)
		}
		i := 0
		for dec.More() {
			var c perfCall
			if e = dec.Decode(&c); e != nil {
				return e
			}
			delta := int64(1)
			if i%2 == 1 {
				delta = -1
			}
			if c.ID != "r"+strconv.Itoa(i) || c.Operation.Delta != delta || c.Result.Status != Committed || c.CompleteNS-c.ScheduledNS != c.LatencyNS {
				return fmt.Errorf("missing/corrupt/reordered record %d", i)
			}
			i++
		}
		if _, e = dec.Token(); e != nil {
			return e
		}
		if i != count {
			return fmt.Errorf("count %d != %d", i, count)
		}
	}
	if _, e = dec.Token(); e != nil {
		return e
	}
	if _, e = dec.Token(); e != io.EOF {
		return fmt.Errorf("trailing data: %v", e)
	}
	if !seen {
		return fmt.Errorf("history absent")
	}
	return nil
}
func TestPhase4CapacityRoundTrip(t *testing.T) {
	if os.Getenv("AG_CAPACITY_STRESS") != "1" {
		t.Fatal("explicit capacity runner required")
	}
	dir := os.Getenv("ACTIONGUARD_CAPACITY_DIR")
	if dir == "" {
		t.Fatal("retained capacity evidence directory required")
	}
	if e := os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	const n = benchrecord.CapacityV2
	var before, filled, after runtime.MemStats
	runtime.ReadMemStats(&before)
	budget := benchrecord.NewBudget(benchrecord.RetainedBudgetV2)
	if !budget.Reserve(int64(n) * 8) {
		t.Fatal("slots")
	}
	records := make([]*perfCall, n)
	start := time.Now()
	for i := range records {
		if !budget.Reserve(benchrecord.BaseCharge) {
			t.Fatal("unexpected budget overflow")
		}
		delta := int64(1)
		if i%2 == 1 {
			delta = -1
		}
		c := &perfCall{ID: "r" + strconv.Itoa(i), Operation: phase4Operation{Counter: true, Keys: []string{"hot"}, Delta: delta}, ScheduledNS: int64(i) * 1000, InvokeNS: int64(i)*1000 + 1, CompleteNS: int64(i)*1000 + 999, LatencyNS: 999, ExecuteNS: 998, UnattributedNS: 498, Result: Result{Status: Committed, Code: "acknowledged", BusinessAttempts: 1}, Observation: &calibration.Sample{Transactions: 1, BusinessNS: 500}}
		budget.Complete(historyCharge(c) - benchrecord.BaseCharge)
		records[i] = c
	}
	if budget.Exceeded() {
		t.Fatal("capacity budget exceeded")
	}
	runtime.ReadMemStats(&filled)
	path := filepath.Join(dir, "capacity-history.json")
	if e := benchrecord.Write(path, map[string]any{"synthetic": true, "count": n, "scope": "recorder stress only; no PostgreSQL or business commits"}, records); e != nil {
		t.Fatal(e)
	}
	t.Log("full history written", n)
	// Drop only in-memory copies after durable output, not evidence or operations.
	records = nil
	runtime.GC()
	if e := verifySynthetic(path, n); e != nil {
		t.Fatal(e)
	}
	if verifySynthetic(path, n-1) == nil {
		t.Fatal("negative control: wrong expected count not detected")
	}
	runtime.ReadMemStats(&after)
	var usage syscall.Rusage
	if e := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); e != nil {
		t.Fatal(e)
	}
	rss := usage.Maxrss
	if runtime.GOOS != "darwin" {
		rss *= 1024
	}
	status := "PASS"
	if rss > 1610612736 {
		status = "FAIL"
	}
	result := map[string]any{"status": status, "synthetic": true, "records_written_and_independently_decoded": n, "elapsed_ns": time.Since(start).Nanoseconds(), "accounted_retained_bytes": budget.Used(), "accounting_budget_bytes": benchrecord.RetainedBudgetV2, "pointer_slot_bytes": int64(n) * 8, "heap_before": before.HeapAlloc, "heap_filled": filled.HeapAlloc, "heap_after_validation": after.HeapAlloc, "peak_rss_bytes": rss, "rss_limit_bytes": int64(1610612736), "bytes_allocated": after.TotalAlloc - before.TotalAlloc, "raw_history": "capacity-history.json", "notes": "Budget estimates retained history, not RSS; this empirical full-capacity native-counter-shape stress does not replace real PostgreSQL v2 qualification."}
	raw, e := json.MarshalIndent(result, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(dir, "capacity-result.json"), raw, 0600); e != nil {
		t.Fatal(e)
	}
	if status != "PASS" {
		t.Fatal("preregistered peak RSS limit exceeded", rss)
	}
}
func TestPhase4RecordingChargeAndOverflow(t *testing.T) {
	c := &perfCall{ID: "r0"}
	base := historyCharge(c)
	if base != benchrecord.BaseCharge {
		t.Fatal(base)
	}
	c.Observation = &calibration.Sample{Errors: make([]calibration.Event, 120)}
	if historyCharge(c) <= base || historyCharge(c) > benchrecord.MaxRecordCharge {
		t.Fatal("charge bounds")
	}
	budget := benchrecord.NewBudget(benchrecord.BaseCharge)
	if !budget.Reserve(base) {
		t.Fatal("reservation")
	}
	budget.Complete(historyCharge(c) - base)
	if !budget.Exceeded() || budget.Reserve(base) {
		t.Fatal("must stop new offers after overflow")
	}
}
