//go:build postgres && agcalibration

package phase4

import (
	"actionguard.dev/actionguard/admission"
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/internal/benchrecord"
	"actionguard.dev/actionguard/internal/calibration"
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/actionguard/validation/oracle"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

type perfCall struct {
	ID                   string              `json:"id"`
	Operation            phase4Operation     `json:"operation"`
	ScheduledNS          int64               `json:"scheduled_ns"`
	InvokeNS             int64               `json:"invoke_ns"`
	CompleteNS           int64               `json:"complete_ns"`
	LatencyNS            int64               `json:"latency_ns"`
	BindingNS            int64               `json:"binding_ns"`
	QueueNS              int64               `json:"queue_ns"`
	ExecuteNS            int64               `json:"execute_ns"`
	RetryBackoffBudgetNS int64               `json:"retry_backoff_budget_ns"`
	UnattributedNS       int64               `json:"unattributed_ns"`
	Result               Result              `json:"result"`
	Observation          *calibration.Sample `json:"observation,omitempty"`
	Error                string              `json:"error,omitempty"`
}
type perfConfig struct {
	Mode, Strategy, Traffic, Instrumentation, Phase string
	Seed                                            int64
	Duration                                        time.Duration
	Rate                                            float64
}

func perfEnv(t *testing.T) perfConfig {
	t.Helper()
	sec, e := strconv.Atoi(os.Getenv("AG_PERF_SECONDS"))
	if e != nil || sec < 1 || sec > 60 {
		t.Fatal("AG_PERF_SECONDS must be 1..60")
	}
	seed, e := strconv.ParseInt(os.Getenv("AG_PERF_SEED"), 10, 64)
	if e != nil {
		t.Fatal(e)
	}
	c := perfConfig{Mode: os.Getenv("AG_PERF_MODE"), Strategy: os.Getenv("AG_PERF_STRATEGY"), Traffic: os.Getenv("AG_PERF_TRAFFIC"), Instrumentation: os.Getenv("AG_PERF_INSTRUMENTATION"), Phase: os.Getenv("AG_PERF_PHASE"), Seed: seed, Duration: time.Duration(sec) * time.Second}
	if c.Traffic == "" {
		c.Traffic = "closed_loop"
	}
	if c.Traffic != "closed_loop" && c.Traffic != "open_loop" {
		t.Fatal("invalid traffic")
	}
	if c.Traffic == "open_loop" {
		c.Rate, e = strconv.ParseFloat(os.Getenv("AG_PERF_RATE"), 64)
		if e != nil || c.Rate <= 0 || c.Rate > 10000 || math.IsNaN(c.Rate) || math.IsInf(c.Rate, 0) {
			t.Fatal("explicit offered rate required: 0..10000/s")
		}
	}
	valid := false
	for _, m := range []string{"counter_hot", "independent", "ranges_adjacent", "ranges_overlap", "mixed", "multi", "zipf"} {
		valid = valid || m == c.Mode
	}
	if !valid || len(c.Strategy) != 1 || c.Strategy[0] < 'A' || c.Strategy[0] > 'F' {
		t.Fatal("invalid cell")
	}
	if c.Instrumentation != "off" && c.Instrumentation != "aggregate" {
		t.Fatal("invalid instrumentation")
	}
	if c.Phase != "warmup" && c.Phase != "measured" {
		t.Fatal("invalid phase")
	}
	return c
}
func perfOperation(mode string, i int, rng *rand.Rand, z *rand.Zipf) phase4Operation {
	key := "hot"
	switch mode {
	case "independent":
		key = fmt.Sprint("k", rng.Intn(128))
	case "zipf":
		key = fmt.Sprint("k", z.Uint64())
	}
	n := i
	if mode != "ranges_adjacent" {
		n = i / 64
	}
	base := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC).UnixMicro()
	start := base + int64(n)*1000000
	delta := int64(1)
	if i%2 == 1 {
		delta = -1
	}
	op := phase4Operation{Counter: mode != "ranges_adjacent" && mode != "ranges_overlap", Range: mode == "mixed" || mode == "ranges_adjacent" || mode == "ranges_overlap", Keys: []string{key}, Delta: delta, Start: start, End: start + 1000000}
	if mode == "multi" {
		op.Keys = append(op.Keys, "shared")
	}
	return op
}
func perfState(initial, final oracle.State, calls []perfCall, receipts map[string]string, equivalent bool) error {
	return perfStateAt(initial, final, len(calls), func(i int) *perfCall { return &calls[i] }, receipts, equivalent)
}
func perfStateAt(initial, final oracle.State, count int, at func(int) *perfCall, receipts map[string]string, equivalent bool) error {
	expected := oracle.State{Bounds: initial.Bounds, Counters: map[string]int64{}, Reservations: []oracle.Range{}}
	for k, v := range initial.Counters {
		expected.Counters[k] = v
	}
	committed := map[string]bool{}
	for i := 0; i < count; i++ {
		c := at(i)
		if c.Error != "" {
			if c.Error != "generator_backpressure" {
				return fmt.Errorf("harness failure: %s", c.Error)
			}
			if c.Result.Status == "committed" {
				return fmt.Errorf("error committed")
			}
			continue
		}
		switch c.Result.Status {
		case Committed, Rejected, Exhausted:
		default:
			return fmt.Errorf("unexpected outcome %s", c.Result.Status)
		}
		if c.Result.Status == Rejected && (!c.Operation.Range || c.Result.SQLState != "23P01" || c.Result.Code != "reservation_conflict") {
			return fmt.Errorf("unsupported business rejection")
		}
		if c.Result.Status == Exhausted && ((c.Result.SQLState != "40001" && c.Result.SQLState != "40P01") || (c.Result.AdmissionAttempts != 20 && c.Result.BusinessAttempts != 20)) {
			return fmt.Errorf("invalid exhausted outcome")
		}
		if c.Result.Status != Committed {
			if receipts[c.ID] == "committed" {
				return fmt.Errorf("noncommit receipt")
			}
			continue
		}
		committed[c.ID] = true
		ordinal := 0
		if c.Operation.Counter {
			for _, k := range c.Operation.Keys {
				wire := (oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{k}}).String()
				v, ok := expected.Counters[wire]
				if !ok {
					return fmt.Errorf("unknown key")
				}
				expected.Counters[wire] = v + c.Operation.Delta
				ordinal++
			}
		}
		if c.Operation.Range {
			expected.Reservations = append(expected.Reservations, oracle.Range{ID: fmt.Sprintf("%s/%d", c.ID, ordinal), Key: oracle.Key{Resource: "calendar", Tenant: "tenant", Parts: []string{c.Operation.Keys[0]}}, Start: c.Operation.Start, End: c.Operation.End})
		}
		if equivalent && receipts[c.ID] != "committed" {
			return fmt.Errorf("missing committed receipt")
		}
	}
	for id, s := range receipts {
		if s == "committed" && !committed[id] {
			return fmt.Errorf("extra committed receipt")
		}
	}
	if !equivalent && len(receipts) > 0 {
		return fmt.Errorf("native unexpected receipts")
	}
	if !oracle.Equivalent(expected, final) {
		return fmt.Errorf("effect/atomicity mismatch")
	}
	for _, v := range final.Counters {
		if v < 0 || v > 1000000 {
			return fmt.Errorf("counter bounds")
		}
	}
	ranges := append([]oracle.Range(nil), final.Reservations...)
	sort.Slice(ranges, func(i, j int) bool {
		a, b := ranges[i], ranges[j]
		if a.Key.String() != b.Key.String() {
			return a.Key.String() < b.Key.String()
		}
		return a.Start < b.Start
	})
	ids := map[string]bool{}
	for i, r := range ranges {
		if r.Start >= r.End || ids[r.ID] {
			return fmt.Errorf("invalid range/identity")
		}
		ids[r.ID] = true
		if i > 0 && ranges[i-1].Key.String() == r.Key.String() && ranges[i-1].End > r.Start {
			return fmt.Errorf("overlap")
		}
	}
	// In this fixed aligned-slot workload, every exclusion loser must have a
	// committed overlapping witness; an adjacent slot cannot justify rejection.
	witnesses := map[string]map[int64]int64{}
	for _, r := range ranges {
		key := r.Key.String()
		if witnesses[key] == nil {
			witnesses[key] = map[int64]int64{}
		}
		witnesses[key][r.Start] = r.End
	}
	for i := 0; i < count; i++ {
		c := at(i)
		if c.Result.Status == Rejected {
			key := (oracle.Key{Resource: "calendar", Tenant: "tenant", Parts: []string{c.Operation.Keys[0]}}).String()
			if witnesses[key][c.Operation.Start] != c.Operation.End {
				return fmt.Errorf("rejection lacks committed interval witness")
			}
		}
	}
	return nil
}
func TestPhase4PerformanceCell(t *testing.T) {
	c := perfEnv(t)
	seconds, err := strconv.Atoi(os.Getenv("AG_PERF_WARMUP_SECONDS"))
	if err != nil || seconds < 1 || seconds > 60 || c.Phase != "measured" {
		t.Fatal("paired warmup required")
	}
	directory := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	warm := c
	warm.Phase = "warmup"
	warm.Duration = time.Duration(seconds) * time.Second
	if !t.Run("warmup", func(t *testing.T) { performanceRun(t, warm, filepath.Join(filepath.Dir(directory), "warmup")) }) {
		t.Fatal("warmup failed; measurement not accepted")
	}
	t.Run("measured", func(t *testing.T) { performanceRun(t, c, directory) })
}
func performanceRun(t *testing.T, c perfConfig, dir string) {
	h := newHarness(t, "1000000")
	var ops []contract.Operation
	if c.Mode != "ranges_adjacent" && c.Mode != "ranges_overlap" {
		ops = append(ops, add())
	}
	if c.Mode == "multi" {
		o := add()
		k := "shared"
		o.Keys = []expr.Source{{Op: "literal", Type: expr.ID, Value: &k}}
		ops = append(ops, o)
	}
	if c.Mode == "mixed" || c.Mode == "ranges_adjacent" || c.Mode == "ranges_overlap" {
		ops = append(ops, reserve())
	}
	plan := h.plan("calibration", ops...)
	view, e := conflict.FromPlan(plan, h.programs[plan.Hash()])
	if e != nil {
		t.Fatal(e)
	}
	if c.Mode == "independent" || c.Mode == "zipf" {
		for i := 0; i < 128; i++ {
			h.seed(fmt.Sprint("k", i), 500000)
		}
	} else {
		h.seed("hot", 500000)
	}
	if c.Mode == "multi" {
		h.seed("shared", 500000)
	}
	dsn := os.Getenv("ACTIONGUARD_TEST_DSN") + " user=" + h.role + " password=actionguard_test_only"
	var wrap = calibration.Wrap
	if c.Instrumentation == "off" {
		wrap = nil
	}
	pool, e := postgres.CalibrationPool(h.runtime, dsn, wrap)
	if e != nil {
		t.Fatal(e)
	}
	native, e := postgres.CalibrationPool(nil, dsn, wrap)
	if e != nil {
		t.Fatal(e)
	}
	old := h.nativePool
	h.nativePool = native
	if e = old.Close(); e != nil {
		t.Fatal(e)
	}
	defer native.Close()
	// Preconnect every configured slot. This removes lazy-connect asymmetry, not SQL work.
	for _, p := range []*sql.DB{pool, native} {
		conns := []*sql.Conn{}
		for i := 0; i < 16; i++ {
			v, err := p.Conn(h.ctx)
			if err != nil {
				t.Fatal(err)
			}
			conns = append(conns, v)
		}
		for _, v := range conns {
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	cfg := admission.Config{Mode: admission.Direct, MaxRunning: 256}
	switch c.Strategy {
	case "D":
		cfg = admission.Config{Mode: admission.GlobalFIFO, MaxRunning: 1, MaxQueued: 512}
	case "E":
		cfg = admission.Config{Mode: admission.ResourceFIFO, MaxRunning: 16, MaxQueued: 512}
	case "F":
		cfg = admission.Config{Mode: admission.WorkerPool, MaxRunning: 16, MaxQueued: 512}
	}
	gate, e := admission.New(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer gate.Close()
	initial, _, e := independentSnapshot(h, map[string]int64{"credits": 1000000})
	if e != nil {
		t.Fatal(e)
	}
	rng := rand.New(rand.NewSource(c.Seed))
	z := rand.NewZipf(rng, 1.2, 1, 127)
	limit := 500000
	recordingV2 := os.Getenv("AG_RECORDING_VERSION") == "v2"
	if value := os.Getenv("AG_RECORDING_VERSION"); value != "" && value != "v1" && value != "v2" {
		t.Fatal("unsupported recording version")
	}
	var budget *benchrecord.Budget
	var shapeExceeded atomic.Bool
	if recordingV2 {
		limit = benchrecord.CapacityV2
		budget = benchrecord.NewBudget(benchrecord.RetainedBudgetV2)
		if !budget.Reserve(int64(limit) * int64(unsafe.Sizeof((*perfCall)(nil)))) {
			t.Fatal("slot budget")
		}
	}
	reserve := func() bool { return !recordingV2 || budget.Reserve(benchrecord.BaseCharge) }
	// Fixed bounded pointer slots; records allocate only for actual offers.
	// Bounded history overhead is common to all comparators and explicitly reported.
	calls := make([]*perfCall, limit)
	tasks := make(chan int, 512)
	var wg sync.WaitGroup
	var before, after runtime.MemStats
	var cpuBefore, cpuAfter syscall.Rusage
	runtime.ReadMemStats(&before)
	cpuBeforeErr := syscall.Getrusage(syscall.RUSAGE_SELF, &cpuBefore)
	statsBefore := pool.Stats()
	nativeBefore := native.Stats()
	origin := time.Now()
	utilization := []map[string]any{}
	samplingDone, samplingStopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(samplingStopped)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-samplingDone:
				return
			case <-ticker.C:
				utilization = append(utilization, map[string]any{"offset_ns": time.Since(origin).Nanoseconds(), "runtime": pool.Stats(), "native": native.Stats(), "goroutines": runtime.NumGoroutine()})
			}
		}
	}()
	work := func(i int) {
		call := calls[i]
		call.InvokeNS = time.Since(origin).Nanoseconds()
		began := time.Now()
		ctx := h.ctx
		if c.Instrumentation != "off" {
			call.Observation = &calibration.Sample{}
			ctx = calibration.WithSample(ctx, call.Observation)
		}
		execute := func() {
			s := time.Now()
			if c.Strategy == "B" || c.Strategy == "C" {
				iso := sql.LevelSerializable
				if c.Strategy == "C" {
					iso = sql.LevelReadCommitted
				}
				call.Result = phase4Native(ctx, h, call.ID, call.Operation, iso)
			}
			call.ExecuteNS = time.Since(s).Nanoseconds()
		}
		if c.Strategy == "B" || c.Strategy == "C" {
			call.BindingNS = 0 // Native business-only operations have no contract binding.
			execute()
		} else {
			raw := input(call.Operation.Keys[0], strconv.FormatInt(call.Operation.Delta, 10), time.UnixMicro(call.Operation.Start).UTC().Format(time.RFC3339Nano), time.UnixMicro(call.Operation.End).UTC().Format(time.RFC3339Nano), "")
			bound, err := plan.Bind(raw, "tenant", call.ID)
			var action *conflict.Action
			if err == nil && c.Strategy != "A" {
				action, err = view.Bind(raw, "tenant", call.ID)
			}
			call.BindingNS = time.Since(began).Nanoseconds()
			if err != nil {
				call.Error = err.Error()
			} else {
				var permit *admission.Permit
				if c.Strategy != "A" {
					q := time.Now()
					permit, err = gate.Acquire(ctx, action)
					call.QueueNS = time.Since(q).Nanoseconds()
				}
				if err != nil {
					call.Error = err.Error()
				} else {
					start := time.Now()
					call.Result = h.runtime.Execute(ctx, bound, RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
					call.ExecuteNS = time.Since(start).Nanoseconds()
					if permit != nil {
						permit.Release()
					}
				}
			}
		}
		call.CompleteNS = time.Since(origin).Nanoseconds()
		call.LatencyNS = call.CompleteNS - call.ScheduledNS
		for _, n := range []int{call.Result.AdmissionAttempts, call.Result.BusinessAttempts} {
			if n > 1 {
				call.RetryBackoffBudgetNS += int64(n*(n-1)/2) * int64(time.Millisecond)
			}
		}
		if call.Observation != nil {
			s := call.Observation.Snapshot()
			call.Observation = s
			call.UnattributedNS = call.ExecuteNS - s.AdmissionNS - s.BusinessNS - s.UndeterminedNS - call.RetryBackoffBudgetNS
		}
		if recordingV2 {
			charge := historyCharge(call)
			if charge > benchrecord.MaxRecordCharge {
				shapeExceeded.Store(true)
			}
			budget.Complete(charge - benchrecord.BaseCharge)
		}
	}
	done := make(chan struct{}, 16)
	for j := 0; j < 16; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range tasks {
				work(i)
				if c.Traffic == "closed_loop" {
					done <- struct{}{}
				}
			}
		}()
	}
	count := 0
	ceiling := false
	if c.Traffic == "closed_loop" {
		// At most 16 outstanding calls, independent of the task buffer capacity.
		outstanding := 0
		for time.Since(origin) < c.Duration && benchrecord.CanOffer(count, limit) {
			if outstanding == 16 {
				<-done
				outstanding--
				continue
			}
			if !reserve() {
				break
			}
			i := count
			calls[i] = &perfCall{}
			calls[i].ID = fmt.Sprint("r", i)
			calls[i].Operation = perfOperation(c.Mode, i, rng, z)
			calls[i].ScheduledNS = time.Since(origin).Nanoseconds()
			tasks <- i
			count++
			outstanding++
		}
		if count == limit && time.Since(origin) < c.Duration {
			ceiling = true
		}
		close(tasks)
		for outstanding > 0 {
			<-done
			outstanding--
		}
	} else {
		arrivals := rand.New(rand.NewSource(c.Seed ^ 771))
		offset := time.Duration(0)
		for offset < c.Duration && benchrecord.CanOffer(count, limit) {
			if delay := time.Until(origin.Add(offset)); delay > 0 {
				timer := time.NewTimer(delay)
				<-timer.C
			}
			if !reserve() {
				break
			}
			i := count
			calls[i] = &perfCall{}
			call := calls[i]
			call.ID = fmt.Sprint("r", i)
			call.Operation = perfOperation(c.Mode, i, rng, z)
			call.ScheduledNS = int64(offset)
			select {
			case tasks <- i:
			default:
				call.InvokeNS = time.Since(origin).Nanoseconds()
				call.CompleteNS = call.InvokeNS
				call.LatencyNS = call.CompleteNS - call.ScheduledNS
				call.Error = "generator_backpressure"
			}
			count++
			offset += time.Duration(arrivals.ExpFloat64() / c.Rate * float64(time.Second))
		}
		if count == limit && offset < c.Duration {
			ceiling = true
		}
		close(tasks)
	}
	wg.Wait()
	if remaining := time.Until(origin.Add(c.Duration)); remaining > 0 {
		timer := time.NewTimer(remaining)
		<-timer.C
	}
	close(samplingDone)
	<-samplingStopped
	elapsed := time.Since(origin).Nanoseconds()
	window := c.Duration.Nanoseconds()
	cpuAfterErr := syscall.Getrusage(syscall.RUSAGE_SELF, &cpuAfter)
	runtime.ReadMemStats(&after)
	statsAfter := pool.Stats()
	nativeAfter := native.Stats()
	final, receipts, observeErr := independentSnapshot(h, initial.Bounds)
	checkErr := observeErr
	if checkErr == nil {
		if recordingV2 {
			checkErr = perfStateAt(initial, final, count, func(i int) *perfCall { return calls[i] }, receipts, c.Strategy != "B" && c.Strategy != "C")
		} else {
			values := make([]perfCall, count)
			for i, call := range calls[:count] {
				values[i] = *call
			}
			checkErr = perfState(initial, final, values, receipts, c.Strategy != "B" && c.Strategy != "C")
		}
	}
	check := "PASS"
	if checkErr != nil {
		check = "FAIL"
	}
	status := "PASS"
	if checkErr != nil {
		status = "FAIL"
	}
	memoryCeiling := recordingV2 && (budget.Exceeded() || shapeExceeded.Load())
	if ceiling || memoryCeiling {
		status = "BLOCKED"
	}
	endCount, committedEnd := 0, 0
	for _, v := range calls[:count] {
		if v.CompleteNS <= window {
			endCount++
			if v.Result.Status == Committed {
				committedEnd++
			}
		}
	}
	tv := func(v syscall.Timeval) int64 { return v.Sec*1e9 + int64(v.Usec)*1000 }
	cpuStatus := "PASS"
	if cpuBeforeErr != nil || cpuAfterErr != nil {
		cpuStatus = "UNAVAILABLE"
	}
	record := map[string]any{"cpu_status": cpuStatus, "cpu_before_error": fmt.Sprint(cpuBeforeErr), "cpu_after_error": fmt.Sprint(cpuAfterErr), "connection_utilization": utilization, "version": "actionguard.phase4a-performance/v1", "status": status, "config": c, "instrumentation": c.Instrumentation, "clients": 16, "pool": 16, "count": count, "max_offers_reached": ceiling, "measurement_window_ns": window, "drained_elapsed_ns": elapsed, "completed_in_window": endCount, "committed_in_window": committedEnd, "history": calls[:count], "initial": initial, "final": final, "receipts": receipts, "oracle": map[string]any{"status": check, "error": fmt.Sprint(checkErr)}, "equivalent_protocol": c.Strategy != "B" && c.Strategy != "C", "alloc_bytes": after.TotalAlloc - before.TotalAlloc, "allocations": after.Mallocs - before.Mallocs, "heap_before": before.HeapAlloc, "heap_after": after.HeapAlloc, "go_runtime_sys_bytes": after.Sys, "max_rss_platform_units": cpuAfter.Maxrss, "cpu_ns": tv(cpuAfter.Utime) - tv(cpuBefore.Utime) + tv(cpuAfter.Stime) - tv(cpuBefore.Stime), "pool_wait_ns": int64(statsAfter.WaitDuration - statsBefore.WaitDuration), "pool_wait_count": statsAfter.WaitCount - statsBefore.WaitCount, "native_pool_wait_ns": int64(nativeAfter.WaitDuration - nativeBefore.WaitDuration), "native_pool_wait_count": nativeAfter.WaitCount - nativeBefore.WaitCount, "runtime_pool_final": statsAfter, "native_pool_final": nativeAfter, "limitations": []string{"Transaction driver timing excludes pool acquisition; aggregate DBStats pool waits are run-level only.", "Early failed transaction domains remain undetermined; do not assign them to admission by guess.", "Retry backoff is nominal budget, not measured sleep duration; unattributed residual also includes executor CPU and timer overshoot.", "No general linearizability proof; independent committed effects, receipts, bounds and interval exclusivity checked."}}
	if dir == "" {
		t.Fatal("history directory required")
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	if recordingV2 {
		record["recording_version"] = "v2"
		record["record_capacity"] = limit
		record["recording_budget_bytes"] = benchrecord.RetainedBudgetV2
		record["recording_accounted_bytes"] = budget.Used()
		record["recording_budget_exceeded"] = memoryCeiling
		delete(record, "history")
		if e = benchrecord.Write(filepath.Join(dir, "performance.json"), record, calls[:count]); e != nil {
			t.Fatal(e)
		}
		var finalized syscall.Rusage
		if e = syscall.Getrusage(syscall.RUSAGE_SELF, &finalized); e != nil {
			t.Fatal(e)
		}
		rss := finalized.Maxrss
		if runtime.GOOS != "darwin" {
			rss *= 1024
		}
		finalStatus := "PASS"
		if rss > 1610612736 {
			finalStatus = "FAIL"
		}
		detail := map[string]any{"status": finalStatus, "recording_version": "v2", "records": count, "process_peak_rss_bytes_after_finalization": rss, "rss_limit_bytes": int64(1610612736), "scope": "Entire Go test-process lifetime including warmup, oracle and output, not database/server RSS."}
		finalizedRaw, err := json.MarshalIndent(detail, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "recording-finalization.json"), finalizedRaw, 0600); err != nil {
			t.Fatal(err)
		}
		if finalStatus != "PASS" {
			t.Error("post-finalization process RSS exceeds preregistered bound", rss)
		}

	} else {
		raw, err := json.MarshalIndent(record, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "performance.json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if memoryCeiling {
		t.Error("retained-history budget/record shape exceeded; campaign incomplete")
	}

	if checkErr != nil {
		t.Error(checkErr)
	}
	if ceiling {
		t.Error("bounded history capacity reached; campaign incomplete")
	}
	if e = gate.Shutdown(context.Background()); e != nil {
		t.Error(e)
	}
	assertHygiene(t, h)
}
