package benchrecord

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

type row struct {
	ID int `json:"id"`
}

func TestStreamingPreservesEveryRow(t *testing.T) {
	rows := []*row{{1}, {2}, {3}}
	var b bytes.Buffer
	if e := Encode(bufio.NewWriter(&b), map[string]any{"count": 3}, rows); e != nil {
		t.Fatal(e)
	}
	var d struct {
		Count   int
		History []row
	}
	if e := json.Unmarshal(b.Bytes(), &d); e != nil || d.Count != 3 || len(d.History) != 3 || d.History[2].ID != 3 {
		t.Fatal(e, d)
	}
}
func TestFailClosedAndNoOverwrite(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x.json")
	if e := Write(p, map[string]any{}, []*row{nil}); e == nil {
		t.Fatal("missing row accepted")
	}
	if _, e := os.Stat(p + ".partial"); e != nil {
		t.Fatal("partial not retained")
	}
	q := filepath.Join(t.TempDir(), "ok.json")
	if e := Write(q, map[string]any{}, []*row{{1}}); e != nil {
		t.Fatal(e)
	}
	before, _ := os.ReadFile(q)
	if e := Write(q, map[string]any{}, []*row{{2}}); e == nil {
		t.Fatal("overwritten")
	}
	after, _ := os.ReadFile(q)
	if !bytes.Equal(before, after) {
		t.Fatal("existing history changed")
	}
}

type broken struct{}

func (broken) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
func TestWriterErrorsAndNegativeControl(t *testing.T) {
	if e := Encode(bufio.NewWriter(broken{}), map[string]any{}, []*row{{1}}); !errors.Is(e, io.ErrClosedPipe) {
		t.Fatal(e)
	}
	if e := Encode(bufio.NewWriter(io.Discard), map[string]any{"history": true}, []*row{{1}}); e == nil {
		t.Fatal("duplicate accepted")
	}
	valid := func(rows []row, n int) bool {
		if len(rows) != n {
			return false
		}
		for i, r := range rows {
			if r.ID != i {
				return false
			}
		}
		return true
	}
	if valid([]row{{0}, {1}}, 3) {
		t.Fatal("deliberately dropped last record undetected")
	}
}
func TestBudgetConcurrentAndCompletionOverflow(t *testing.T) {
	b := NewBudget(100)
	var count atomic.Int64
	var wg sync.WaitGroup
	for n := 0; n < 16; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b.Reserve(1) {
				count.Add(1)
			}
		}()
	}
	wg.Wait()
	if count.Load() != 100 || b.Used() != 100 || !b.Exceeded() {
		t.Fatal(count.Load(), b.Used())
	}
	b = NewBudget(10)
	if !b.Reserve(8) {
		t.Fatal("reserve")
	}
	b.Complete(3)
	if b.Reserve(1) || b.Used() != 11 || !b.Exceeded() {
		t.Fatal("overflow hidden")
	}
}
func FuzzStreamRoundTrip(f *testing.F) {
	f.Add(uint8(32))
	f.Fuzz(func(t *testing.T, n uint8) {
		rows := make([]*row, int(n))
		for i := range rows {
			rows[i] = &row{i}
		}
		var b bytes.Buffer
		if e := Encode(bufio.NewWriter(&b), map[string]any{"n": n}, rows); e != nil {
			t.Fatal(e)
		}
		var d struct{ History []row }
		if e := json.Unmarshal(b.Bytes(), &d); e != nil || len(d.History) != len(rows) {
			t.Fatal(e)
		}
		for i, r := range d.History {
			if r.ID != i {
				t.Fatal("dropped/reordered row")
			}
		}
	})
}
func BenchmarkAccounting(b *testing.B) {
	budget := NewBudget(1 << 62)
	for n := 0; n < b.N; n++ {
		if !budget.Reserve(BaseCharge) {
			b.Fatal("budget")
		}
		budget.Complete(0)
	}
}

func TestSlotBoundary(t *testing.T) {
	for _, c := range []int{-1, 2, 3} {
		if CanOffer(c, 2) {
			t.Fatal("out-of-range slot accepted", c)
		}
	}
	if !CanOffer(1, 2) || CanOffer(0, 0) {
		t.Fatal("boundary")
	}
}
