// Package benchrecord bounds and streams experimental benchmark histories.
// It is not used by the execution engine.
package benchrecord

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync/atomic"
)

const CapacityV2 = 1250000
const RetainedBudgetV2 int64 = 3 * 1024 * 1024 * 1024
const BaseCharge int64 = 2048
const MaxRecordCharge int64 = 64 * 1024

// Budget bounds conservative retained-history accounting, not total process RSS.
// Completion accounting may exceed the limit for already-reserved in-flight
// actions. Those histories remain retained; no further offers are accepted.
type Budget struct {
	limit    int64
	used     atomic.Int64
	overflow atomic.Bool
}

func NewBudget(limit int64) *Budget { return &Budget{limit: limit} }
func (b *Budget) Reserve(n int64) bool {
	if n < 0 || b.overflow.Load() {
		return false
	}
	for {
		old := b.used.Load()
		if n > b.limit-old {
			b.overflow.Store(true)
			return false
		}
		if b.used.CompareAndSwap(old, old+n) {
			return true
		}
	}
}
func (b *Budget) Complete(extra int64) {
	if extra < 0 {
		panic("negative history accounting")
	}
	if b.used.Add(extra) > b.limit {
		b.overflow.Store(true)
	}
}
func (b *Budget) Used() int64    { return b.used.Load() }
func (b *Budget) Exceeded() bool { return b.overflow.Load() }

// Encode streams one record at a time. The metadata may contain bounded arrays
// (e.g. final state); it must not contain the history a second time.
func Encode[T any](w *bufio.Writer, metadata map[string]any, history []*T) error {
	if _, exists := metadata["history"]; exists {
		return errors.New("duplicate history field")
	}
	keys := make([]string, 0, len(metadata)+1)
	for k := range metadata {
		keys = append(keys, k)
	}
	keys = append(keys, "history")
	sort.Strings(keys)
	enc := json.NewEncoder(w)
	if _, e := w.WriteString("{"); e != nil {
		return e
	}
	for i, key := range keys {
		if i > 0 {
			if e := w.WriteByte(','); e != nil {
				return e
			}
		}
		raw, e := json.Marshal(key)
		if e != nil {
			return e
		}
		if _, e = w.Write(raw); e != nil {
			return e
		}
		if e = w.WriteByte(':'); e != nil {
			return e
		}
		if key != "history" {
			if e = enc.Encode(metadata[key]); e != nil {
				return e
			}
			continue
		}
		if e = w.WriteByte('['); e != nil {
			return e
		}
		for n, row := range history {
			if row == nil {
				return fmt.Errorf("missing history record %d", n)
			}
			if n > 0 {
				if e = w.WriteByte(','); e != nil {
					return e
				}
			}
			if e = enc.Encode(row); e != nil {
				return e
			}
		}
		if e = w.WriteByte(']'); e != nil {
			return e
		}
	}
	if _, e := w.WriteString("}\n"); e != nil {
		return e
	}
	return w.Flush()
}

// Write never overwrites an existing record. On failure the partial file remains
// inspectable; callers must mark the campaign incomplete rather than omit rows.
func Write[T any](path string, metadata map[string]any, history []*T) error {
	if _, e := os.Stat(path); e == nil {
		return errors.New("history destination already exists")
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	part := path + ".partial"
	f, e := os.OpenFile(part, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return e
	}
	if e = Encode(bufio.NewWriterSize(f, 65536), metadata, history); e != nil {
		_ = f.Close()
		return e
	}
	if e = f.Sync(); e != nil {
		_ = f.Close()
		return e
	}
	if e = f.Close(); e != nil {
		return e
	}
	if e = os.Link(part, path); e != nil {
		return e
	}
	return os.Remove(part)
}

// CanOffer is the producer's slot boundary; an attempted next offer must fail
// qualification rather than overwrite, sample or silently wrap the history.
func CanOffer(count, capacity int) bool { return capacity > 0 && count >= 0 && count < capacity }
