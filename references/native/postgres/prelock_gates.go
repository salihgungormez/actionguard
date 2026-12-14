package postgres

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/resource"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
)

const ResourcePrelockV1 = "actionguard.executor/prelock-v1-serializable"
const reservationGateSQL = "SELECT pg_catalog.pg_advisory_xact_lock($1::bigint)"
const reservationGateDomain = "actionguard.resource-gate/v1\x00"

// gateID projects only stable physical identities. Epoch, input interval and
// request identity deliberately do not partition the physical lock domain.
func gateID(database, storageCatalog, storageResource, tenant string, tuple []byte) int64 {
	h := sha256.New()
	h.Write([]byte(reservationGateDomain))
	for _, part := range [][]byte{[]byte(database), []byte(storageCatalog), []byte(storageResource), []byte(tenant), tuple} {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(part)))
		h.Write(size[:])
		h.Write(part)
	}
	return int64(binary.BigEndian.Uint64(h.Sum(nil)[:8]))
}
func sortedGateIDs(ids []int64) []int64 {
	out := append([]int64{}, ids...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	n := 0
	for _, id := range out {
		if n == 0 || id != out[n-1] {
			out[n] = id
			n++
		}
	}
	return out[:n]
}

// Called only on the freshly rebound complete program under the catalog fence.
// Fail closed for unknown operations, incomplete coverage or inconsistent keys.
func reservationGates(token Token, def catalog.Definition, b *compiler.Binding, tenant string) ([]int64, error) {
	invalid := errors.New("unsupported or inconsistent prelock projection")
	if token.DatabaseIdentity == "" || def.ID == "" || b == nil || len(b.Footprints) != len(b.Operations) || len(b.Operations) == 0 || len(b.Operations) > 64 {
		return nil, invalid
	}
	by := map[string]catalog.Resource{}
	ids := map[string]bool{}
	for _, r := range def.Resources {
		if r.ID == "" || by[r.Name].ID != "" || ids[r.ID] {
			return nil, invalid
		}
		by[r.Name] = r
		ids[r.ID] = true
	}
	var gates []int64
	for i, f := range b.Footprints {
		r, ok := by[f.Identity.Resource]
		if !ok || f.Operation != i || f.Identity.Catalog != def.Name || f.Identity.CatalogVersion != def.Version || f.Identity.Tenant != tenant {
			return nil, invalid
		}
		if _, err := f.Identity.Encode(); err != nil {
			return nil, invalid
		}
		key, err := catalog.Tuple(f.Identity.Keys, r.KeyArity)
		if err != nil {
			return nil, invalid
		}
		switch b.Operations[i].Kind {
		case "read_counter", "add_counter":
			access := "read"
			if b.Operations[i].Kind == "add_counter" {
				access = "read_write"
			}
			if r.Kind != "counter" || f.Predicate != "point" || f.Interval != nil || f.Access != access {
				return nil, invalid
			}
		case "read_reservations", "reserve_interval":
			access := "read"
			if b.Operations[i].Kind == "reserve_interval" {
				access = "read_write"
			}
			if r.Kind != "reservations" || f.Predicate != "overlap" || f.Interval == nil || f.Access != access {
				return nil, invalid
			}
			iv, err := resource.NewInterval(f.Interval.Start, f.Interval.End)
			if err != nil || iv != *f.Interval {
				return nil, invalid
			}
			gates = append(gates, gateID(token.DatabaseIdentity, def.ID, r.ID, tenant, key))
		default:
			return nil, invalid
		}
	}
	return sortedGateIDs(gates), nil
}

// ExplainResourcePrelockV1 is diagnostic only; it neither changes the durable
// plan hash nor attests that the catalog is still current at execution time.
// The executor rebinds and derives the gates again under its native fence.
func ExplainResourcePrelockV1(b *Bound) ([]byte, error) {
	if b == nil || b.plan == nil {
		return nil, errors.New("bound plan required")
	}
	binding, di := b.plan.program.Bind(b.input, b.tenant)
	if len(di) > 0 {
		return nil, errors.New("invalid input")
	}
	gates, err := reservationGates(b.plan.token, b.plan.descriptor.Definition(), binding, b.tenant)
	if err != nil {
		return nil, err
	}
	out := struct {
		Protocol string   `json:"protocol"`
		Plan     string   `json:"base_plan_digest"`
		SQL      string   `json:"gate_sql"`
		Gates    []string `json:"signed_gate_ids"`
	}{ResourcePrelockV1, b.plan.Hash(), reservationGateSQL, []string{}}
	for _, g := range gates {
		out.Gates = append(out.Gates, strconv.FormatInt(g, 10))
	}
	return json.Marshal(out)
}
