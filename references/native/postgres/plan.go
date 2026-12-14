// Package postgres compiles the restricted contract primitives for managed
// PostgreSQL 18 storage. Plans are opaque; caller-supplied IR and SQL are never
// executable authority.
package postgres

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/ir"
)

const Protocol = "actionguard.postgres/v1"

type Token struct {
	CatalogID        string `json:"catalog_id"`
	LogicalVersion   string `json:"logical_version"`
	Epoch            int64  `json:"epoch"`
	DescriptorDigest string `json:"descriptor_digest"`
	SchemaDigest     string `json:"schema_digest"`
	DatabaseIdentity string `json:"database_identity"`
	ServerMajor      int    `json:"server_major"`
}
type Parameter struct {
	Position int    `json:"position"`
	Name     string `json:"name"`
	Type     string `json:"type"`
}
type Statement struct {
	Operation    int         `json:"operation"`
	Kind         string      `json:"kind"`
	StorageID    string      `json:"storage_id"`
	SQL          string      `json:"sql"`
	Parameters   []Parameter `json:"parameters"`
	ExpectedRows string      `json:"expected_rows"`
	Constraint   string      `json:"constraint,omitempty"`
}
type ErrorRule struct {
	SQLState  string `json:"sqlstate"`
	Phase     string `json:"phase"`
	Treatment string `json:"treatment"`
}
type ExpectedConstraint struct {
	StorageID string `json:"storage_id"`
	Name      string `json:"name"`
	Kind      string `json:"kind"`
	Semantics string `json:"semantics"`
}
type Explanation struct {
	ContractIR      ir.Document          `json:"contract_ir"`
	Prelocks        []Statement          `json:"counter_prelock_templates"`
	Constraints     []ExpectedConstraint `json:"expected_constraints"`
	ErrorRules      []ErrorRule          `json:"error_rules"`
	Version         string               `json:"version"`
	ContractName    string               `json:"contract_name"`
	ContractVersion string               `json:"contract_version"`
	ContractDigest  string               `json:"contract_digest"`
	CompilerVersion string               `json:"compiler_version"`
	Token           Token                `json:"token"`
	Resources       []catalog.Resource   `json:"resources"`
	Obligations     []ir.Obligation      `json:"obligations"`
	Statements      []Statement          `json:"statements"`
	Transaction     string               `json:"transaction"`
	LockOrder       string               `json:"lock_order"`
	Outcomes        []string             `json:"outcomes"`
}

// Plan is constructed only after database registration and schema attestation.
// Explain and Snapshot are defensive copies, never mutable execution input.
type Plan struct {
	program     *compiler.Program
	descriptor  *catalog.Descriptor
	schema      string
	token       Token
	explanation []byte
	digest      string
	statements  []Statement
}

func (p *Plan) Explain() []byte {
	if p == nil {
		return nil
	}
	return append([]byte(nil), p.explanation...)
}
func (p *Plan) Hash() string {
	if p == nil {
		return ""
	}
	return p.digest
}
func (p *Plan) Snapshot() Explanation {
	var x Explanation
	if p != nil {
		_ = json.Unmarshal(p.explanation, &x)
	}
	return x
}

// quote is used only after the managed identifier grammar has been checked.
func quote(s string) string          { return `"` + s + `"` }
func table(schema, id string) string { return quote(schema) + "." + quote("r_"+id) }
func lower(p *compiler.Program, d *catalog.Descriptor, schema string, t Token) (*Plan, error) {
	if !catalog.Identifier(schema) {
		return nil, errors.New("invalid managed schema")
	}
	if e := d.Match(p); e != nil {
		return nil, e
	}
	def := d.Definition()
	if t.CatalogID != def.ID || t.LogicalVersion != def.Version || t.Epoch < 1 || t.DescriptorDigest != d.Digest() || t.SchemaDigest == "" || t.DatabaseIdentity == "" || t.ServerMajor != 18 {
		return nil, errors.New("invalid plan token")
	}
	doc := p.IR()
	by := map[string]catalog.Resource{}
	for _, r := range def.Resources {
		by[r.Name] = r
	}
	out := Explanation{Version: Protocol, ContractName: doc.Name, ContractVersion: doc.Version, ContractDigest: p.Hash(), CompilerVersion: doc.CompilerVersion, Token: t, Resources: def.Resources, Obligations: doc.Obligations, Statements: []Statement{}, Transaction: "SERIALIZABLE; durable admission; atomic business mutations and completion", LockOrder: "catalog FOR SHARE; request FOR UPDATE; distinct counter rows by stable ID/tenant/tuple FOR UPDATE; source-order primitives", Outcomes: []string{"committed", "replayed", "rejected", "stale", "aborted", "exhausted", "infrastructure", "unknown", "canceled"}}
	out.ContractIR = doc
	out.Prelocks = []Statement{}
	out.Constraints = []ExpectedConstraint{}
	out.ErrorRules = []ErrorRule{{"55P03,57014,25P02", "precommit", "known abort; no automatic retry; context cancellation distinguished"}, {"40001,40P01", "any", "known abort; bounded complete transaction retry"}, {"23505", "admission requests_pkey only", "same-identity fresh transaction lookup"}, {"23P01", "business expected resource exclusion only", "reject entire attempt after rollback"}, {"23514,22003,unexpected constraints", "precommit", "fail closed; no automatic retry"}, {"EOF,connection loss,cancellation,shutdown", "after entering Commit", "unknown; no automatic retry"}}
	for _, r := range def.Resources {
		out.Constraints = append(out.Constraints, ExpectedConstraint{r.ID, constraint(r.ID, "pk"), "primary_key", "immediate, nondeferrable"})
		if r.Kind == "counter" {
			out.Prelocks = append(out.Prelocks, Statement{Operation: -1, Kind: "prelock_counter", StorageID: r.ID, SQL: "SELECT value FROM " + table(schema, r.ID) + " WHERE tenant_id=$1 AND key_tuple=$2 FOR UPDATE", Parameters: []Parameter{{1, "tenant", "text"}, {2, "key_tuple", "bytea"}}, ExpectedRows: "one; missing rejects"})
			out.Constraints = append(out.Constraints, ExpectedConstraint{r.ID, constraint(r.ID, "bounds"), "check", "0 <= value <= " + r.Max + "; bigint storage, numeric arithmetic"})
		} else {
			out.Constraints = append(out.Constraints, ExpectedConstraint{r.ID, constraint(r.ID, "finite"), "check", "finite nonempty [start,end), UTC microseconds, years 0001..9999"}, ExpectedConstraint{r.ID, constraint(r.ID, "no_overlap"), "exclusion", "GiST tenant C equality, tuple bytea equality, tstzrange overlap; trusted btree_gist"})
		}
	}
	for i, op := range doc.Operations {
		r := by[op.Resource]
		tab := table(schema, r.ID)
		st := Statement{Operation: i, Kind: op.Kind, StorageID: r.ID, Parameters: []Parameter{{1, "tenant", "text"}, {2, "key_tuple", "bytea"}}, ExpectedRows: "one"}
		switch op.Kind {
		case "read_counter":
			st.SQL = "SELECT value FROM " + tab + " WHERE tenant_id=$1 AND key_tuple=$2"
		case "add_counter":
			sum := "value::numeric + $3::bigint::numeric"
			guard := sum + " BETWEEN 0 AND " + r.Max
			st.SQL = "UPDATE " + tab + " SET value=CASE WHEN " + guard + " THEN (" + sum + ")::bigint ELSE value END WHERE tenant_id=$1 AND key_tuple=$2 AND " + guard + " RETURNING value"
			st.Parameters = append(st.Parameters, Parameter{3, "delta", "int64"})
			st.Constraint = constraint(r.ID, "bounds")
		case "read_reservations", "reserve_interval":
			span := "pg_catalog.tstzrange($3::text::timestamptz,$4::text::timestamptz,'[)')"
			st.Parameters = append(st.Parameters, Parameter{3, "start", "instant"}, Parameter{4, "end", "instant"})
			if op.Kind == "read_reservations" {
				st.SQL = "SELECT count(*) FROM " + tab + " WHERE tenant_id=$1 AND key_tuple=$2 AND during OPERATOR(pg_catalog.&&) " + span
				st.ExpectedRows = "one aggregate"
			} else {
				st.SQL = "INSERT INTO " + tab + " (tenant_id,key_tuple,during,request_key,operation_index) VALUES ($1,$2," + span + ",$5,$6)"
				st.Parameters = append(st.Parameters, Parameter{5, "request_key", "id"}, Parameter{6, "operation_index", "int32"})
				st.Constraint = constraint(r.ID, "no_overlap")
			}
		default:
			return nil, fmt.Errorf("unsupported primitive %q", op.Kind)
		}
		out.Statements = append(out.Statements, st)
	}
	b, e := json.Marshal(out)
	if e != nil {
		return nil, e
	}
	return &Plan{program: p, descriptor: d, schema: schema, token: t, explanation: b, digest: catalog.Digest(Protocol, b), statements: out.Statements}, nil
}

type normalizedParameter struct {
	Name  string    `json:"name"`
	Type  expr.Type `json:"type"`
	Value string    `json:"value"`
}
type requestIdentity struct {
	Version    string                `json:"version"`
	PlanDigest string                `json:"plan_digest"`
	Tenant     string                `json:"tenant"`
	Parameters []normalizedParameter `json:"parameters"`
}

// Bound is immutable, bound to this exact plan and complete normalized input.
// The authentication/authorization of tenant remains the caller's obligation.
type Bound struct {
	plan                     *Plan
	tenant, key, fingerprint string
	input                    []byte
	identity                 []byte
}

func (p *Plan) Bind(input []byte, tenant, requestKey string) (*Bound, error) {
	if p == nil || p.program == nil {
		return nil, errors.New("compiled plan required")
	}
	if _, e := expr.Scalar(expr.ID, requestKey); e != nil {
		return nil, fmt.Errorf("request key: %w", e)
	}
	_, di := p.program.Bind(input, tenant)
	if len(di) > 0 {
		return nil, fmt.Errorf("invalid inputs: %v", di)
	}
	// Program.Bind has already rejected duplicate/unknown keys and non-string data.
	var raw map[string]string
	if e := json.Unmarshal(input, &raw); e != nil {
		return nil, e
	}
	identity := requestIdentity{Version: "actionguard.request/v1", PlanDigest: p.Hash(), Tenant: tenant, Parameters: []normalizedParameter{}}
	for _, v := range p.program.IR().Parameters {
		x, e := expr.Scalar(v.Type, raw[v.Name])
		if e != nil {
			return nil, e
		}
		identity.Parameters = append(identity.Parameters, normalizedParameter{v.Name, v.Type, x.Text})
	}
	sort.Slice(identity.Parameters, func(i, j int) bool { return identity.Parameters[i].Name < identity.Parameters[j].Name })
	b, e := json.Marshal(identity)
	if e != nil {
		return nil, e
	}
	return &Bound{p, tenant, requestKey, catalog.Digest(identity.Version, b), append([]byte(nil), input...), append([]byte(nil), b...)}, nil
}
func (b *Bound) Fingerprint() string {
	if b == nil {
		return ""
	}
	return b.fingerprint
}
