package postgres

import (
	"actionguard.dev/actionguard/internal/strictjson"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/expr"
)

// Bootstrap creates a fresh managed namespace; it never adopts arbitrary tables.
// The migration connection must be the schema owner and able to grant read-only
// pg_control_system access. Runtime must be an already provisioned restricted role.
func (d *DB) Bootstrap(ctx context.Context, def *catalog.Descriptor, runtime string) error {
	if def == nil || def.Digest() == "" {
		return errors.New("validated catalog required")
	}
	c := def.Definition()
	if e := checkedNames(d.schema, runtime); e != nil {
		return e
	}
	if d.schema != "ag_"+c.ID {
		return errors.New("namespace must equal ag_ plus stable catalog ID")
	}
	tx, e := d.begin(ctx)
	if e != nil {
		return e
	}
	defer rollback(tx)
	var owner string
	if e = tx.QueryRowContext(ctx, "SELECT current_user").Scan(&owner); e != nil {
		return e
	}
	if e = roleCheck(ctx, tx, owner, runtime, true); e != nil {
		return e
	}
	var ext string
	var valid bool
	e = tx.QueryRowContext(ctx, `SELECT n.nspname,(SELECT count(*)=2 FROM pg_opclass o JOIN pg_am a ON a.oid=o.opcmethod JOIN pg_depend dep ON dep.classid='pg_opclass'::regclass AND dep.objid=o.oid AND dep.refclassid='pg_extension'::regclass AND dep.refobjid=e.oid AND dep.deptype='e' WHERE o.opcnamespace=n.oid AND a.amname='gist' AND ((o.opcname='gist_text_ops' AND o.opcintype='text'::regtype) OR (o.opcname='gist_bytea_ops' AND o.opcintype='bytea'::regtype))) FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='btree_gist'`).Scan(&ext, &valid)
	if e != nil {
		return fmt.Errorf("btree_gist attestation: %w", e)
	}
	if !valid || !catalog.Identifier(ext) {
		return errors.New("required trusted btree_gist operator classes unavailable")
	}
	if _, e = tx.ExecContext(ctx, "CREATE SCHEMA "+quote(d.schema)); e != nil {
		return e
	}
	for _, q := range controlDDL(d.schema) {
		if _, e = tx.ExecContext(ctx, q); e != nil {
			return e
		}
	}
	for _, r := range c.Resources {
		if _, e = tx.ExecContext(ctx, resourceDDL(d.schema, r, ext)); e != nil {
			return e
		}
	}
	for _, q := range grants(d.schema, owner, runtime, def) {
		if _, e = tx.ExecContext(ctx, q); e != nil {
			return e
		}
	}
	if _, e = tx.ExecContext(ctx, "GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO "+quote(runtime)); e != nil {
		return e
	}
	if e = d.initialPrivileges(ctx, tx, owner, runtime, def); e != nil {
		return e
	}
	id, e := databaseIdentity(ctx, tx)
	if e != nil {
		return e
	}
	m, e := manifest(ctx, tx, d.schema)
	if e != nil {
		return e
	}
	sd := catalog.Digest("actionguard.schema/v1", m)
	_, e = tx.ExecContext(ctx, "INSERT INTO "+qualified(d.schema, "head")+"(singleton,catalog_id,logical_version,epoch,descriptor,descriptor_digest,schema_digest,manifest,database_identity,owner_role,runtime_role,state) VALUES(true,$1,$2,1,$3::text::jsonb,$4,$5,$6::text::jsonb,$7,$8,$9,'active')", c.ID, c.Version, string(def.Canonical()), def.Digest(), sd, string(m), id, owner, runtime)
	if e != nil {
		return e
	}
	if e = d.snapshot(ctx, tx); e != nil {
		return e
	}
	return tx.Commit()
}
func (d *DB) snapshot(ctx context.Context, tx *sql.Tx) error {
	_, e := tx.ExecContext(ctx, "INSERT INTO "+qualified(d.schema, "generations")+"(epoch,logical_version,descriptor,descriptor_digest,schema_digest,manifest) SELECT epoch,logical_version,descriptor,descriptor_digest,schema_digest,manifest FROM "+qualified(d.schema, "head")+" WHERE singleton=true")
	return e
}

// Register retains exact source and forbids reuse of a name/version for another
// digest. It is migration-authority behavior, never an agent-side SQL API.
func (d *DB) Register(ctx context.Context, source []byte) (*compiler.Program, error) {
	p, di := compiler.Compile(source)
	if len(di) > 0 {
		return nil, fmt.Errorf("invalid contract: %v", di)
	}
	tx, e := d.begin(ctx)
	if e != nil {
		return nil, e
	}
	defer rollback(tx)
	h, e := d.fence(ctx, tx, true)
	if e != nil {
		return nil, e
	}
	if e = d.attest(ctx, tx, h, true); e != nil {
		return nil, e
	}
	if e = h.descriptor.Match(p); e != nil {
		return nil, e
	}
	doc := p.IR()
	var prior string
	e = tx.QueryRowContext(ctx, "SELECT digest FROM "+qualified(d.schema, "contracts")+" WHERE name=$1 AND version=$2", doc.Name, doc.Version).Scan(&prior)
	if e == nil {
		if prior != p.Hash() {
			return nil, errors.New("contract release already registered with another digest")
		}
		if e = d.registered(ctx, tx, p); e != nil {
			return nil, e
		}
	} else if errors.Is(e, sql.ErrNoRows) {
		_, e = tx.ExecContext(ctx, "INSERT INTO "+qualified(d.schema, "contracts")+"(name,version,digest,source,catalog_version) VALUES($1,$2,$3,$4,$5)", doc.Name, doc.Version, p.Hash(), source, doc.CatalogVersion)
		if e != nil {
			return nil, e
		}
	} else {
		return nil, e
	}
	if e = tx.Commit(); e != nil {
		return nil, e
	}
	return p, nil
}

// ChangeCatalog is offline transactional evolution, not automatic plan repair.
// An invalid new bound makes PostgreSQL roll back DDL, descriptor and epoch.
func (d *DB) ChangeCatalog(ctx context.Context, expectedEpoch int64, next *catalog.Descriptor) error {
	tx, e := d.begin(ctx)
	if e != nil {
		return e
	}
	defer rollback(tx)
	h, e := d.fence(ctx, tx, true)
	if e != nil {
		return e
	}
	if e = d.attest(ctx, tx, h, true); e != nil {
		return e
	}
	if h.token.Epoch != expectedEpoch || expectedEpoch == math.MaxInt64 {
		return errors.New("catalog epoch mismatch or exhausted")
	}
	if e = h.descriptor.Evolution(next); e != nil {
		return e
	}
	if e = d.validateKeys(ctx, tx, h.descriptor); e != nil {
		return e
	}
	before, after := h.descriptor.Definition(), next.Definition()
	for i, r := range after.Resources {
		if r.Kind == "counter" && r.Max != before.Resources[i].Max {
			q := "ALTER TABLE " + table(d.schema, r.ID) + " DROP CONSTRAINT " + quote(constraint(r.ID, "bounds")) + ", ADD CONSTRAINT " + quote(constraint(r.ID, "bounds")) + " CHECK(value>=0 AND value<=" + r.Max + ")"
			if _, e = tx.ExecContext(ctx, q); e != nil {
				return e
			}
		}
	}
	m, e := manifest(ctx, tx, d.schema)
	if e != nil {
		return e
	}
	sd := catalog.Digest("actionguard.schema/v1", m)
	_, e = tx.ExecContext(ctx, "UPDATE "+qualified(d.schema, "head")+" SET epoch=epoch+1,logical_version=$1,descriptor=$2::text::jsonb,descriptor_digest=$3,schema_digest=$4,manifest=$5::text::jsonb WHERE singleton=true", after.Version, string(next.Canonical()), next.Digest(), sd, string(m))
	if e != nil {
		return e
	}
	if e = d.snapshot(ctx, tx); e != nil {
		return e
	}
	return tx.Commit()
}

// validateKeys checks trusted projection premises before a generation change.
// Native validated CHECK/exclusion constraints establish value/range validity;
// the structural snapshot must already match before this data scan begins.
func (d *DB) validateKeys(ctx context.Context, tx *sql.Tx, def *catalog.Descriptor) error {
	for _, r := range def.Definition().Resources {
		rows, e := tx.QueryContext(ctx, "SELECT tenant_id,key_tuple FROM "+table(d.schema, r.ID))
		if e != nil {
			return e
		}
		for rows.Next() {
			var tenant string
			var key []byte
			if e = rows.Scan(&tenant, &key); e != nil {
				_ = rows.Close()
				return e
			}
			if _, e = expr.Scalar(expr.ID, tenant); e != nil || !catalog.ValidTuple(key, r.KeyArity) {
				_ = rows.Close()
				return errors.New("existing invalid physical resource identity")
			}
		}
		e = rows.Err()
		_ = rows.Close()
		if e != nil {
			return e
		}
	}
	return nil
}

// SeedCounter is privileged initialization only; it does not update existing
// rows, execute a contract, repair state or change invariant domains.
func (d *DB) SeedCounter(ctx context.Context, name, tenant string, keys []string, value int64) error {
	if _, e := expr.Scalar(expr.ID, tenant); e != nil {
		return e
	}
	tx, e := d.begin(ctx)
	if e != nil {
		return e
	}
	defer rollback(tx)
	h, e := d.fence(ctx, tx, true)
	if e != nil {
		return e
	}
	if e = d.attest(ctx, tx, h, true); e != nil {
		return e
	}
	var r catalog.Resource
	for _, v := range h.descriptor.Definition().Resources {
		if v.Name == name {
			r = v
			break
		}
	}
	if r.Kind != "counter" {
		return errors.New("counter resource required")
	}
	max, _ := strconv.ParseInt(r.Max, 10, 64)
	if value < 0 || value > max {
		return errors.New("initial counter outside bounds")
	}
	key, e := catalog.Tuple(keys, r.KeyArity)
	if e != nil {
		return e
	}
	_, e = tx.ExecContext(ctx, "INSERT INTO "+table(d.schema, r.ID)+"(tenant_id,key_tuple,value) VALUES($1,$2,$3)", tenant, key, value)
	if e != nil {
		return e
	}
	return tx.Commit()
}

// DecodeCatalog is a convenience for trusted configuration. New validates and
// freezes values; this does not register or activate the returned descriptor.
func DecodeCatalog(data []byte) (*catalog.Descriptor, error) {
	var x catalog.Definition
	if e := strictjson.Decode(data, &x); e != nil {
		return nil, e
	}
	return catalog.New(x)
}
