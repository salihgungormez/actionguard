package postgres

import (
	"actionguard.dev/actionguard/internal/strictjson"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"github.com/lib/pq"
)

// DB owns its connection pool. There is no external transaction API or SQL hook.
// Use separate owner and runtime credentials; both are trusted, not agent roles.
type DB struct {
	pool   *sql.DB
	schema string
}

func Open(ctx context.Context, dsn, schema string) (*DB, error) {
	if !catalog.Identifier(schema) || strings.HasPrefix(schema, "pg_") {
		return nil, errors.New("invalid managed namespace")
	}
	cfg, e := pq.NewConfig(dsn)
	if e != nil {
		return nil, errors.New("invalid database configuration")
	}
	return openConfig(ctx, cfg, schema)
}
func openConfig(ctx context.Context, cfg pq.Config, schema string) (*DB, error) {
	if strings.Contains(cfg.Host, ",") {
		return nil, errors.New("multiple database authorities unsupported")
	}
	if cfg.Runtime == nil {
		cfg.Runtime = map[string]string{}
	}
	cfg.Runtime["search_path"] = "pg_catalog,pg_temp"
	cfg.Runtime["timezone"] = "UTC"
	cfg.Runtime["synchronous_commit"] = "on"
	cfg.Runtime["application_name"] = "actionguard-reference"
	cfg.TargetSessionAttrs = pq.TargetSessionAttrsPrimary
	cfg.ConnectTimeout = 5 * time.Second
	c, e := pq.NewConnectorConfig(cfg)
	if e != nil {
		return nil, e
	}
	c.Dialer(boundedDialer{})
	pool := sql.OpenDB(c)
	pool.SetMaxOpenConns(16)
	pool.SetMaxIdleConns(8)
	db := &DB{pool: pool, schema: schema}
	var major int
	e = pool.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::integer/10000").Scan(&major)
	if e != nil {
		_ = pool.Close()
		return nil, e
	}
	if major != 18 {
		_ = pool.Close()
		return nil, errors.New("PostgreSQL major 18 required")
	}
	return db, nil
}
func (d *DB) Close() error {
	if d == nil || d.pool == nil {
		return nil
	}
	return d.pool.Close()
}
func (d *DB) begin(ctx context.Context) (*sql.Tx, error) {
	return d.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
}
func rollback(tx *sql.Tx) {
	if tx != nil {
		_ = tx.Rollback()
	}
}

type head struct {
	token                 Token
	descriptor            *catalog.Descriptor
	manifest              []byte
	owner, runtime, state string
}

func (d *DB) fence(ctx context.Context, tx *sql.Tx, exclusive bool) (*head, error) {
	mode := " FOR SHARE"
	if exclusive {
		mode = " FOR UPDATE"
	}
	h := &head{}
	var raw []byte
	e := tx.QueryRowContext(ctx, "SELECT catalog_id,logical_version,epoch,descriptor,descriptor_digest,schema_digest,manifest,database_identity,owner_role,runtime_role,state FROM "+qualified(d.schema, "head")+" WHERE singleton=true"+mode).Scan(&h.token.CatalogID, &h.token.LogicalVersion, &h.token.Epoch, &raw, &h.token.DescriptorDigest, &h.token.SchemaDigest, &h.manifest, &h.token.DatabaseIdentity, &h.owner, &h.runtime, &h.state)
	if e != nil {
		return nil, e
	}
	h.token.ServerMajor = 18
	var def catalog.Definition
	if e = strictjson.Decode(raw, &def); e != nil {
		return nil, errors.New("invalid authoritative descriptor")
	}
	h.descriptor, e = catalog.New(def)
	if e != nil || h.descriptor.Digest() != h.token.DescriptorDigest || h.state != "active" || h.token.Epoch < 1 || h.token.CatalogID != def.ID || h.token.LogicalVersion != def.Version || d.schema != "ag_"+def.ID {
		return nil, errors.New("catalog descriptor integrity mismatch")
	}
	return h, nil
}
func databaseIdentity(ctx context.Context, tx *sql.Tx) (string, error) {
	var out string
	e := tx.QueryRowContext(ctx, "SELECT system_identifier::text||':'||(SELECT oid::text FROM pg_database WHERE datname=current_database()) FROM pg_catalog.pg_control_system()").Scan(&out)
	return out, e
}
func manifest(ctx context.Context, tx *sql.Tx, schema string) ([]byte, error) {
	var out []byte
	e := tx.QueryRowContext(ctx, manifestSQL, schema).Scan(&out)
	return out, e
}
func roleCheck(ctx context.Context, tx *sql.Tx, owner, runtime string, asOwner bool) error {
	var valid bool
	expected := runtime
	if asOwner {
		expected = owner
	}
	e := tx.QueryRowContext(ctx, `SELECT current_user=$1 AND $2<>$3 AND EXISTS(SELECT 1 FROM pg_roles r WHERE r.rolname=$3 AND NOT r.rolsuper AND NOT r.rolcreatedb AND NOT r.rolcreaterole AND NOT r.rolreplication AND NOT r.rolbypassrls AND NOT EXISTS(SELECT 1 FROM pg_auth_members m WHERE m.member=r.oid))`, expected, owner, runtime).Scan(&valid)
	if e != nil {
		return e
	}
	if !valid {
		return errors.New("owner/runtime role boundary mismatch")
	}
	return nil
}
func (d *DB) attest(ctx context.Context, tx *sql.Tx, h *head, asOwner bool) error {
	if e := roleCheck(ctx, tx, h.owner, h.runtime, asOwner); e != nil {
		return e
	}
	var major int
	var recovery bool
	var zone, sync, iso string
	e := tx.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int/10000,pg_is_in_recovery(),current_setting('TimeZone'),current_setting('synchronous_commit'),current_setting('transaction_isolation')").Scan(&major, &recovery, &zone, &sync, &iso)
	if e != nil {
		return e
	}
	if major != 18 || recovery || zone != "UTC" || sync != "on" || iso != "serializable" {
		return errors.New("database transaction assumptions not established")
	}
	id, e := databaseIdentity(ctx, tx)
	if e != nil {
		return e
	}
	if id != h.token.DatabaseIdentity {
		return errors.New("database identity mismatch")
	}
	current, e := manifest(ctx, tx, d.schema)
	if e != nil {
		return e
	}
	if !bytes.Equal(current, h.manifest) || catalog.Digest("actionguard.schema/v1", current) != h.token.SchemaDigest {
		return errors.New("managed schema structural attestation mismatch")
	}
	return nil
}
func (d *DB) registered(ctx context.Context, tx *sql.Tx, p *compiler.Program) error {
	if p == nil || p.Hash() == "" {
		return errors.New("validated program required")
	}
	doc := p.IR()
	var src []byte
	var digest, version string
	e := tx.QueryRowContext(ctx, "SELECT source,digest,catalog_version FROM "+qualified(d.schema, "contracts")+" WHERE name=$1 AND version=$2", doc.Name, doc.Version).Scan(&src, &digest, &version)
	if e != nil {
		return e
	}
	q, di := compiler.Compile(src)
	if len(di) > 0 || digest != p.Hash() || q.Hash() != p.Hash() || version != doc.CatalogVersion || !bytes.Equal(q.Canonical(), p.Canonical()) {
		return errors.New("registered source identity mismatch")
	}
	return nil
}

// Compile uses only a validated Program matching immutable registered source,
// under the active shared catalog fence and structural schema attestation.
func (d *DB) Compile(ctx context.Context, p *compiler.Program) (*Plan, error) {
	if p == nil || p.Hash() == "" {
		return nil, errors.New("validated program required")
	}
	tx, e := d.begin(ctx)
	if e != nil {
		return nil, e
	}
	defer rollback(tx)
	h, e := d.fence(ctx, tx, false)
	if e != nil {
		return nil, e
	}
	if e = d.attest(ctx, tx, h, false); e != nil {
		return nil, e
	}
	if e = d.registered(ctx, tx, p); e != nil {
		return nil, e
	}
	out, e := lower(p, h.descriptor, d.schema, h.token)
	if e != nil {
		return nil, e
	}
	// Read-only compilation publishes no receipt; an uncertain read-only COMMIT
	// returns an error and never makes the plan executable by bypassing rechecks.
	if e = tx.Commit(); e != nil {
		return nil, fmt.Errorf("compile transaction: %w", e)
	}
	return out, nil
}
