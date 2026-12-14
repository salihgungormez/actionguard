package postgres

import (
	"fmt"
	"strings"

	"actionguard.dev/actionguard/catalog"
)

// Statements below are generated only from an admitted immutable descriptor.
// Max is a canonical non-negative int64; every identifier uses the short managed
// grammar. No caller SQL or arbitrary schema mapping enters this generator.
func constraint(id, suffix string) string { return "r_" + id + "_" + suffix }

func resourceDDL(schema string, r catalog.Resource, extensionSchema string) string {
	tab := table(schema, r.ID)
	common := "tenant_id text COLLATE pg_catalog.\"C\" NOT NULL,key_tuple bytea NOT NULL,"
	if r.Kind == "counter" {
		return "CREATE TABLE " + tab + " (" + common + "value bigint NOT NULL,CONSTRAINT " + quote(constraint(r.ID, "pk")) + " PRIMARY KEY(tenant_id,key_tuple),CONSTRAINT " + quote(constraint(r.ID, "bounds")) + " CHECK(value>=0 AND value<=" + r.Max + "))"
	}
	return "CREATE TABLE " + tab + " (" + common + `request_key text COLLATE pg_catalog."C" NOT NULL,operation_index integer NOT NULL CHECK(operation_index>=0),during tstzrange NOT NULL,CONSTRAINT ` + quote(constraint(r.ID, "pk")) + ` PRIMARY KEY(tenant_id,request_key,operation_index),CONSTRAINT ` + quote(constraint(r.ID, "finite")) + ` CHECK(NOT pg_catalog.isempty(during) AND NOT pg_catalog.lower_inf(during) AND NOT pg_catalog.upper_inf(during) AND pg_catalog.isfinite(pg_catalog.lower(during)) AND pg_catalog.isfinite(pg_catalog.upper(during)) AND pg_catalog.lower_inc(during) AND NOT pg_catalog.upper_inc(during) AND pg_catalog.lower(during)>=TIMESTAMPTZ '0001-01-01 00:00:00+00' AND pg_catalog.upper(during)<=TIMESTAMPTZ '9999-12-31 23:59:59.999999+00'),CONSTRAINT ` + quote(constraint(r.ID, "no_overlap")) + ` EXCLUDE USING gist(tenant_id ` + quote(extensionSchema) + `.gist_text_ops WITH =,key_tuple ` + quote(extensionSchema) + `.gist_bytea_ops WITH =,during pg_catalog.range_ops WITH &&))`
}
func controlDDL(schema string) []string {
	q := func(n string) string { return quote(schema) + "." + quote(n) }
	return []string{
		"CREATE TABLE " + q("head") + " (singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),catalog_id text NOT NULL,logical_version text NOT NULL,epoch bigint NOT NULL CHECK(epoch>0),descriptor jsonb NOT NULL,descriptor_digest text NOT NULL,schema_digest text NOT NULL,manifest jsonb NOT NULL,database_identity text NOT NULL,owner_role text NOT NULL,runtime_role text NOT NULL,state text NOT NULL CHECK(state='active'))",
		"CREATE TABLE " + q("generations") + " (epoch bigint PRIMARY KEY,logical_version text NOT NULL UNIQUE,descriptor jsonb NOT NULL,descriptor_digest text NOT NULL,schema_digest text NOT NULL,manifest jsonb NOT NULL)",
		"CREATE TABLE " + q("contracts") + " (name text COLLATE pg_catalog.\"C\" NOT NULL,version text NOT NULL,digest text NOT NULL,source bytea NOT NULL,catalog_version text NOT NULL,PRIMARY KEY(name,version))",
		"CREATE TABLE " + q("requests") + " (tenant_id text COLLATE pg_catalog.\"C\" NOT NULL,request_key text COLLATE pg_catalog.\"C\" NOT NULL,fingerprint text NOT NULL,plan_digest text NOT NULL,request_identity bytea NOT NULL,plan bytea NOT NULL,contract_digest text NOT NULL,catalog_epoch bigint NOT NULL CHECK(catalog_epoch>0),status text NOT NULL CHECK(status IN ('accepted','committed')),PRIMARY KEY(tenant_id,request_key))",
	}
}
func qualified(schema, name string) string { return quote(schema) + "." + quote(name) }

// Structural PostgreSQL catalog snapshot for this exact generated family.
// conbin/indexprs/indpred are PostgreSQL node trees, not SQL text matching.
// Recreating an object changes OIDs and fails closed. The expected snapshot is
// captured only immediately after trusted DDL, grants and independent validation.
// Administrators and extension binaries remain trusted; snapshots cannot detect
// a malicious administrator rewriting both schema and expected metadata.
const manifestSQL = `
SELECT jsonb_build_object(
 'namespace',(SELECT to_jsonb(n) FROM pg_namespace n WHERE n.nspname=$1),
 'relations',COALESCE((SELECT jsonb_agg(jsonb_build_object(
  'oid',c.oid,'name',c.relname,'kind',c.relkind,'owner',c.relowner,
  'acl',c.relacl,'persistence',c.relpersistence,'rls',c.relrowsecurity,'force_rls',c.relforcerowsecurity,
  'options',c.reloptions,'replica_identity',c.relreplident,
  'columns',(SELECT jsonb_agg(jsonb_build_object('number',a.attnum,'name',a.attname,'type',a.atttypid,'typmod',a.atttypmod,'not_null',a.attnotnull,'collation',a.attcollation,'generated',a.attgenerated,'identity',a.attidentity,'dropped',a.attisdropped,'acl',a.attacl,'default',d.adbin::text) ORDER BY a.attnum) FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid=c.oid AND a.attnum>0),
  'constraints',(SELECT jsonb_agg(jsonb_build_object('oid',x.oid,'name',x.conname,'type',x.contype,'validated',x.convalidated,'deferrable',x.condeferrable,'deferred',x.condeferred,'key',x.conkey,'exclusion',x.conexclop,'tree',x.conbin::text,'index',x.conindid) ORDER BY x.conname) FROM pg_constraint x WHERE x.conrelid=c.oid),
  'indexes',(SELECT jsonb_agg(jsonb_build_object('oid',i.indexrelid,'am',ic.relam,'key',i.indkey::text,'class',i.indclass::text,'collation',i.indcollation::text,'option',i.indoption::text,'unique',i.indisunique,'primary',i.indisprimary,'exclusion',i.indisexclusion,'immediate',i.indimmediate,'valid',i.indisvalid,'ready',i.indisready,'live',i.indislive,'expressions',i.indexprs::text,'predicate',i.indpred::text) ORDER BY i.indexrelid) FROM pg_index i JOIN pg_class ic ON ic.oid=i.indexrelid WHERE i.indrelid=c.oid),
  'triggers',(SELECT jsonb_agg(to_jsonb(t) ORDER BY t.oid) FROM pg_trigger t WHERE t.tgrelid=c.oid),
  'rules',(SELECT jsonb_agg(to_jsonb(w) ORDER BY w.oid) FROM pg_rewrite w WHERE w.ev_class=c.oid),
  'inheritance',(SELECT jsonb_agg(to_jsonb(h) ORDER BY h.inhrelid,h.inhparent) FROM pg_inherits h WHERE h.inhrelid=c.oid OR h.inhparent=c.oid)
 ) ORDER BY c.relname) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind NOT IN ('i','I','t')), '[]'::jsonb),
 'extension',(SELECT jsonb_build_object('oid',e.oid,'name',e.extname,'version',e.extversion,'schema',e.extnamespace,'owner',e.extowner,'members',(SELECT jsonb_agg(jsonb_build_object('class',d.classid,'object',d.objid,'sub',d.objsubid) ORDER BY d.classid,d.objid,d.objsubid) FROM pg_depend d WHERE d.refclassid='pg_extension'::regclass AND d.refobjid=e.oid AND d.deptype='e')) FROM pg_extension e WHERE e.extname='btree_gist'),
 'opclasses',(SELECT jsonb_agg(jsonb_build_object('class',to_jsonb(o),'family',to_jsonb(f),'operators',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.oid) FROM pg_amop a WHERE a.amopfamily=o.opcfamily),'functions',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.oid) FROM pg_amproc a WHERE a.amprocfamily=o.opcfamily)) ORDER BY o.oid) FROM pg_opclass o JOIN pg_opfamily f ON f.oid=o.opcfamily WHERE o.opcname IN ('gist_text_ops','gist_bytea_ops','range_ops'))
)`

func grants(schema, owner, runtime string, d *catalog.Descriptor) []string {
	role := quote(runtime)
	q := func(n string) string { return qualified(schema, n) }
	out := []string{"REVOKE ALL ON SCHEMA " + quote(schema) + " FROM PUBLIC", "GRANT USAGE ON SCHEMA " + quote(schema) + " TO " + role}
	for _, s := range []string{"head", "generations", "contracts", "requests"} {
		out = append(out, "REVOKE ALL ON "+q(s)+" FROM PUBLIC")
	}
	out = append(out, "GRANT SELECT,UPDATE ON "+q("head")+" TO "+role, "GRANT SELECT ON "+q("generations")+","+q("contracts")+" TO "+role, "GRANT SELECT,INSERT,UPDATE ON "+q("requests")+" TO "+role)
	for _, r := range d.Definition().Resources {
		tab := table(schema, r.ID)
		priv := "SELECT,UPDATE"
		if r.Kind == "reservations" {
			priv = "SELECT,INSERT"
		}
		out = append(out, "REVOKE ALL ON "+tab+" FROM PUBLIC", "GRANT "+priv+" ON "+tab+" TO "+role)
	}
	return out
}
func checkedNames(schema, runtime string) error {
	if !catalog.Identifier(schema) || !catalog.Identifier(runtime) || strings.HasPrefix(schema, "pg_") {
		return fmt.Errorf("invalid managed namespace or role")
	}
	return nil
}
