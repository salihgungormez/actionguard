package postgres

import (
	"context"
	"database/sql"
	"errors"
	"sort"

	"actionguard.dev/actionguard/catalog"
	"github.com/lib/pq"
)

// Do not bless inherited default privileges when capturing a fresh structural
// manifest. Any unexpected writer or runtime grant option prevents activation.
func (d *DB) initialPrivileges(ctx context.Context, tx *sql.Tx, owner, runtime string, def *catalog.Descriptor) error {
	expected := map[string][]string{"head": {"SELECT", "UPDATE"}, "generations": {"SELECT"}, "contracts": {"SELECT"}, "requests": {"SELECT", "INSERT", "UPDATE"}}
	for _, r := range def.Definition().Resources {
		p := []string{"SELECT", "UPDATE"}
		if r.Kind == "reservations" {
			p = []string{"SELECT", "INSERT"}
		}
		expected["r_"+r.ID] = p
	}
	names := make([]string, 0, len(expected))
	for name := range expected {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		privileges := expected[name]
		var safe bool
		e := tx.QueryRowContext(ctx, `SELECT c.relowner=$3::regrole AND c.relkind='r' AND c.relpersistence='p' AND NOT c.relispartition AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity AND NOT EXISTS(SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid) AND NOT EXISTS(SELECT 1 FROM aclexplode(COALESCE(c.relacl,acldefault('r',c.relowner))) a WHERE a.grantee<>c.relowner AND (a.grantee<>$4::regrole OR a.is_grantable OR NOT(a.privilege_type=ANY($5::text[])))) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2`, d.schema, name, owner, runtime, pq.Array(privileges)).Scan(&safe)
		if e != nil {
			return e
		}
		if !safe {
			return errors.New("unexpected initial relation privileges or features")
		}
	}
	var safe bool
	e := tx.QueryRowContext(ctx, `SELECT n.nspowner=$2::regrole AND NOT EXISTS(SELECT 1 FROM aclexplode(COALESCE(n.nspacl,acldefault('n',n.nspowner))) a WHERE a.grantee<>n.nspowner AND (a.grantee<>$3::regrole OR a.is_grantable OR a.privilege_type<>'USAGE')) FROM pg_namespace n WHERE n.nspname=$1`, d.schema, owner, runtime).Scan(&safe)
	if e != nil {
		return e
	}
	if !safe {
		return errors.New("unexpected initial namespace privileges")
	}
	return nil
}
