// One-shot, dedicated local-dev provisioning; never an HTTP runtime migration.
package main

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/postgres"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/lib/pq"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func main() {
	if run() != nil {
		fmt.Fprintln(os.Stderr, "dev provisioning failed; existing schemas are never replaced")
		os.Exit(1)
	}
}
func run() error {
	if os.Getenv("PQGO_DEBUG") == "1" {
		return fmt.Errorf("protocol logging prohibited")
	}
	if os.Getenv("AG_DEV_PROVISION") != "DEDICATED_LOCAL_ONLY" {
		return fmt.Errorf("explicit dev authority required")
	}
	b, e := os.ReadFile(os.Getenv("AG_DEV_OWNER_DSN_FILE"))
	if e != nil {
		return e
	}
	password, e := os.ReadFile(os.Getenv("AG_DEV_RUNTIME_PASSWORD_FILE"))
	if e != nil {
		return e
	}
	dsn := strings.TrimSpace(string(b))
	ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	db, e := sql.Open("postgres", dsn)
	if e != nil {
		return e
	}
	defer db.Close()
	var name string
	if e = db.QueryRowContext(ctx, "SELECT current_database()").Scan(&name); e != nil || name != "actionguard_test" {
		return fmt.Errorf("dedicated database required")
	}
	var exists bool
	if e = db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname='ag_dev')").Scan(&exists); e != nil || exists {
		return fmt.Errorf("fresh dedicated schema required")
	}
	if _, e = db.ExecContext(ctx, "CREATE EXTENSION IF NOT EXISTS btree_gist"); e != nil {
		return e
	}
	if _, e = db.ExecContext(ctx, "CREATE ROLE ag_runtime LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD "+pq.QuoteLiteral(strings.TrimSpace(string(password)))); e != nil {
		return e
	}
	owner, e := postgres.Open(ctx, dsn, "ag_dev")
	if e != nil {
		return e
	}
	defer owner.Close()
	d, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "actionguard_dev", Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}, {Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}})
	if e != nil {
		return e
	}
	if e = owner.Bootstrap(ctx, d, "ag_runtime"); e != nil {
		return e
	}
	if e = owner.SeedCounter(ctx, "credits", "demo", []string{"a"}, 100); e != nil {
		return e
	}
	directory := os.Getenv("AG_DEV_CONTRACT_DIR")
	if directory == "" {
		directory = "contracts"
	}
	plans := map[string]string{}
	for _, name := range []string{"counter", "appointment"} {
		src, e := os.ReadFile(filepath.Join(directory, name+".json"))
		if e != nil {
			return e
		}
		program, e := owner.Register(ctx, src)
		if e != nil {
			return e
		}
		plan, e := owner.Compile(ctx, program)
		if e != nil {
			return e
		}
		plans[name] = plan.Hash()
	}
	return json.NewEncoder(os.Stdout).Encode(plans)
}
