package main

import (
	"context"
	"database/sql"
	"encoding/json"
	_ "github.com/lib/pq"
	"os"
	"time"
)

func main() {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	db, e := sql.Open("postgres", os.Getenv("ACTIONGUARD_TEST_DSN"))
	if e != nil {
		out("BLOCKED", "invalid_connection_config")
		return
	}
	defer db.Close()
	var version int
	var name, sync string
	var gist bool
	e = db.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int,current_database(),current_setting('synchronous_commit'),EXISTS(SELECT 1 FROM pg_extension WHERE extname='btree_gist')").Scan(&version, &name, &sync, &gist)
	if e != nil {
		out("BLOCKED", "database_unavailable")
		return
	}
	if version/10000 != 18 || name != "actionguard_test" || sync != "on" || !gist {
		out("FAIL", "database_assumptions_unsatisfied")
		return
	}
	out("PASS", "postgres18_test_database")
}
func out(status, code string) {
	json.NewEncoder(os.Stdout).Encode(map[string]string{"status": status, "code": code})
	if status != "PASS" {
		os.Exit(2)
	}
}
