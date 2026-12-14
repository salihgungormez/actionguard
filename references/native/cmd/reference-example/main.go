// reference-example demonstrates both supported templates. It requires separate
// pre-provisioned migration/runtime roles and a dedicated PostgreSQL 18 database.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/postgres"
)

func main() {
	if e := run(); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func run() error {
	sourcePath := flag.String("contract", "examples/valid/counter.json", "contract source path")
	inputs := flag.String("inputs", `{"account":"demo","amount":"1"}`, "full JSON input object")
	request := flag.String("request", "", "required stable intention key; preserve it across retries")
	role := flag.String("runtime-role", "ag_runtime", "pre-provisioned restricted runtime role")
	bootstrap := flag.Bool("bootstrap", false, "create fresh ag_demo schema and initial demo counter")
	flag.Parse()
	if *request == "" {
		return fmt.Errorf("-request is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	owner, e := postgres.Open(ctx, os.Getenv("ACTIONGUARD_ADMIN_DSN"), "ag_demo")
	if e != nil {
		return e
	}
	defer owner.Close()
	if *bootstrap {
		d, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "demo", Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}, {Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}})
		if e != nil {
			return e
		}
		if e = owner.Bootstrap(ctx, d, *role); e != nil {
			return e
		}
		if e = owner.SeedCounter(ctx, "credits", "tenant", []string{"demo"}, 100); e != nil {
			return e
		}
	}
	source, e := os.ReadFile(*sourcePath)
	if e != nil {
		return e
	}
	program, e := owner.Register(ctx, source)
	if e != nil {
		return e
	}
	db, e := postgres.Open(ctx, os.Getenv("ACTIONGUARD_RUNTIME_DSN"), "ag_demo")
	if e != nil {
		return e
	}
	defer db.Close()
	plan, e := db.Compile(ctx, program)
	if e != nil {
		return e
	}
	fmt.Println(string(plan.Explain()))
	bound, e := plan.Bind([]byte(*inputs), "tenant", *request)
	if e != nil {
		return e
	}
	result := db.Execute(ctx, bound, postgres.RetryPolicy{MaxAttempts: 4, Backoff: time.Millisecond})
	b, e := json.Marshal(result)
	if e != nil {
		return e
	}
	fmt.Println(string(b))
	if result.Status != postgres.Committed && result.Status != postgres.Replayed {
		return fmt.Errorf("execution outcome: %s (%s)", result.Status, result.Code)
	}
	return nil
}
