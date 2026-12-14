// Experimental, single-host service. It never bootstraps or migrates a catalog.
package main

import (
	a "actionguard.dev/actionguard/adaptive"
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/experimental-core/core"
	"actionguard.dev/experimental-core/intent"
	"actionguard.dev/experimental-core/transport"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if run() != nil {
		fmt.Fprintln(os.Stderr, "experimental core stopped with error; no automatic replay or rollback claim")
		os.Exit(1)
	}
}
func run() error {
	if e := validateDriverEnvironment(); e != nil {
		return e
	}
	dsn, err := configuredSecret("AG_CORE_DSN")
	if err != nil {
		return err
	}
	token, err := configuredSecret("AG_CORE_TOKEN")
	if err != nil {
		return err
	}
	if e := validateDatabaseTransport(dsn); e != nil {
		return e
	}
	if dsn == "" || token == "" {
		return errors.New("credentials missing")
	}
	required := []string{"AG_CORE_SCHEMA", "AG_CORE_TENANT", "AG_CORE_INTENT_DIR", "AG_CORE_CREDIT_CONTRACT", "AG_CORE_APPOINTMENT_CONTRACT"}
	for _, k := range required {
		if os.Getenv(k) == "" {
			return errors.New("configuration incomplete")
		}
	}
	address := os.Getenv("AG_CORE_LISTEN")
	if address == "" {
		address = "127.0.0.1:8088"
	}
	cert, key := os.Getenv("AG_CORE_TLS_CERT"), os.Getenv("AG_CORE_TLS_KEY")
	development := os.Getenv("AG_CORE_LOOPBACK_DEVELOPMENT") == "true"
	if cert == "" || key == "" {
		host, _, e := net.SplitHostPort(address)
		ip := net.ParseIP(host)
		if e != nil || ip == nil || !ip.IsLoopback() || !development || cert != "" || key != "" {
			return errors.New("TLS or explicit loopback required")
		}
	}
	admission := postgres.AdmissionProtocol(os.Getenv("AG_CORE_ADMISSION"))
	if admission == "" {
		admission = postgres.AdmissionV2
	}
	policy := core.Policy(os.Getenv("AG_CORE_POLICY"))
	if policy == "" {
		policy = core.Direct
	}
	store, e := intent.New(os.Getenv("AG_CORE_INTENT_DIR"), 4096)
	if e != nil {
		return e
	}
	cfg := core.Config{DSN: dsn, Schema: os.Getenv("AG_CORE_SCHEMA"), Admission: admission, Policy: policy, Workers: 4, Capacity: 32, Retry: postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}, Store: store}
	if policy == core.Adaptive {
		cfg.Initial = a.Indexed
	}
	startup, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	h, e := core.Open(startup, cfg)
	if e != nil {
		return e
	}
	shutdownStarted := false
	defer func() {
		if shutdownStarted {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		_ = h.Shutdown(ctx)
	}()
	plans := make([]string, 0, 2)
	labels := map[string]string{}
	for _, name := range []string{"CREDIT", "APPOINTMENT"} {
		src, e := os.ReadFile(os.Getenv("AG_CORE_" + name + "_CONTRACT"))
		if e != nil {
			return e
		}
		digest, e := h.Compile(startup, src)
		if e != nil {
			return e
		}
		plans = append(plans, digest)
		labels[name] = digest
	}
	handler, e := transport.New(h, transport.Options{Credentials: []transport.Credential{{Token: token, Tenant: os.Getenv("AG_CORE_TENANT"), Plans: plans, AllowReconcile: true}}, MaxConcurrent: 32, AllowInsecureLoopback: development})
	if e != nil {
		return e
	}
	server := transport.Server(handler)
	server.Addr = address
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	rawListener, e := net.Listen("tcp", address)
	if e != nil {
		return e
	}
	listener, e := transport.LimitListener(rawListener, 128)
	if e != nil {
		rawListener.Close()
		return e
	}
	defer listener.Close()
	ready := make(chan error, 1)
	go func() {
		if cert != "" {
			ready <- server.ServeTLS(listener, cert, key)
		} else {
			ready <- server.Serve(listener)
		}
	}()
	// Catalog plan identifiers are public metadata; credentials and DSN never print.
	if e = json.NewEncoder(os.Stdout).Encode(map[string]any{"experimental": true, "configured_plans": labels}); e != nil {
		_ = server.Close()
		return e
	}
	select {
	case e = <-ready:
		if errors.Is(e, http.ErrServerClosed) {
			return nil
		}
		return e
	case <-ctx.Done():
		shutdownStarted = true
		shutdown, stop := context.WithTimeout(context.Background(), 35*time.Second)
		defer stop()
		serverErr := server.Shutdown(shutdown)
		engineErr := h.Shutdown(shutdown)
		return errors.Join(serverErr, engineErr)
	}
}
