package main

import (
	"errors"
	"github.com/lib/pq"
	"os"
	"path/filepath"
	"strings"
)

func validateDriverEnvironment() error {
	if os.Getenv("PQGO_DEBUG") == "1" {
		return errors.New("driver protocol logging prohibited")
	}
	return nil
}
func validateDatabaseTransport(dsn string) error {
	c, e := pq.NewConfig(dsn)
	if e != nil {
		return errors.New("invalid database configuration")
	}
	if filepath.IsAbs(c.Host) && !strings.Contains(c.Host, ",") {
		return nil
	}
	if os.Getenv("AG_DEV_TRUSTED_DB_NETWORK") == "DEDICATED_LOCAL_ONLY" && c.Host == "db" {
		return nil
	}
	if c.SSLMode != pq.SSLModeVerifyFull {
		return errors.New("authenticated PostgreSQL TLS required outside trusted local socket/dev network")
	}
	return nil
}
