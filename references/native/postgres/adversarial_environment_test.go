//go:build postgres

package postgres

import "testing"

func TestPhase2CEnvironment(t *testing.T) {
	h := newHarness(t, "16")
	var version, fsync, full string
	var connections int
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT current_setting('server_version'),current_setting('fsync'),current_setting('full_page_writes'),current_setting('max_connections')::integer").Scan(&version, &fsync, &full, &connections); e != nil {
		t.Fatal(e)
	}
	t.Logf("PostgreSQL=%s fsync=%s full_page_writes=%s max_connections=%d executor_pool=16", version, fsync, full, connections)
	if version != "18.7" && version != "18.7 (Homebrew)" {
		t.Fatalf("AG2C_ENV_BLOCKED: PostgreSQL 18.7 required; observed %s", version)
	}
	if fsync != "on" || full != "on" {
		t.Fatal("AG2C_ENV_BLOCKED: crash-durability campaign requires fsync and full_page_writes on")
	}
	if connections < 24 {
		t.Fatalf("AG2C_ENV_BLOCKED: max_connections=%d cannot supply the declared 16-connection pool and observer/control budget", connections)
	}
}
