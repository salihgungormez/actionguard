//go:build agcalibration

package postgres

import (
	"database/sql"
	"database/sql/driver"
	"github.com/lib/pq"
	"time"
)

// CalibrationPool is available only in an explicitly tagged experimental build.
// It preserves the reference runtime configuration and exposes observation, not
// transaction ownership or weaker isolation. Sealed implementation bytes stay intact.
func CalibrationPool(d *DB, dsn string, wrap func(driver.Connector) driver.Connector) (*sql.DB, error) {
	cfg, e := pq.NewConfig(dsn)
	if e != nil {
		return nil, e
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
	var connector driver.Connector = c
	if wrap != nil {
		connector = wrap(c)
	}
	pool := sql.OpenDB(connector)
	pool.SetMaxOpenConns(16)
	pool.SetMaxIdleConns(8)
	if d != nil {
		old := d.pool
		d.pool = pool
		if e = old.Close(); e != nil {
			pool.Close()
			return nil, e
		}
	}
	return pool, nil
}
