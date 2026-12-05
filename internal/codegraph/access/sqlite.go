package access

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"

	_ "modernc.org/sqlite"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
)

// SQLite is a Store in a SQLite file. It may be the file the notes store uses;
// the tables differ. Another process (the admin command) may write to it while
// the server runs, which is what Version is for.
type SQLite struct{ db *sql.DB }

const schema = `
CREATE TABLE IF NOT EXISTS access_meta (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL);
INSERT OR IGNORE INTO access_meta (id, version) VALUES (1, 0);
CREATE TABLE IF NOT EXISTS access_tenants (
	key        TEXT PRIMARY KEY,
	name       TEXT NOT NULL DEFAULT '',
	flush_dir  TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS access_agents (
	name       TEXT PRIMARY KEY,
	hash       TEXT NOT NULL UNIQUE,
	admin      INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS access_grants (
	agent  TEXT NOT NULL,
	tenant TEXT NOT NULL,
	PRIMARY KEY (agent, tenant)
);`

// OpenSQLite opens (creating if needed) the database at path.
func OpenSQLite(path string) (*SQLite, error) {
	if err := engine.PrivateDBFile(path); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("access schema: %w", err)
	}
	// A file made before tokens could expire has the table without the column.
	rows, err := db.Query(`SELECT name FROM pragma_table_info('access_agents')`)
	if err != nil {
		db.Close()
		return nil, err
	}
	has := false
	for rows.Next() {
		var n string
		if rows.Scan(&n) == nil && n == "expires_at" {
			has = true
		}
	}
	rows.Close()
	if !has {
		if _, err := db.Exec(`ALTER TABLE access_agents ADD COLUMN expires_at INTEGER NOT NULL DEFAULT 0`); err != nil {
			db.Close()
			return nil, fmt.Errorf("access schema: %w", err)
		}
	}
	return &SQLite{db: db}, nil
}

func (s *SQLite) Close() error { return s.db.Close() }

func (s *SQLite) Version(ctx context.Context) (int64, error) {
	var v int64
	err := s.db.QueryRowContext(ctx, `SELECT version FROM access_meta WHERE id = 1`).Scan(&v)
	return v, err
}

func (s *SQLite) Tenants(ctx context.Context) ([]Tenant, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT key, name, flush_dir, created_at FROM access_tenants ORDER BY key`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Tenant
	for rows.Next() {
		var t Tenant
		var at int64
		if err := rows.Scan(&t.Key, &t.Name, &t.FlushDir, &at); err != nil {
			return nil, err
		}
		t.CreatedAt = time.Unix(at, 0).UTC()
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *SQLite) PutTenant(ctx context.Context, t Tenant) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO access_tenants (key, name, flush_dir, created_at) VALUES (?, ?, ?, ?)
			 ON CONFLICT(key) DO UPDATE SET name = excluded.name, flush_dir = excluded.flush_dir`,
			t.Key, t.Name, t.FlushDir, createdUnix(t.CreatedAt))
		return err
	})
}

func (s *SQLite) DeleteTenant(ctx context.Context, key string) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM access_grants WHERE tenant = ?`, key); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM access_tenants WHERE key = ?`, key)
		return err
	})
}

func (s *SQLite) Agents(ctx context.Context) ([]Agent, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name, hash, admin, created_at, expires_at FROM access_agents ORDER BY name`)
	if err != nil {
		return nil, err
	}
	var out []Agent
	for rows.Next() {
		var a Agent
		var admin, at, exp int64
		if err := rows.Scan(&a.Name, &a.Hash, &admin, &at, &exp); err != nil {
			rows.Close()
			return nil, err
		}
		a.Admin, a.CreatedAt = admin != 0, time.Unix(at, 0).UTC()
		if exp != 0 {
			a.ExpiresAt = time.Unix(exp, 0).UTC()
		}
		out = append(out, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	grants, err := s.db.QueryContext(ctx, `SELECT agent, tenant FROM access_grants`)
	if err != nil {
		return nil, err
	}
	defer grants.Close()
	by := map[string][]string{}
	for grants.Next() {
		var ag, t string
		if err := grants.Scan(&ag, &t); err != nil {
			return nil, err
		}
		by[ag] = append(by[ag], t)
	}
	for i := range out {
		sort.Strings(by[out[i].Name])
		out[i].Tenants = by[out[i].Name]
	}
	return out, grants.Err()
}

func (s *SQLite) PutAgent(ctx context.Context, a Agent) error {
	return s.write(ctx, func(tx *sql.Tx) error { return putAgentTx(ctx, tx, a) })
}

// UpdateAgent reads the agent and writes it back in one transaction.
func (s *SQLite) UpdateAgent(ctx context.Context, name string, f func(*Agent)) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		var a Agent
		var admin, at, exp int64
		err := tx.QueryRowContext(ctx, `SELECT name, hash, admin, created_at, expires_at FROM access_agents WHERE name = ?`, name).
			Scan(&a.Name, &a.Hash, &admin, &at, &exp)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("no agent %q", name)
		}
		if err != nil {
			return err
		}
		a.Admin, a.CreatedAt = admin != 0, time.Unix(at, 0).UTC()
		if exp != 0 {
			a.ExpiresAt = time.Unix(exp, 0).UTC()
		}
		rows, err := tx.QueryContext(ctx, `SELECT tenant FROM access_grants WHERE agent = ? ORDER BY tenant`, name)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var t string
			if err := rows.Scan(&t); err != nil {
				return err
			}
			a.Tenants = append(a.Tenants, t)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		rows.Close()
		f(&a)
		return putAgentTx(ctx, tx, a)
	})
}

func putAgentTx(ctx context.Context, tx *sql.Tx, a Agent) error {
	admin := 0
	if a.Admin {
		admin = 1
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO access_agents (name, hash, admin, created_at, expires_at) VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT(name) DO UPDATE SET hash = excluded.hash, admin = excluded.admin, expires_at = excluded.expires_at`,
		a.Name, a.Hash, admin, createdUnix(a.CreatedAt), expiresUnix(a.ExpiresAt)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM access_grants WHERE agent = ?`, a.Name); err != nil {
		return err
	}
	for _, t := range a.Tenants {
		if _, err := tx.ExecContext(ctx, `INSERT INTO access_grants (agent, tenant) VALUES (?, ?)`, a.Name, t); err != nil {
			return err
		}
	}
	return nil
}

func (s *SQLite) DeleteAgent(ctx context.Context, name string) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM access_grants WHERE agent = ?`, name); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM access_agents WHERE name = ?`, name)
		return err
	})
}

// write runs f and raises the version in one transaction.
func (s *SQLite) write(ctx context.Context, f func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck // no-op once committed
	if err := f(tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE access_meta SET version = version + 1 WHERE id = 1`); err != nil {
		return err
	}
	return tx.Commit()
}

func createdUnix(t time.Time) int64 {
	if t.IsZero() {
		return time.Now().Unix()
	}
	return t.Unix()
}

func expiresUnix(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}
