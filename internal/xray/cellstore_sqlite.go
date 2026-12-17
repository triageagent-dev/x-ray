package xray

// SQLiteCells keeps the memory store's cells in one SQLite database file, the
// local backend of ADR-071 (phase 2). A row is one MemoryCell manifest, as
// ExportCells returns it: the item's fields, its vector in Spec.Embedding and
// the fingerprint annotation of the text the vector was made from. The manifest
// is the source; kind, tenant, stale_after and updated_at are derived from it on
// every write, an index for queries (ADR-071 point 5). The store is read once at
// start (Load) and written after a change (Apply); it never answers a request.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"

	_ "modernc.org/sqlite" // pure-Go driver: no CGO, one static binary

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore"
)

// SQLiteCells is a cell store in one SQLite database file.
type SQLiteCells struct {
	db *sql.DB
}

const cellsSchema = `
CREATE TABLE IF NOT EXISTS cells (
	name        TEXT PRIMARY KEY,
	manifest    TEXT NOT NULL,
	kind        TEXT,
	tenant      TEXT,
	stale_after INTEGER NULL,
	updated_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS cells_tenant ON cells (tenant);
CREATE INDEX IF NOT EXISTS cells_stale_after ON cells (stale_after);`

// OpenSQLiteCells opens (creating if needed) the database at path, private to
// the user (engine.PrivateDBFile). WAL keeps a reader off the writer, and a
// process killed after a commit loses nothing.
func OpenSQLiteCells(path string) (*SQLiteCells, error) {
	if err := engine.PrivateDBFile(path); err != nil {
		return nil, err
	}
	dsn := "file:" + path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // one writer (ADR-071 point 10)
	if _, err := db.Exec(cellsSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlite cells schema: %w", err)
	}
	return &SQLiteCells{db: db}, nil
}

// OpenSQLiteCellsReadOnly opens an existing database at path for reading only,
// for a process that shows a file another process writes (--view-store): it
// creates nothing, sets no journal mode and refuses every write (mode=ro,
// query_only). A file in WAL mode is read with its -wal and -shm files, as the
// writer left them. Apply fails on the result.
func OpenSQLiteCellsReadOnly(path string) (*SQLiteCells, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	dsn := "file:" + path + "?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlite cells %s: %w", path, err)
	}
	return &SQLiteCells{db: db}, nil
}

func (s *SQLiteCells) Close() error { return s.db.Close() }

// Load returns every cell the file holds, ordered by name.
func (s *SQLiteCells) Load(ctx context.Context) ([]mcell.MemoryCell, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name, manifest FROM cells ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []mcell.MemoryCell
	for rows.Next() {
		var name, manifest string
		if err := rows.Scan(&name, &manifest); err != nil {
			return nil, err
		}
		var cell mcell.MemoryCell
		if err := json.Unmarshal([]byte(manifest), &cell); err != nil {
			return nil, fmt.Errorf("sqlite cells: row %s: %w", name, err)
		}
		out = append(out, cell)
	}
	return out, rows.Err()
}

// Apply deletes the named cells, then writes upserts, in one transaction: a
// failure anywhere leaves the file as it was. A cell is keyed by its resource
// name (ExportCells sets it); a cell without one is refused.
func (s *SQLiteCells) Apply(ctx context.Context, upserts []mcell.MemoryCell, deletes []string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck // a no-op after Commit
	for _, name := range deletes {
		if _, err := tx.ExecContext(ctx, `DELETE FROM cells WHERE name = ?`, name); err != nil {
			return fmt.Errorf("sqlite cells: delete %s: %w", name, err)
		}
	}
	for i := range upserts {
		if err := upsertCell(ctx, tx, &upserts[i]); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func upsertCell(ctx context.Context, tx *sql.Tx, cell *mcell.MemoryCell) error {
	if cell.Name == "" {
		return fmt.Errorf("sqlite cells: cell %q has no resource name", cell.Spec.ID)
	}
	manifest, err := json.Marshal(cell)
	if err != nil {
		return fmt.Errorf("sqlite cells: cell %s: %w", cell.Name, err)
	}
	var staleAfter sql.NullInt64
	if cell.Spec.StaleAfter != nil {
		staleAfter = sql.NullInt64{Int64: cell.Spec.StaleAfter.Unix(), Valid: true}
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO cells (name, manifest, kind, tenant, stale_after, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET
			manifest = excluded.manifest, kind = excluded.kind, tenant = excluded.tenant,
			stale_after = excluded.stale_after, updated_at = excluded.updated_at`,
		cell.Name, string(manifest), cell.Spec.Kind, memstore.PartitionFromTags(cell.Spec.Tags),
		staleAfter, cell.Spec.UpdatedAt.Unix())
	if err != nil {
		return fmt.Errorf("sqlite cells: write %s: %w", cell.Name, err)
	}
	return nil
}
