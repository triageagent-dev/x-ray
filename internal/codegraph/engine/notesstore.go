package engine

// NotesStore keeps the rows of a writable notes map somewhere other than the
// map's .graph.gob.gz file. The served copy is always the in-memory graph;
// the store is read once, when the server starts, and written after a change
// (ADR-071). A change writes only the rows that differ, so a note costs one
// row, not a rewrite of the whole map.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	_ "modernc.org/sqlite" // pure-Go driver: no CGO, one static binary

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// NotesData is what a store holds for one notes map: the per-"file" parse
// results (one note each) and the text→vector cache, the same two pieces a
// snapshot body carries, and which embedder made each vector.
type NotesData struct {
	Files map[string]parser.Result
	Cache map[string][]float32
	// Fingerprints holds, per text of Cache, the EmbedFingerprint.Digest of the
	// embedder that made its vector. A store writes it with the vector and
	// returns it on Load; "" (or no entry) is a vector stored before
	// fingerprints were kept. The registry decides which vectors it uses
	// (registerStoredNotes); a store only keeps the value.
	Fingerprints map[string]string
}

// ErrVectorsLeft is a Sync that stored every note changed here, but not every
// vector a pass embedded for the others. The next pass writes those.
var ErrVectorsLeft = errors.New("vectors of other notes not written")

// NotesStore persists notes maps by label. Sync makes the stored map that of d as
// far as this process knows it: it removes only what it has read or written
// before, since another replica may have stored more.
type NotesStore interface {
	// Labels lists the maps the store holds.
	Labels(ctx context.Context) ([]string, error)
	// Load returns one map's rows, or nil when the store has none for label.
	Load(ctx context.Context, label string) (*NotesData, error)
	// Sync writes the rows of label that differ from d. A store several
	// replicas share writes as is only what this replica changed itself (a
	// note added, edited or removed here); a note whose only change is its
	// vector gets just the vector, and only while the store still holds that
	// note, so a write-back never undoes another replica's change
	// (cellstore.Notes.Sync). SQLite keeps vectors in rows of their own,
	// keyed by text, so a new vector never touches a note there. An error that
	// is ErrVectorsLeft means that every note changed here is stored.
	Sync(ctx context.Context, label string, d NotesData) error
	// Delete removes every row of the map.
	Delete(ctx context.Context, label string) error
	Close() error
}

// SQLiteNotes is a NotesStore in one SQLite database file.
type SQLiteNotes struct {
	db *sql.DB

	mu    sync.Mutex
	known map[string]*notesKnown // what the database holds, per label, so Sync can diff without reading it back
}

type notesKnown struct {
	rels map[string]string // rel → hash of its stored result
	vecs map[string]string // key of each stored vector → its fingerprint
}

const notesSchema = `
CREATE TABLE IF NOT EXISTS notes (
	label      TEXT NOT NULL,
	rel        TEXT NOT NULL,
	hash       TEXT NOT NULL,
	result     BLOB NOT NULL,
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (label, rel)
);
CREATE TABLE IF NOT EXISTS vecs (
	label TEXT NOT NULL,
	key   TEXT NOT NULL,
	text  TEXT NOT NULL,
	vec   BLOB NOT NULL,
	fp    TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (label, key)
);
CREATE TABLE IF NOT EXISTS tenant_maps (
	label      TEXT PRIMARY KEY,
	snapshot   BLOB NOT NULL,
	updated_at INTEGER NOT NULL
);`

// OpenSQLiteNotes opens (creating if needed) the database at path. WAL keeps
// readers off the writer and a process killed after a commit loses nothing.
func OpenSQLiteNotes(path string) (*SQLiteNotes, error) {
	if err := PrivateDBFile(path); err != nil {
		return nil, err
	}
	dsn := "file:" + path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // one writer; the registry serialises its own writes anyway
	if _, err := db.Exec(notesSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlite notes schema: %w", err)
	}
	if err := addVecFingerprints(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlite notes schema: %w", err)
	}
	return &SQLiteNotes{db: db, known: map[string]*notesKnown{}}, nil
}

// addVecFingerprints gives a database written before vectors carried their
// fingerprint the vecs.fp column. Its vectors read back with none, so the
// registry embeds their notes again once and writes the fingerprint then.
func addVecFingerprints(db *sql.DB) error {
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('vecs') WHERE name = 'fp'`).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	_, err := db.Exec(`ALTER TABLE vecs ADD COLUMN fp TEXT NOT NULL DEFAULT ''`)
	return err
}

func (s *SQLiteNotes) Close() error { return s.db.Close() }

// PrivateDBFile makes the database's folder (0700) and the file itself (0600)
// private to the user before SQLite opens it; SQLite gives the -wal and -shm
// files the database file's mode. The database holds every note's text, so an
// existing file with wider bits is narrowed too.
func PrivateDBFile(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	f.Close()
	for _, p := range []string{path, path + "-wal", path + "-shm"} {
		if err := os.Chmod(p, 0o600); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func (s *SQLiteNotes) Labels(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT label FROM notes UNION SELECT DISTINCT label FROM vecs`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var l string
		if err := rows.Scan(&l); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	sort.Strings(out)
	return out, rows.Err()
}

func (s *SQLiteNotes) Load(ctx context.Context, label string) (*NotesData, error) {
	d := &NotesData{Files: map[string]parser.Result{}, Cache: map[string][]float32{}, Fingerprints: map[string]string{}}
	k := &notesKnown{rels: map[string]string{}, vecs: map[string]string{}}

	rows, err := s.db.QueryContext(ctx, `SELECT rel, hash, result FROM notes WHERE label = ?`, label)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var rel, hash string
		var blob []byte
		if err := rows.Scan(&rel, &hash, &blob); err != nil {
			rows.Close()
			return nil, err
		}
		var res parser.Result
		if err := json.Unmarshal(blob, &res); err != nil {
			rows.Close()
			return nil, fmt.Errorf("note %s/%s: %w", label, rel, err)
		}
		d.Files[rel] = res
		k.rels[rel] = hash
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	vrows, err := s.db.QueryContext(ctx, `SELECT key, text, vec, fp FROM vecs WHERE label = ?`, label)
	if err != nil {
		return nil, err
	}
	defer vrows.Close()
	for vrows.Next() {
		var key, text, fp string
		var blob []byte
		if err := vrows.Scan(&key, &text, &blob, &fp); err != nil {
			return nil, err
		}
		d.Cache[text] = decodeVec(blob)
		d.Fingerprints[text] = fp
		k.vecs[key] = fp
	}
	if err := vrows.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.known[label] = k
	s.mu.Unlock()
	if len(d.Files) == 0 && len(d.Cache) == 0 {
		return nil, nil
	}
	return d, nil
}

func (s *SQLiteNotes) Sync(ctx context.Context, label string, d NotesData) error {
	s.mu.Lock()
	k := s.known[label]
	s.mu.Unlock()
	if k == nil { // never loaded: what is stored is not this process's to remove
		k = &notesKnown{}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck // a committed tx makes this a no-op

	nextRels := make(map[string]string, len(d.Files))
	now := nowUnix()
	for rel, res := range d.Files {
		blob, err := json.Marshal(res)
		if err != nil {
			return fmt.Errorf("note %s/%s: %w", label, rel, err)
		}
		h := sum(blob)
		nextRels[rel] = h
		if k.rels[rel] == h {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO notes (label, rel, hash, result, updated_at) VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT(label, rel) DO UPDATE SET hash = excluded.hash, result = excluded.result, updated_at = excluded.updated_at`,
			label, rel, h, blob, now); err != nil {
			return err
		}
	}
	for rel := range k.rels {
		if _, ok := nextRels[rel]; !ok {
			if _, err := tx.ExecContext(ctx, `DELETE FROM notes WHERE label = ? AND rel = ?`, label, rel); err != nil {
				return err
			}
		}
	}

	nextVecs := make(map[string]string, len(d.Cache))
	for text, vec := range d.Cache {
		key, fp := sum([]byte(text)), d.Fingerprints[text]
		nextVecs[key] = fp
		if held, ok := k.vecs[key]; ok && held == fp {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT OR REPLACE INTO vecs (label, key, text, vec, fp) VALUES (?, ?, ?, ?, ?)`,
			label, key, text, encodeVec(vec), fp); err != nil {
			return err
		}
	}
	for key := range k.vecs {
		if _, ok := nextVecs[key]; !ok {
			if _, err := tx.ExecContext(ctx, `DELETE FROM vecs WHERE label = ? AND key = ?`, label, key); err != nil {
				return err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.mu.Lock()
	s.known[label] = &notesKnown{rels: nextRels, vecs: nextVecs}
	s.mu.Unlock()
	return nil
}

func nowUnix() int64 { return time.Now().Unix() }

func (s *SQLiteNotes) Delete(ctx context.Context, label string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck // no-op once committed
	if _, err := tx.ExecContext(ctx, `DELETE FROM notes WHERE label = ?`, label); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM vecs WHERE label = ?`, label); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.known, label)
	s.mu.Unlock()
	return nil
}

// maxSQLiteMap is far below SQLite's own limit for one value (1 GB).
const maxSQLiteMap = 256 << 20

// MaxMapBytes implements MapStore.
func (s *SQLiteNotes) MaxMapBytes() int { return maxSQLiteMap }

// Maps implements MapStore.
func (s *SQLiteNotes) Maps(ctx context.Context) ([]StoredMap, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT label, length(snapshot), updated_at FROM tenant_maps ORDER BY label`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StoredMap
	for rows.Next() {
		var m StoredMap
		var at int64
		if err := rows.Scan(&m.Label, &m.Bytes, &at); err != nil {
			return nil, err
		}
		m.UpdatedAt = time.Unix(at, 0)
		out = append(out, m)
	}
	return out, rows.Err()
}

// LoadMap implements MapStore.
func (s *SQLiteNotes) LoadMap(ctx context.Context, label string) ([]byte, error) {
	var b []byte
	err := s.db.QueryRowContext(ctx, `SELECT snapshot FROM tenant_maps WHERE label = ?`, label).Scan(&b)
	return b, err
}

// PutMap implements MapStore.
func (s *SQLiteNotes) PutMap(ctx context.Context, label string, snapshot []byte) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO tenant_maps (label, snapshot, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(label) DO UPDATE SET snapshot = excluded.snapshot, updated_at = excluded.updated_at`, label, snapshot, nowUnix())
	return err
}

// DeleteMap implements MapStore.
func (s *SQLiteNotes) DeleteMap(ctx context.Context, label string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM tenant_maps WHERE label = ?`, label)
	return err
}

func sum(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func encodeVec(v []float32) []byte {
	b := make([]byte, 4*len(v))
	for i, f := range v {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(f))
	}
	return b
}

func decodeVec(b []byte) []float32 {
	v := make([]float32, len(b)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	return v
}
