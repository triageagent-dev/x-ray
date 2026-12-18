package xray

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// ViewStore shows the cells of a SQLite cell file another process writes (the
// file pkg/memory keeps with WithStorePath) in a MemoryStore, without ever
// writing to the file (--view-store). Sync brings the store in line with the
// file: a cell that is new or changed since the last Sync is restored with
// RestoreCell, and the item of a cell that left the file is deleted; both are
// published to connected clients as change events. Items the store holds from
// elsewhere are not touched. A vector RestoreCell had to make again is kept in
// memory only, so with an embedder such a cell is embedded again on every
// start.
//
// Two ViewStores on one MemoryStore share its id space: a cell id held by both
// files shows the one synced last, and leaving either file deletes it.
type ViewStore struct {
	path  string
	cells *SQLiteCells
	mem   *MemoryStore
	shape ViewShape // nil shows cells as they are

	mu   sync.Mutex            // Sync against Touch
	seen map[string]viewedCell // by cell resource name
	// touched is set by Touch: the next Watch tick Syncs whatever the version.
	touched bool
	// version is the file's data_version read just before the last
	// successful Load: a commit after it changes the value Watch sees.
	version int64
}

type viewedCell struct {
	id     string
	digest [sha256.Size]byte
}

// ViewShape changes how a view shows a cell before it is restored: it may set
// the cell's kind, tags or scope, and returning false hides the cell (its item
// is deleted if it was shown). Only the in-memory copy changes, never the file.
type ViewShape func(cell *mcell.MemoryCell) bool

// OpenViewStore opens the cell file at path for reading only and restores
// every cell it holds into mem, through shape when it is not nil. A cell that failed to restore is reported in
// the error; its item is still held for keyword search (RestoreCell). A file
// that cannot be opened or read is an error and nothing is restored.
func OpenViewStore(ctx context.Context, path string, mem *MemoryStore, shape ViewShape) (*ViewStore, SyncResult, error) {
	cells, err := OpenSQLiteCellsReadOnly(path)
	if err != nil {
		return nil, SyncResult{}, fmt.Errorf("view store: %w", err)
	}
	v := &ViewStore{path: path, cells: cells, mem: mem, shape: shape, seen: map[string]viewedCell{}}
	res, err := v.Sync(ctx)
	if errors.Is(err, errViewRead) {
		cells.Close()
		return nil, res, err
	}
	return v, res, err
}

// errViewRead marks a Sync that could not read the file and changed nothing.
var errViewRead = errors.New("read failed")

// SyncResult counts what one Sync did.
type SyncResult struct {
	Loaded   int // cells in the file
	Restored int // cells new or changed since the last Sync, put into the store
	Failed   int // of Restored, cells whose vector could not be made (keyword only)
	Removed  int // items deleted because their cell left the file
}

// Sync reads the whole file and applies the difference from the last Sync to
// the store. A read error leaves the store as it was. A failed restore is
// counted and joined into the error; the cell is not retried until it changes.
func (v *ViewStore) Sync(ctx context.Context) (SyncResult, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	// Read the version before the rows: a commit landing between the two is
	// seen in the rows and again by the next look, never missed.
	version, err := v.cells.DataVersion(ctx)
	if err != nil {
		return SyncResult{}, fmt.Errorf("view store %s: %w: %w", v.path, errViewRead, err)
	}
	loaded, err := v.cells.Load(ctx)
	if err != nil {
		return SyncResult{}, fmt.Errorf("view store %s: %w: %w", v.path, errViewRead, err)
	}
	v.version = version
	v.touched = false
	res := SyncResult{Loaded: len(loaded)}
	var errs []error
	next := make(map[string]viewedCell, len(loaded))
	for i := range loaded {
		cell := &loaded[i]
		if v.shape != nil && !v.shape(cell) {
			continue // hidden: like a cell that left the file
		}
		d, err := cellDigestOf(cell)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		next[cell.Name] = viewedCell{id: cell.Spec.ID, digest: d}
		if prev, ok := v.seen[cell.Name]; ok && prev.digest == d {
			continue
		}
		res.Restored++
		if _, err := v.mem.RestoreCell(ctx, cell); err != nil {
			res.Failed++
			errs = append(errs, err)
		}
		// RestoreCell puts the item without telling clients (memstore.Store.Put
		// fires no change hook); a view follows its file live, so it tells them.
		if it, ok := v.mem.eng.Get(cell.Spec.ID); ok {
			v.mem.publishChange("upsert", &it, "", "")
		}
	}
	for name, prev := range v.seen {
		if _, ok := next[name]; ok {
			continue
		}
		v.mem.Delete(prev.id)
		res.Removed++
	}
	v.seen = next
	return res, errors.Join(errs...)
}

// Touch makes the cells whose ids are in ids restored again, through the
// shape, by the next Watch tick, though the file has not changed: the shape's
// answer for them has. Safe to call while Watch runs.
func (v *ViewStore) Touch(ids map[string]bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for name, c := range v.seen {
		if ids[c.id] {
			delete(v.seen, name)
			v.touched = true
		}
	}
}

// Watch polls the file every interval and Syncs when another process has
// committed to it since the last Sync (SQLiteCells.DataVersion), so the store
// follows the file without a restart. Sync is not called by anyone else while
// Watch runs. Each Sync, and each failed look, is
// reported to report (nil skips). Watch returns when ctx is done.
func (v *ViewStore) Watch(ctx context.Context, every time.Duration, report func(SyncResult, error)) {
	if report == nil {
		report = func(SyncResult, error) {}
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		cur, err := v.cells.DataVersion(ctx)
		if ctx.Err() != nil {
			return // cancelled mid-look: not a failure of the file
		}
		if err != nil {
			report(SyncResult{}, fmt.Errorf("view store %s: %w", v.path, err))
			continue
		}
		v.mu.Lock()
		same := cur == v.version && !v.touched
		v.mu.Unlock()
		if same {
			continue
		}
		res, err := v.Sync(ctx) // a failed read keeps the version: tried again next tick
		if ctx.Err() != nil {
			return // a Sync cut short is redone by the next start
		}
		report(res, err)
	}
}

// Close closes the file. The store keeps the items.
func (v *ViewStore) Close() error { return v.cells.Close() }

func cellDigestOf(cell *mcell.MemoryCell) ([sha256.Size]byte, error) {
	raw, err := json.Marshal(cell)
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("view store: encode cell %s: %w", cell.Name, err)
	}
	return sha256.Sum256(raw), nil
}

// DataVersion is SQLite's data_version of this handle: it changes after
// another connection commits to the file, and costs no read of the rows. A
// value differing from the last one means the file may have changed.
func (s *SQLiteCells) DataVersion(ctx context.Context) (int64, error) {
	var v int64
	err := s.db.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&v)
	return v, err
}
