package xray

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// ViewStore shows the cells of a SQLite cell file another process writes (the
// file pkg/memory keeps with WithStorePath) in a MemoryStore, without ever
// writing to the file (--view-store). Sync brings the store in line with the
// file: a cell that is new or changed since the last Sync is restored with
// RestoreCell, and the item of a cell that left the file is deleted. Items the
// store holds from elsewhere are not touched. A vector RestoreCell had to make
// again is kept in memory only, so with an embedder such a cell is embedded
// again on every start.
//
// Two ViewStores on one MemoryStore share its id space: a cell id held by both
// files shows the one synced last, and leaving either file deletes it.
type ViewStore struct {
	path  string
	cells *SQLiteCells
	mem   *MemoryStore
	seen  map[string]viewedCell // by cell resource name
}

type viewedCell struct {
	id     string
	digest [sha256.Size]byte
}

// OpenViewStore opens the cell file at path for reading only and restores
// every cell it holds into mem. A cell that failed to restore is reported in
// the error; its item is still held for keyword search (RestoreCell). A file
// that cannot be opened or read is an error and nothing is restored.
func OpenViewStore(ctx context.Context, path string, mem *MemoryStore) (*ViewStore, SyncResult, error) {
	cells, err := OpenSQLiteCellsReadOnly(path)
	if err != nil {
		return nil, SyncResult{}, fmt.Errorf("view store: %w", err)
	}
	v := &ViewStore{path: path, cells: cells, mem: mem, seen: map[string]viewedCell{}}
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
	loaded, err := v.cells.Load(ctx)
	if err != nil {
		return SyncResult{}, fmt.Errorf("view store %s: %w: %w", v.path, errViewRead, err)
	}
	res := SyncResult{Loaded: len(loaded)}
	var errs []error
	next := make(map[string]viewedCell, len(loaded))
	for i := range loaded {
		cell := &loaded[i]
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

// Close closes the file. The store keeps the items.
func (v *ViewStore) Close() error { return v.cells.Close() }

func cellDigestOf(cell *mcell.MemoryCell) ([sha256.Size]byte, error) {
	raw, err := json.Marshal(cell)
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("view store: encode cell %s: %w", cell.Name, err)
	}
	return sha256.Sum256(raw), nil
}
