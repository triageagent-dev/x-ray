package xray

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeCellFile writes n public notes as cells into a SQLite cell file at
// path, the way pkg/memory's WithStorePath does, and leaves the writer open,
// as a live writer holds it. It returns the source store and the writer.
func writeCellFile(t *testing.T, path string, n int) (*MemoryStore, *SQLiteCells) {
	t.Helper()
	ctx := context.Background()
	src := NewMemoryStore()
	src.SetWriteDedup(false)
	for i := 0; i < n; i++ {
		_, msg := src.Upsert(ctx, fmt.Sprintf("n%d", i), "note", "public", fmt.Sprintf("title %d", i),
			fmt.Sprintf("content %d", i), "", "", "", nil, nil)
		require.Empty(t, msg)
	}
	w, err := OpenSQLiteCells(path)
	require.NoError(t, err)
	t.Cleanup(func() { w.Close() })
	require.NoError(t, w.Apply(ctx, src.ExportCells(), nil))
	return src, w
}

// fileSums hashes the database file and its write-ahead log: the bytes a
// writer owns. The -shm index is shared with readers and may change.
func fileSums(t *testing.T, path string) map[string][sha256.Size]byte {
	t.Helper()
	out := map[string][sha256.Size]byte{}
	for _, p := range []string{path, path + "-wal"} {
		b, err := os.ReadFile(p)
		if os.IsNotExist(err) {
			continue
		}
		require.NoError(t, err)
		out[filepath.Base(p)] = sha256.Sum256(b)
	}
	return out
}

func TestViewStoreRestoresEveryCellAndWritesNothing(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "knowledge.db")
	writeCellFile(t, path, 3)
	before := fileSums(t, path)

	mem := NewMemoryStore()
	vs, res, err := OpenViewStore(ctx, path, mem)
	require.NoError(t, err)
	assert.Equal(t, SyncResult{Loaded: 3, Restored: 3}, res)
	for i := 0; i < 3; i++ {
		it := mem.GetItem(fmt.Sprintf("n%d", i))
		require.NotNil(t, it, "item n%d", i)
		assert.Equal(t, fmt.Sprintf("title %d", i), it.Title)
	}

	assert.Error(t, vs.cells.Apply(ctx, nil, []string{"anything"}), "the view's handle refuses writes")
	require.NoError(t, vs.Close())
	assert.Equal(t, before, fileSums(t, path), "the file and its log are untouched")
}

func TestViewStoreMissingFileCreatesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent.db")
	vs, _, err := OpenViewStore(context.Background(), path, NewMemoryStore())
	require.Error(t, err)
	assert.Nil(t, vs)
	_, statErr := os.Stat(path)
	assert.True(t, os.IsNotExist(statErr), "no file is created")
}
