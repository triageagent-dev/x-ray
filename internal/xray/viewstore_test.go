package xray

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"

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
	vs, res, err := OpenViewStore(ctx, path, mem, nil)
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
	vs, _, err := OpenViewStore(context.Background(), path, NewMemoryStore(), nil)
	require.Error(t, err)
	assert.Nil(t, vs)
	_, statErr := os.Stat(path)
	assert.True(t, os.IsNotExist(statErr), "no file is created")
}

// editCellFile changes the file as its writer would: n1 retitled, n3 added,
// n0 removed, in one commit.
func editCellFile(t *testing.T, src *MemoryStore, w *SQLiteCells) {
	t.Helper()
	ctx := context.Background()
	_, msg := src.Upsert(ctx, "n1", "note", "public", "title 1 edited", "content 1", "", "", "", nil, nil)
	require.Empty(t, msg)
	_, msg = src.Upsert(ctx, "n3", "note", "public", "title 3", "content 3", "", "", "", nil, nil)
	require.Empty(t, msg)
	require.True(t, src.Delete("n0"))
	require.NoError(t, w.Apply(ctx, src.ExportCells(), []string{cellResourceName("n0")}))
}

func TestViewStorePollSyncAppliesTheDifference(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "knowledge.db")
	src, w := writeCellFile(t, path, 3)
	mem := NewMemoryStore()
	vs, _, err := OpenViewStore(ctx, path, mem, nil)
	require.NoError(t, err)
	defer vs.Close()

	res, err := vs.Sync(ctx)
	require.NoError(t, err)
	assert.Equal(t, SyncResult{Loaded: 3}, res, "an unchanged file restores nothing")

	editCellFile(t, src, w)
	res, err = vs.Sync(ctx)
	require.NoError(t, err)
	assert.Equal(t, SyncResult{Loaded: 3, Restored: 2, Removed: 1}, res)
	assert.Nil(t, mem.GetItem("n0"), "a removed cell's item is deleted")
	require.NotNil(t, mem.GetItem("n1"))
	assert.Equal(t, "title 1 edited", mem.GetItem("n1").Title)
	assert.NotNil(t, mem.GetItem("n3"), "a new cell is restored")
	assert.NotNil(t, mem.GetItem("n2"), "an unchanged cell stays")
}

func TestViewStorePollWatchFollowsTheWriterAndTellsClients(t *testing.T) {
	path := filepath.Join(t.TempDir(), "knowledge.db")
	src, w := writeCellFile(t, path, 3)
	mem := NewMemoryStore()
	vs, _, err := OpenViewStore(context.Background(), path, mem, nil)
	require.NoError(t, err)
	defer vs.Close()
	events, stopEvents := mem.hub.Subscribe("")
	defer stopEvents()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	synced := make(chan SyncResult, 8)
	go func() {
		defer close(done)
		vs.Watch(ctx, 10*time.Millisecond, func(res SyncResult, err error) {
			assert.NoError(t, err)
			synced <- res
		})
	}()

	editCellFile(t, src, w)
	select {
	case res := <-synced:
		assert.Equal(t, SyncResult{Loaded: 3, Restored: 2, Removed: 1}, res)
	case <-time.After(5 * time.Second):
		t.Fatal("the watcher did not see the writer's commit")
	}
	assert.Equal(t, "title 1 edited", mem.GetItem("n1").Title)

	var sawUpsert, sawDelete bool
	for !(sawUpsert && sawDelete) {
		select {
		case f := <-events:
			data := string(f.Data)
			sawUpsert = sawUpsert || strings.Contains(data, `"upsert"`) && strings.Contains(data, "n3")
			sawDelete = sawDelete || strings.Contains(data, `"delete"`) && strings.Contains(data, "n0")
		case <-time.After(3 * time.Second):
			t.Fatalf("change events: upsert of n3 %v, delete of n0 %v", sawUpsert, sawDelete)
		}
	}

	select {
	case res := <-synced:
		t.Fatalf("a sync with no commit: %+v", res)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Watch did not return after ctx was done")
	}
}

func TestViewStoreShapeTagsHidesAndTouchRestoresAgain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "knowledge.db")
	writeCellFile(t, path, 3)
	group := map[string]string{"n0": "a", "n1": "a", "n2": "hidden"}
	var mu sync.Mutex
	shape := func(cell *mcell.MemoryCell) bool {
		mu.Lock()
		defer mu.Unlock()
		g := group[cell.Spec.ID]
		cell.Spec.Tags = []string{"grp:" + g}
		return g != "hidden"
	}
	mem := NewMemoryStore()
	vs, res, err := OpenViewStore(context.Background(), path, mem, shape)
	require.NoError(t, err)
	defer vs.Close()
	assert.Equal(t, SyncResult{Loaded: 3, Restored: 2}, res)
	assert.Equal(t, []string{"grp:a"}, mem.GetItem("n0").Tags)
	assert.Nil(t, mem.GetItem("n2"), "a hidden cell is not shown")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	synced := make(chan SyncResult, 8)
	go vs.Watch(ctx, 10*time.Millisecond, func(res SyncResult, err error) {
		assert.NoError(t, err)
		synced <- res
	})

	mu.Lock()
	group["n1"] = "b"
	mu.Unlock()
	vs.Touch(map[string]bool{"n1": true})
	select {
	case res := <-synced:
		assert.Equal(t, SyncResult{Loaded: 3, Restored: 1}, res, "only the touched cell is restored")
	case <-time.After(5 * time.Second):
		t.Fatal("Watch did not sync after Touch")
	}
	assert.Equal(t, []string{"grp:b"}, mem.GetItem("n1").Tags)
	assert.Equal(t, []string{"grp:a"}, mem.GetItem("n0").Tags)
}
