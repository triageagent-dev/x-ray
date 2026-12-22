package engine

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"filippo.io/age"
)

// failingRecipient stops the write after the file is opened, as a kill would.
type failingRecipient struct{}

func (failingRecipient) Wrap([]byte) ([]*age.Stanza, error) { return nil, errors.New("stopped") }

func TestWriteSnapshot_AFailedWriteKeepsTheOldFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "m.graph.gob.gz")
	snap := func(label string) *Snapshot {
		return &Snapshot{Header: SnapshotHeader{Version: SnapshotVersion, Label: label}}
	}
	if err := WriteSnapshot(path, snap("old")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeSnapshotTo(path, snap("new"), failingRecipient{}); err == nil {
		t.Fatal("the write should have failed")
	}
	if got, err := ReadSnapshot(path); err != nil || got.Header.Label != "old" {
		t.Fatalf("the old map is gone: %v", err)
	}

	link := filepath.Join(dir, "link.graph.gob.gz")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	old, err := os.Open(path) // a reader of the old file is not disturbed
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if err := WriteSnapshot(link, snap("new")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, old); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadSnapshot(path); err != nil || got.Header.Label != "new" {
		t.Fatalf("a write through a link did not reach its file: %v", err)
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Errorf("mode %v, want the 0600 it had", fi.Mode().Perm())
	}
	if files, _ := os.ReadDir(dir); len(files) != 2 {
		t.Errorf("temporary files left behind: %v", files)
	}
}

// A map saved while it is served stays registered: the swap must not read as a
// removal, which drops the map from every search until it is registered again.
func TestWatchDir_ASavedMapStaysRegistered(t *testing.T) {
	emb := &stubEmbedder{dims: 64}
	src, _ := buildSnapshot(t, "alpha", writeFixtureRepo(t, "alpha"), emb)
	path := filepath.Join(t.TempDir(), "alpha.graph.gob.gz")
	copyFile(t, src, path)
	reg := NewRegistry(emb, EmbedFingerprint{Model: "stub", Dims: 64, MaxInputChars: 8192}, 1, 0, false, testLogger())
	if err := reg.AddSnapshot(path); err != nil {
		t.Fatal(err)
	}
	if err := reg.WatchDir(t.Context(), filepath.Dir(path)); err != nil {
		t.Fatal(err)
	}
	snap, err := ReadSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := WriteSnapshot(path, snap); err != nil {
			t.Fatal(err)
		}
		for end := time.Now().Add(watchDebounce + 200*time.Millisecond); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
			if reg.entry("alpha") == nil {
				t.Fatal("the map was dropped while it was saved")
			}
		}
	}
}
