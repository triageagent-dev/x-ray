package engine

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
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

// What a killed writer left behind goes with the next write. A file written to
// lately may be another process at work, and only map leftovers are ours.
func TestWriteSnapshot_RemovesAbandonedTemporaryFiles(t *testing.T) {
	dir := t.TempDir()
	old := time.Now().Add(-2 * leftoverAge)
	for name, abandoned := range map[string]bool{
		".m.graph.gob.gz.tmp-1":     true,
		".other.graph.gob.gz.tmp-2": true,
		".m.graph.gob.gz.tmp-3":     false,
		"kept.graph.gob.gz":         true,
		".notes.tmp-4":              true,
	} {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if abandoned {
			if err := os.Chtimes(p, old, old); err != nil {
				t.Fatal(err)
			}
		}
	}
	path := filepath.Join(dir, "m.graph.gob.gz")
	if err := WriteSnapshot(path, &Snapshot{Header: SnapshotHeader{Version: SnapshotVersion, Label: "m"}}); err != nil {
		t.Fatal(err)
	}
	files, _ := os.ReadDir(dir)
	var got []string
	for _, f := range files {
		got = append(got, f.Name())
	}
	want := []string{".m.graph.gob.gz.tmp-3", ".notes.tmp-4", "kept.graph.gob.gz", "m.graph.gob.gz"}
	if !slices.Equal(got, want) {
		t.Errorf("files = %v, want %v", got, want)
	}
}
