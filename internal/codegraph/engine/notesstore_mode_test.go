package engine

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestSQLiteNotes_FilesArePrivate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "x")
	path := filepath.Join(dir, "x.db")
	_ = os.MkdirAll(dir, 0o755)
	_ = os.WriteFile(path, nil, 0o644) // an existing file with wide bits is narrowed
	s, err := OpenSQLiteNotes(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Sync(context.Background(), "m", NotesData{}); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{path, path + "-wal", path + "-shm"} {
		fi, err := os.Stat(p)
		if err != nil {
			continue
		}
		if fi.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s is %v: the database holds every note's text", filepath.Base(p), fi.Mode().Perm())
		}
	}
	fresh := filepath.Join(t.TempDir(), "new", "y.db")
	s2, err := OpenSQLiteNotes(fresh)
	if err != nil {
		t.Fatal(err)
	}
	s2.Close()
	if fi, _ := os.Stat(filepath.Dir(fresh)); fi.Mode().Perm() != 0o700 {
		t.Errorf("a new folder is %v", fi.Mode().Perm())
	}
}
