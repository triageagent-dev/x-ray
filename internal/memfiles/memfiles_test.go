package memfiles

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func read(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestWrite_ClaudeCodeLayoutAndIndexLine(t *testing.T) {
	dir := t.TempDir()
	w := &Writer{Dir: dir}
	err := w.Write(File{Project: "-Users-den-code-x", Name: "no-co-authored-by", Type: "feedback",
		Description: `Never add a "Co-Authored-By" line`, Title: "No attribution", Body: "Rule.\n\n**Why:** Den said so.\n"})
	if err != nil {
		t.Fatal(err)
	}
	got := read(t, filepath.Join(dir, "-Users-den-code-x", "memory", "no-co-authored-by.md"))
	want := "---\nname: no-co-authored-by\ndescription: \"Never add a \\\"Co-Authored-By\\\" line\"\nmetadata:\n  type: feedback\n---\n\nRule.\n\n**Why:** Den said so.\n"
	if got != want {
		t.Fatalf("file:\n%q\nwant:\n%q", got, want)
	}
	idx := read(t, filepath.Join(dir, "-Users-den-code-x", "memory", "MEMORY.md"))
	if idx != "- [No attribution](no-co-authored-by.md) — Never add a \"Co-Authored-By\" line\n" {
		t.Fatalf("index: %q", idx)
	}
	st, _ := os.Stat(filepath.Join(dir, "-Users-den-code-x", "memory", "no-co-authored-by.md"))
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", st.Mode())
	}
}

func TestIndex_KeepsEveryOtherLineAndOrder(t *testing.T) {
	dir := t.TempDir()
	mem := filepath.Join(dir, "p", "memory")
	os.MkdirAll(mem, 0o755)
	orig := "# Memory index\n\n- [First](a.md) — one\nfree text the user wrote\n- [Second](b.md) — two\n- [Third](c.md) — three\n"
	os.WriteFile(filepath.Join(mem, "MEMORY.md"), []byte(orig), 0o644)
	w := &Writer{Dir: dir}

	// update b in place
	if err := w.Write(File{Project: "p", Name: "b", Type: "project", Description: "two, edited", Body: "x"}); err != nil {
		t.Fatal(err)
	}
	got := read(t, filepath.Join(mem, "MEMORY.md"))
	want := "# Memory index\n\n- [First](a.md) — one\nfree text the user wrote\n- [b](b.md) — two, edited\n- [Third](c.md) — three\n"
	if got != want {
		t.Fatalf("update:\n%q", got)
	}
	// add d at the end
	w.Write(File{Project: "p", Name: "d", Type: "user", Description: "four", Body: "x"})
	if !strings.HasSuffix(read(t, filepath.Join(mem, "MEMORY.md")), "- [Third](c.md) — three\n- [d](d.md) — four\n") {
		t.Fatal("append")
	}
	// remove b: file and line go, nothing else
	if err := w.Remove("p", "b"); err != nil {
		t.Fatal(err)
	}
	got = read(t, filepath.Join(mem, "MEMORY.md"))
	if strings.Contains(got, "b.md") || !strings.Contains(got, "free text the user wrote") || !strings.Contains(got, "- [First](a.md) — one") {
		t.Fatalf("remove:\n%s", got)
	}
	if _, err := os.Stat(filepath.Join(mem, "b.md")); !os.IsNotExist(err) {
		t.Fatal("file not removed")
	}
	if err := w.Remove("p", "b"); err != nil { // already gone
		t.Fatalf("second remove: %v", err)
	}
}

func TestWrite_RefusesAPathThatLeavesTheDirectory(t *testing.T) {
	dir := t.TempDir()
	w := &Writer{Dir: dir}
	for _, bad := range []struct{ project, name string }{
		{"..", "x"}, {"p", ".."}, {"p", "../x"}, {"p/q", "x"}, {"p", "a/b"}, {"/etc", "x"}, {"p", ".hidden"}, {"", "x"}, {"p", ""}, {"p", `a\b`},
	} {
		if err := w.Write(File{Project: bad.project, Name: bad.name, Type: "user", Description: "d", Body: "b"}); err == nil {
			t.Errorf("project %q name %q was accepted", bad.project, bad.name)
		}
		if err := w.Remove(bad.project, bad.name); err == nil {
			t.Errorf("remove of project %q name %q was accepted", bad.project, bad.name)
		}
	}
	if err := w.Write(File{Project: "p", Name: "x", Type: "secret", Description: "d", Body: "b"}); err == nil {
		t.Error("an unknown type was accepted")
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Fatalf("a refused write left %d entries behind", len(entries))
	}
}

func TestWrite_SecondWriteReplacesTheFile(t *testing.T) {
	dir := t.TempDir()
	w := &Writer{Dir: dir}
	for _, body := range []string{"one", "two"} {
		if err := w.Write(File{Project: "p", Name: "n", Type: "user", Description: "d", Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	mem := filepath.Join(dir, "p", "memory")
	if !strings.HasSuffix(read(t, filepath.Join(mem, "n.md")), "\ntwo\n") {
		t.Fatal("not replaced")
	}
	if strings.Count(read(t, filepath.Join(mem, "MEMORY.md")), "(n.md)") != 1 {
		t.Fatal("index line duplicated")
	}
	ents, _ := os.ReadDir(mem)
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), ".xray-") {
			t.Fatalf("temp file left: %s", e.Name())
		}
	}
}

func TestParse_RoundTripsWhatRenderWrites(t *testing.T) {
	f := File{Project: "p", Name: "n", Type: "feedback", Description: `has "quotes" and a \ slash`, Body: "Body line.\n\n**Why:** x"}
	got := Parse(Render(f), "fallback")
	if got.Name != "n" || got.Type != "feedback" || got.Description != f.Description || got.Body != f.Body {
		t.Fatalf("round trip: %+v", got)
	}
}

func TestParse_ClaudeCodesOwnFilesAndPlainOnes(t *testing.T) {
	cc := "---\nname: local-xray\ndescription: \"Local X-Ray upgraded\"\nmetadata:\n  node_type: memory\n  type: project\n  originSessionId: abc\n  modified: 2026-12-01T16:43:36.924Z\n---\n\n2026-12-01: body here.\n\n**Why:** because.\n"
	got := Parse(cc, "x")
	if got.Name != "local-xray" || got.Type != "project" || got.Description != "Local X-Ray upgraded" || !strings.HasPrefix(got.Body, "2026-12-01: body here.") {
		t.Fatalf("cc file: %+v", got)
	}
	plain := Parse("# A heading\n\nJust prose.\n", "plain-note")
	if plain.Name != "plain-note" || plain.Type != "reference" || plain.Description != "A heading" || !strings.Contains(plain.Body, "Just prose.") {
		t.Fatalf("plain file: %+v", plain)
	}
	if h1, h2 := Hash("a"), Hash("a"); h1 != h2 || h1 == Hash("b") {
		t.Fatal("hash")
	}
}

// A memory cannot be named MEMORY in any case: it would overwrite the index
// (audit T7).
func TestWrite_RefusesTheIndexName(t *testing.T) {
	dir := t.TempDir()
	w := &Writer{Dir: dir}
	idx := filepath.Join(dir, "p", "memory", "MEMORY.md")
	if err := w.Write(File{Project: "p", Name: "keep", Type: "project", Body: "b"}); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(idx)
	for _, n := range []string{"MEMORY", "memory", "Memory"} {
		if err := w.Write(File{Project: "p", Name: n, Type: "project", Body: "overwrite"}); err == nil {
			t.Errorf("a memory named %q was written", n)
		}
	}
	if after, _ := os.ReadFile(idx); string(after) != string(before) {
		t.Errorf("the index changed:\n%s", after)
	}
}

// A symlink in the memory directory sends neither a write nor a delete to its
// target (audit T7).
func TestWrite_RefusesSymlinks(t *testing.T) {
	dir, outside := t.TempDir(), t.TempDir()
	w := &Writer{Dir: dir}
	// The project directory is a link out.
	if err := os.Symlink(outside, filepath.Join(dir, "p")); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(File{Project: "p", Name: "x", Type: "project", Body: "b"}); err == nil {
		t.Error("wrote through a linked project directory")
	}
	if ents, _ := os.ReadDir(outside); len(ents) != 0 {
		t.Errorf("files appeared outside the memory directory: %v", ents)
	}
	// The memory file is a link to a file outside.
	target := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	mem := filepath.Join(dir, "q", "memory")
	if err := os.MkdirAll(mem, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(mem, "y.md")); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(File{Project: "q", Name: "y", Type: "project", Body: "b"}); err == nil {
		t.Error("wrote over a linked memory file")
	}
	if err := NoLinks(dir, "q", "memory", "y.md"); err == nil {
		t.Error("NoLinks passed a linked file")
	}
	if b, _ := os.ReadFile(target); string(b) != "keep" {
		t.Errorf("the link's target changed: %q", b)
	}
}

// The handler and the sync of one directory share one Writer, so one lock
// orders their index updates (audit T8).
func TestWriterFor_OnePerDirectory(t *testing.T) {
	d := t.TempDir()
	if WriterFor(d) != WriterFor(d) || WriterFor(d) == WriterFor(t.TempDir()) {
		t.Fatal("WriterFor must return the one Writer of a directory")
	}
}

// An older memory named "memory" (valid on a case-sensitive file system) can
// still be removed: only writing the name is refused (review of audit T7).
func TestRemove_AnOlderMemoryNamedMemory(t *testing.T) {
	dir := t.TempDir()
	mem := filepath.Join(dir, "p", "memory")
	if err := os.MkdirAll(mem, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mem, "memory.md"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	w := &Writer{Dir: dir}
	if err := w.Remove("p", "memory"); err != nil {
		t.Fatalf("remove: %v", err)
	}
}
