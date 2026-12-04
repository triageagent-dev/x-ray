package mcpserver

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/triageagent-dev/x-ray/v2/internal/memfiles"
)

type fakeSink struct {
	written []memfiles.File
	removed []string
	err     error
}

func (f *fakeSink) Write(m memfiles.File) error { f.written = append(f.written, m); return f.err }
func (f *fakeSink) Remove(p, n string) error    { f.removed = append(f.removed, p+"/"+n); return f.err }

func fileDeps(sink MemoryFileSink) (Deps, *fakeMemory) {
	fm := &fakeMemory{}
	return Deps{Memory: fm, MemoryMap: "mem.den", MemoryFiles: &MemoryFiles{Sink: sink}}, fm
}

func TestRememberFile_SavesByProjectAndNameAndWritesTheFile(t *testing.T) {
	sink := &fakeSink{}
	d, fm := fileDeps(sink)
	out, err := rememberFile(context.Background(), d, map[string]any{
		"project": "-Users-den-code-x", "name": "rule-one", "text": "Do the thing.", "description": "why", "type": "feedback"})
	if err != nil {
		t.Fatal(err)
	}
	if fm.label != "mem.den" || fm.note.Key != "-Users-den-code-x/rule-one" || fm.note.TTL >= 0 || fm.note.Attrs["type"] != "feedback" {
		t.Fatalf("note handed to the map: %+v", fm.note)
	}
	if out["file"] != true || len(sink.written) != 1 || sink.written[0].Body != "Do the thing." || sink.written[0].Type != "feedback" {
		t.Fatalf("file: %v %+v", out, sink.written)
	}
}

func TestRememberFile_RefusesWhatCannotBeAFile(t *testing.T) {
	sink := &fakeSink{}
	d, fm := fileDeps(sink)
	ok := map[string]any{"project": "p", "name": "n", "text": "t", "description": "d"}
	for k, v := range map[string]string{"project": "../x", "name": "a/b", "type": "secret", "text": " ", "description": ""} {
		args := map[string]any{}
		for a, b := range ok {
			args[a] = b
		}
		args[k] = v
		if _, err := rememberFile(context.Background(), d, args); err == nil {
			t.Errorf("%s=%q was accepted", k, v)
		}
	}
	if fm.label != "" || len(sink.written) != 0 {
		t.Fatal("a refused save reached the map or the disk")
	}
}

func TestRememberFile_ADiskFailureDoesNotLoseTheMemory(t *testing.T) {
	d, fm := fileDeps(&fakeSink{err: errors.New("read-only file system")})
	out, err := rememberFile(context.Background(), d, map[string]any{"project": "p", "name": "n", "text": "t", "description": "d"})
	if err != nil {
		t.Fatalf("the save must succeed: %v", err)
	}
	if fm.note.Key == "" || !strings.Contains(out["file_error"].(string), "read-only") {
		t.Fatalf("map has it, error is reported: %v", out)
	}
}

func TestRememberFile_NoSinkMeansNoFile(t *testing.T) {
	d, _ := fileDeps(nil)
	out, err := rememberFile(context.Background(), d, map[string]any{"project": "p", "name": "n", "text": "t", "description": "d"})
	if err != nil || out["file"] != nil {
		t.Fatalf("%v %v", out, err)
	}
}

func TestForgetFile_RemovesTheMemoryAndItsFile(t *testing.T) {
	sink := &fakeSink{}
	d, fm := fileDeps(sink)
	if _, err := forgetFile(context.Background(), d, map[string]any{"project": "p", "name": "n"}); err != nil {
		t.Fatal(err)
	}
	if fm.forgot != "p/n" || len(sink.removed) != 1 || sink.removed[0] != "p/n" {
		t.Fatalf("forgot %q removed %v", fm.forgot, sink.removed)
	}
	if _, err := forgetFile(context.Background(), d, map[string]any{"project": "p", "name": "../n"}); err == nil {
		t.Fatal("a path was accepted")
	}
}

func TestRememberOnATenantPath_AFreeNoteStillWorks(t *testing.T) {
	sink := &fakeSink{}
	d, fm := fileDeps(sink)
	// What an agent written for the plain endpoint sends: text, title, attrs, ttl.
	out, err := remember(context.Background(), d, "an event note", "event", map[string]string{"topic": "events"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if fm.label != "mem.den" || fm.note.Key != "" || fm.note.Title != "event" || fm.note.Attrs["topic"] != "events" || len(sink.written) != 0 {
		t.Fatalf("a free note must be a keyed-less note and write no file: %+v %+v", fm.note, sink.written)
	}
	_ = out
	if noteOrMemory(map[string]any{"text": "x"}) != "note" ||
		noteOrMemory(map[string]any{"project": "p", "name": "n"}) != "memory" ||
		noteOrMemory(map[string]any{"project": "p"}) != "" ||
		noteOrMemory(map[string]any{"name": "n"}) != "" {
		t.Fatal("form detection")
	}
}
