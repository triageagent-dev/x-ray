package graph

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// Every note of a notes map is kind Memory: the dump groups each note by the
// type its writer gave it, so the graph page draws typed regions instead of
// one. Kind is unchanged, so a kind filter or a search by kind still finds it.
func TestDump_NamesANoteByItsType(t *testing.T) {
	g := New()
	g.Build(RepoGraph{Repo: "mem.t", Nodes: []parser.NodeInfo{
		{Kind: "Memory", Name: "a", FilePath: "notes", Attrs: map[string]string{"type": "feedback"}},
		{Kind: "Memory", Name: "b", FilePath: "notes", Attrs: map[string]string{"type": "memory", "memory_kind": "pattern"}},
		{Kind: "Memory", Name: "c", FilePath: "notes", Attrs: map[string]string{"type": "voice_chat"}},
		{Kind: "Memory", Name: "d", FilePath: "notes"},
		{Kind: "Memory", Name: "e", FilePath: "notes", Attrs: map[string]string{"type": "memory"}},
		{Kind: "Memory", Name: "g", FilePath: "notes", Attrs: map[string]string{"type": "нотатка"}},
		{Kind: "Memory", Name: "h", FilePath: "notes", Attrs: map[string]string{"type": " _ ", "memory_kind": "  "}},
		{Kind: "Memory", Name: "i", FilePath: "notes", Attrs: map[string]string{"type": "PROJECT"}},
		{Kind: "Doc", Name: "f", FilePath: "f.md", Attrs: map[string]string{"type": "feedback"}},
	}})

	dump := g.Dump()
	got := map[string]DumpNode{}
	for _, n := range dump.Nodes {
		got[n.Title] = n
	}
	want := map[string]string{"a": "Feedback", "b": "Pattern", "c": "Voice chat", "d": "", "e": "", "f": "",
		"g": "Нотатка", "h": "", "i": "Project"}
	for title, group := range want {
		if got[title].Group != group {
			t.Errorf("node %q dumps with group %q, want %q", title, got[title].Group, group)
		}
	}
	for title, n := range got {
		if want := map[bool]string{true: "Doc", false: "Memory"}[title == "f"]; n.Kind != want {
			t.Errorf("node %q dumps as kind %q, want %q", title, n.Kind, want)
		}
	}
	// A node without a group has no "group" key, so a code map's dump is unchanged.
	b, err := json.Marshal(got["f"])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), `"group"`) {
		t.Errorf("a code node's dump carries a group: %s", b)
	}
}
