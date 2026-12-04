package xray

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/client/transport"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// voiceTool returns the named tool of a voice session built over s.
func voiceTool(t *testing.T, s *MemoryStore, enabled []string, name string) (voiceToolDef, bool) {
	t.Helper()
	var ph atomic.Bool
	for _, d := range buildVoiceTools(s, nil, "", "alice", "hash-alice", nil, enabled, nil, 0, zerolog.Nop(), func() []string { return nil }, &ph, &atomic.Bool{}, make(chan struct{})) {
		if d.decl.Name == name {
			return d, true
		}
	}
	return voiceToolDef{}, false
}

func seedSectionChain(s *MemoryStore) {
	seedLinkedItem(s, "doc-1", "stable_fact", "public", "Section 1", "first body", "handbook", "active", []mcell.ThoughtLink{{ToID: "doc-2", Relation: "precedes", Weight: 1}})
	seedLinkedItem(s, "doc-2", "stable_fact", "public", "Section 2", "second body", "handbook", "active", []mcell.ThoughtLink{{ToID: "doc-3", Relation: "precedes", Weight: 1}, {ToID: "secret", Relation: "relates_to", Weight: 1}})
	seedLinkedItem(s, "doc-3", "stable_fact", "public", "Section 3", "third body", "handbook", "active", []mcell.ThoughtLink{{ToID: "doc-4", Relation: "precedes", Weight: 1}})
	seedLinkedItem(s, "doc-4", "stable_fact", "public", "Section 4", "fourth body", "handbook", "active", nil)
	seedLinkedItem(s, "secret", "note", "private", "Private note", "owner only", "hash-bob", "active", nil)
}

func callContext(t *testing.T, s *MemoryStore, args map[string]any) map[string]any {
	t.Helper()
	tool, ok := voiceTool(t, s, nil, "get_memory_context")
	require.True(t, ok, "get_memory_context must be a voice tool")
	out, err := tool.handler(context.Background(), args)
	require.NoError(t, err)
	var res map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &res))
	return res
}

func contextIDs(res map[string]any) []string {
	var ids []string
	for _, r := range res["items"].([]any) {
		ids = append(ids, r.(map[string]any)["id"].(string))
	}
	return ids
}

func TestVoiceMemoryContext_ReturnsAnchorAndLinkedNeighbours(t *testing.T) {
	s := newTestStore()
	seedSectionChain(s)
	res := callContext(t, s, map[string]any{"anchor": "doc-1", "max_depth": float64(1)})
	assert.Equal(t, []string{"doc-1", "doc-2"}, contextIDs(res))
	first := res["items"].([]any)[0].(map[string]any)
	assert.Equal(t, true, first["is_anchor"])
	assert.Equal(t, "first body", first["content"])
}

func TestVoiceMemoryContext_ExcludesPrivateCells(t *testing.T) {
	s := newTestStore()
	seedSectionChain(s)
	assert.NotContains(t, contextIDs(callContext(t, s, map[string]any{"anchor": "doc-2"})), "secret")
	// a private cell is not an anchor either
	assert.Contains(t, callContext(t, s, map[string]any{"anchor": "secret"})["message"], "no cells matched")
}

func TestVoiceMemoryContext_CapsMaxDepth(t *testing.T) {
	s := newTestStore()
	for i := 0; i < 11; i++ {
		var links []mcell.ThoughtLink
		if i < 10 {
			links = []mcell.ThoughtLink{{ToID: "n" + string(rune('a'+i+1)), Relation: "precedes", Weight: 1}}
		}
		seedLinkedItem(s, "n"+string(rune('a'+i)), "stable_fact", "public", "N", "body", "chain", "active", links)
	}
	// 8 hops reach 9 cells (anchor + 8); 3 by default reach 4.
	assert.Len(t, contextIDs(callContext(t, s, map[string]any{"anchor": "na", "max_depth": float64(100)})), 9)
	assert.Len(t, contextIDs(callContext(t, s, map[string]any{"anchor": "na"})), 4)
}

func TestVoiceMemoryContext_GatedByAllowlist(t *testing.T) {
	s := newTestStore()
	_, ok := voiceTool(t, s, []string{"search_memory"}, "get_memory_context")
	assert.False(t, ok, "a tool outside a configured allowlist must stay unavailable")
	_, ok = voiceTool(t, s, []string{"search_memory", "get_memory_context"}, "get_memory_context")
	assert.True(t, ok)
	_, ok = voiceTool(t, s, nil, "get_memory_context")
	assert.True(t, ok, "no allowlist: all read tools are present")
}

func TestVoiceMemoryContext_CapsRowsAndFlagsTheCut(t *testing.T) {
	s := newTestStore()
	// every cell shares the subject, so the subject as anchor makes all of them anchors
	for i := 0; i < voiceContextMaxRows+5; i++ {
		seedLinkedItem(s, fmt.Sprintf("c%02d", i), "stable_fact", "public", "Section", "body", "handbook", "active", nil)
	}
	res := callContext(t, s, map[string]any{"anchor": "handbook"})
	assert.Len(t, contextIDs(res), voiceContextMaxRows)
	assert.Equal(t, float64(voiceContextMaxRows), res["count"])
	assert.Equal(t, true, res["truncated"])
	assert.Equal(t, float64(voiceContextMaxRows+5), res["total"])

	// a result within the cap carries no cut flag
	s2 := newTestStore()
	seedSectionChain(s2)
	small := callContext(t, s2, map[string]any{"anchor": "doc-1", "max_depth": float64(1)})
	assert.NotContains(t, small, "truncated")
}

// The MCP tool shares its row builder with the voice tool; its JSON must stay
// what the previous inline builder produced.
func TestMCPGetMemoryContext_OutputUnchangedByTheSharedRowBuilder(t *testing.T) {
	s := newTestStore()
	seedSectionChain(s)
	anchors, activated := s.Context("doc-1", 3)
	require.NotEmpty(t, activated)

	type oldRow struct {
		ID         string  `json:"id"`
		Kind       string  `json:"kind"`
		Subject    string  `json:"subject,omitempty"`
		Title      string  `json:"title"`
		Content    string  `json:"content"`
		Confidence string  `json:"confidence,omitempty"`
		IsAnchor   bool    `json:"is_anchor,omitempty"`
		Score      float32 `json:"score,omitempty"`
	}
	var old []oldRow
	for _, it := range anchors {
		old = append(old, oldRow{it.ID, it.Kind, it.Subject, it.Title, it.Content, it.Confidence, true, 0})
	}
	for _, a := range activated {
		it := a.Item
		old = append(old, oldRow{it.ID, it.Kind, it.Subject, it.Title, it.Content, it.Confidence, false, a.Score})
	}
	want, _ := json.MarshalIndent(map[string]any{"anchor": "doc-1", "count": len(old), "items": old}, "", "  ")

	ts := httptest.NewServer(NewMCPServer(s, zerolog.Nop(), func() string { return "tok" }, nil, nil, "", nil, 0, 0, 0))
	defer ts.Close()
	ctx := context.Background()
	c, err := client.NewStreamableHttpClient(ts.URL+"/mcp", transport.WithHTTPHeaders(map[string]string{"Authorization": "Bearer tok"}))
	require.NoError(t, err)
	require.NoError(t, c.Start(ctx))
	defer c.Close()
	init := mcp.InitializeRequest{}
	init.Params.ProtocolVersion = mcp.LATEST_PROTOCOL_VERSION
	init.Params.ClientInfo = mcp.Implementation{Name: "t", Version: "1"}
	_, err = c.Initialize(ctx, init)
	require.NoError(t, err)
	var req mcp.CallToolRequest
	req.Params.Name = "get_memory_context"
	req.Params.Arguments = map[string]any{"anchor": "doc-1"}
	res, err := c.CallTool(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, string(want), res.Content[0].(mcp.TextContent).Text)
}
