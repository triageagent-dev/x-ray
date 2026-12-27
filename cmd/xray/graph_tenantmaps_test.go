package main

// A tenant's own maps (ADR-072) through the real serve-snapshots handler: added
// with `xray graph push`, used by the tenant's agent, and looked for by everybody
// else on every surface.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

const secretMapText = "tangerine-private-handbook"

// push runs `xray graph push` for tenant with a map file holding one section.
func push(t *testing.T, e isoEnv, agent, tenant, name, text string) error {
	t.Helper()
	file := filepath.Join(t.TempDir(), "built.graph.gob.gz")
	s := &engine.Snapshot{Header: engine.SnapshotHeader{Version: engine.SnapshotVersion, Label: "built", Summary: "built: fact book", RepoPath: "/home/someone/private-path"},
		Body: engine.SnapshotBody{Files: map[string]parser.Result{"docs/a.md": {Nodes: []parser.NodeInfo{
			{Kind: "Doc", Name: "a", FilePath: "docs/a.md", Content: "handbook fact"},
			{Kind: "Section", Name: "one", ParentName: "a", FilePath: "docs/a.md", Content: "fact " + text, Body: text}}}}}}
	if err := engine.WriteSnapshot(file, s); err != nil {
		t.Fatal(err)
	}
	t.Setenv(envAuthToken, e.tok[agent])
	return runPush([]string{"-server", e.url, "-tenant", tenant, "-name", name, file})
}

func mapsRequest(t *testing.T, method, u, token string, body io.Reader) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(method, u, body)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestTenantMap_OnlyItsTenantSeesIt(t *testing.T) {
	e := isolationServer(t, true)
	// Sessions opened before the map exists must learn of it, or not, the same way.
	early, _ := isoDial(t, e.url, "/mcp/t/bb", e.tok["b"])
	ws, _, err := websocket.DefaultDialer.Dial(strings.Replace(e.url, "http", "ws", 1)+"/ws", http.Header{"Authorization": {"Bearer " + e.tok["b"]}})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()

	if err := push(t, e, "a", "aa", "handbook", secretMapText); err != nil {
		t.Fatal(err)
	}
	const label = "map.aa/handbook"
	qn := label + "//docs/a.md::a.one"

	// Its owner: by the short name, by the full one, by its qualified name, and
	// by a search that names no map.
	own, _ := isoDial(t, e.url, "/mcp/t/aa", e.tok["a"])
	if !strings.Contains(own.toolsText(), label) {
		t.Error("the tools do not name the owner's map")
	}
	for what, call := range map[string][2]any{
		"short name": {"search_graph_docs", map[string]any{"query": "tangerine", "map": "handbook"}},
		"full name":  {"search_graph_docs", map[string]any{"query": "tangerine", "map": label}},
		"no name":    {"search_graph_docs", map[string]any{"query": "tangerine fact"}},
		"node":       {"get_graph_node", map[string]any{"qualified_name": qn, "qn": qn}},
	} {
		out, isErr := own.call(call[0].(string), call[1].(map[string]any))
		if isErr || !strings.Contains(out, "map.aa/handbook//docs/a.md") {
			t.Errorf("owner, %s: %v %.300s", what, isErr, out)
		}
		if strings.Contains(out, "private-path") {
			t.Errorf("owner, %s: the sender's path is on the server", what)
		}
	}

	// Everybody else, on MCP. A probe that names the map may read the name back in
	// the refusal, never the content.
	late, _ := isoDial(t, e.url, "/mcp/t/bb", e.tok["b"])
	plain, _ := isoDial(t, e.url, "/mcp", e.tok["star"])
	starOnB, _ := isoDial(t, e.url, "/mcp/t/bb", e.tok["star"])
	for who, c := range map[string]*isoClient{"b, early session": early, "b": late, "the plain endpoint": plain, "star on b's path": starOnB} {
		if s := c.toolsText(); strings.Contains(s, "handbook") {
			t.Errorf("%s: the tools name the map", who)
		}
		for _, tool := range []string{"search_graph", "search_graph_docs", "recall", "get_graph_stats"} {
			if out, _ := c.call(tool, map[string]any{"query": "handbook fact"}); strings.Contains(out, "map.aa") || strings.Contains(out, "tangerine") {
				t.Errorf("%s, %s: %.300s", who, tool, out)
			}
			for _, m := range []string{label, "handbook", "MAP.AA/handbook"} {
				if out, _ := c.call(tool, map[string]any{"query": "fact", "map": m}); strings.Contains(out, "tangerine") || strings.Contains(out, "docs/a.md") {
					t.Errorf("%s, %s map=%s: %.300s", who, tool, m, out)
				}
			}
		}
		for _, tool := range []string{"get_graph_node", "get_graph_impact", "get_graph_risk", "forget"} {
			args := map[string]any{"qualified_name": qn, "qn": qn, "qualified_names": []string{qn}}
			if out, _ := c.call(tool, args); strings.Contains(out, "tangerine") {
				t.Errorf("%s, %s: %.300s", who, tool, out)
			}
		}
	}

	// Over HTTP: the UI's reads, and the maps route itself.
	for _, path := range []string{"/projects", "/status", "/graph?project=" + url.QueryEscape(label), "/node?qn=" + url.QueryEscape(qn),
		"/search?q=tangerine&project=" + url.QueryEscape(label), "/search?q=fact"} {
		for _, who := range []string{"none", "b"} {
			if _, out := httpGet(t, e.url, path, e.tok[who]); strings.Contains(strings.ReplaceAll(out, `"`+label+`"`, ""), "private-handbook") || (path == "/projects" || path == "/status") && strings.Contains(out, "handbook") {
				t.Errorf("%s on %s: %.300s", who, path, out)
			}
		}
		if _, out := httpGet(t, e.url, path, e.tok["a"]); !strings.Contains(out, "handbook") {
			t.Errorf("the owner's UI misses its map on %s: %.200s", path, out)
		}
	}
	maps := e.url + "/mcp/t/aa/maps"
	for who, want := range map[string]int{"none": 401, "b": 404, "a": 200, "star": 200} {
		if code, out := mapsRequest(t, "GET", maps, e.tok[who], nil); code != want || (want != 200 && strings.Contains(out, "handbook")) {
			t.Errorf("%s lists aa's maps: %d %s", who, code, out)
		}
	}
	for _, who := range []string{"none", "b"} {
		for _, method := range []string{"PUT", "DELETE"} {
			if code, _ := mapsRequest(t, method, maps+"/handbook", e.tok[who], strings.NewReader("x")); code != 401 && code != 404 {
				t.Errorf("%s %s: %d", who, method, code)
			}
		}
	}
	// A browser session reads the UI and never this route.
	jar, _ := cookiejar.New(nil)
	browser := &http.Client{Jar: jar}
	if resp, err := browser.PostForm(e.url+"/login", url.Values{"token": {e.tok["a"]}}); err != nil {
		t.Fatal(err)
	} else {
		resp.Body.Close()
	}
	req, _ := http.NewRequest("DELETE", maps+"/handbook", nil)
	resp, err := browser.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Errorf("a browser session deleted a map: %d", resp.StatusCode)
	}

	// The same name in another tenant is another map.
	if err := push(t, e, "b", "bb", "handbook", "bravo-book"); err != nil {
		t.Fatal(err)
	}
	late, _ = isoDial(t, e.url, "/mcp/t/bb", e.tok["b"])
	if out, _ := late.call("search_graph_docs", map[string]any{"query": "fact", "map": "handbook"}); !strings.Contains(out, "map.bb/handbook//") || strings.Contains(out, "map.aa") {
		t.Errorf("b's own handbook: %.300s", out)
	}

	// The live feed told b nothing of a's searches.
	_ = ws.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	for {
		_, frame, err := ws.ReadMessage()
		if err != nil {
			break
		}
		if strings.Contains(string(frame), "map.aa") {
			t.Errorf("b's live feed: %s", frame)
		}
	}
}

func TestTenantMap_GoesWithDeleteAndWithItsTenant(t *testing.T) {
	e := isolationServer(t, true)
	for _, name := range []string{"one", "two"} {
		if err := push(t, e, "a", "aa", name, secretMapText); err != nil {
			t.Fatal(err)
		}
	}
	if err := push(t, e, "b", "aa", "three", "x"); err == nil {
		t.Fatal("b added a map to aa")
	}
	t.Setenv(envAuthToken, e.tok["a"])
	if err := runPush([]string{"-server", e.url, "-tenant", "aa", "-name", "one", "-delete"}); err != nil {
		t.Fatal(err)
	}
	_, out := mapsRequest(t, "GET", e.url+"/mcp/t/aa/maps", e.tok["a"], nil)
	if strings.Contains(out, `"one"`) || !strings.Contains(out, `"two"`) {
		t.Fatalf("after deleting one: %s", out)
	}
	admin, _ := isoDial(t, e.url, "/mcp/admin", e.tok["admin"])
	for _, step := range []struct {
		tool string
		args map[string]any
	}{{"tenant_delete", map[string]any{"tenant": "aa", "confirm": "aa"}}, {"tenant_create", map[string]any{"tenant": "aa"}}} {
		if out, isErr := admin.call(step.tool, step.args); isErr {
			t.Fatal(out)
		}
	}
	if code, out := mapsRequest(t, "GET", e.url+"/mcp/t/aa/maps", e.tok["admin"], nil); code != 200 || strings.Contains(out, "two") {
		t.Fatalf("a new tenant got the old one's maps: %d %s", code, out)
	}
	if _, out := httpGet(t, e.url, "/projects", e.tok["admin"]); strings.Contains(out, "map.aa") {
		t.Fatalf("still served: %s", out)
	}
}

func TestTenantMap_UploadLimits(t *testing.T) {
	e := isolationServerAt(t, true, "127.0.0.1:8085", false, "-tenant-maps", "1", "-tenant-map-mb", "2")
	u := e.url + "/mcp/t/aa/maps/"
	// Over 1 MiB, the bound of every other request, and under this route's own.
	files := map[string]parser.Result{}
	blob := make([]byte, 1500)
	for i := range 1200 {
		for j := range blob {
			blob[j] = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ+-"[(i*7919+j*j*31+j*i)%64]
		}
		rel := fmt.Sprintf("%d.md", i)
		files[rel] = parser.Result{Nodes: []parser.NodeInfo{{Kind: "Section", Name: "s", FilePath: rel, Body: string(blob) + fmt.Sprint(i*i)}}}
	}
	var up bytes.Buffer
	if err := engine.EncodeMapUpload(&up, &engine.Snapshot{Body: engine.SnapshotBody{Files: files}}); err != nil {
		t.Fatal(err)
	}
	if code, out := mapsRequest(t, "PUT", u+"big", e.tok["a"], bytes.NewReader(up.Bytes())); code != 200 {
		t.Errorf("%d bytes: %d %s", up.Len(), code, out)
	}
	if code, _ := mapsRequest(t, "PUT", u+"next", e.tok["a"], bytes.NewReader(up.Bytes())); code != 409 {
		t.Errorf("a second map at a limit of one: %d", code)
	}
	if code, _ := mapsRequest(t, "PUT", u+"big", e.tok["a"], bytes.NewReader(append([]byte{0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0}, make([]byte, 3<<20)...))); code != 413 && code != 400 {
		t.Errorf("over the limit: %d", code)
	}
	for _, name := range []string{"Big", "a%2Fb", "..%2Fx", ""} {
		if code, _ := mapsRequest(t, "PUT", u+name, e.tok["a"], bytes.NewReader(up.Bytes())); code == 200 {
			t.Errorf("name %q was taken", name)
		}
	}
	// Any other route keeps the common bound.
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping", "params": map[string]any{"x": strings.Repeat("x", 2<<20)}})
	if code, _ := mapsRequest(t, "POST", e.url+"/mcp/t/aa", e.tok["a"], bytes.NewReader(body)); code == 200 {
		t.Error("a 2 MiB call was read on the MCP endpoint")
	}
}

func TestPush_KeepsTheTokenOffPlainHTTP(t *testing.T) {
	t.Setenv(envAuthToken, "xat_secret")
	err := runPush([]string{"-server", "http://xray.example.com", "-tenant", "aa", "-list"})
	if err == nil || !strings.Contains(err.Error(), "not https") {
		t.Fatalf("%v", err)
	}
}

// A folder needs no embedder on the sender's side.
func TestPush_AFolder(t *testing.T) {
	e := isolationServer(t, false)
	dir := filepath.Join(t.TempDir(), "My-Docs")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# Guide\n\n## Watering\n\nWater the "+secretMapText+" on Mondays.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runPush([]string{"-server", e.url, "-tenant", "aa", dir}); err != nil && strings.Contains(err.Error(), "Tree-sitter") {
		t.Skip(err)
	} else if err != nil {
		t.Fatal(err)
	}
	c, _ := isoDial(t, e.url, "/mcp/t/aa", "")
	if out, isErr := c.call("search_graph_docs", map[string]any{"query": "watering", "map": "my-docs"}); isErr || !strings.Contains(out, "map.aa/my-docs//README.md") {
		t.Fatalf("%v %s", isErr, out)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, out := mapsRequest(t, "GET", e.url+"/mcp/t/aa/maps", "", nil)
		if strings.Contains(out, `"embedding": false`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not embedded: %s", out)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
