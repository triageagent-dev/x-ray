package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"filippo.io/age"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
	"github.com/triageagent-dev/x-ray/v2/internal/mapregistry"
)

var isoFP = engine.EmbedFingerprint{Model: isoModel, Dims: isoDims, MaxInputChars: 8192}

// testRegistry is an OCI registry; writes counts what was sent to it.
func testRegistry(t *testing.T) (host string, writes *atomic.Int32) {
	t.Helper()
	writes = &atomic.Int32{}
	h := registry.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut || r.Method == http.MethodPatch { // a POST only asks for a place to write
			writes.Add(1)
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://"), writes
}

func mapFile(t *testing.T) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "handbook.graph.gob.gz")
	if err := engine.WriteSnapshot(file, &engine.Snapshot{
		Header: engine.SnapshotHeader{Version: engine.SnapshotVersion, Label: "handbook", Summary: "handbook: facts", NoEmbed: true, Nodes: 1},
		Body: engine.SnapshotBody{Files: map[string]parser.Result{"a.md": {Nodes: []parser.NodeInfo{
			{Kind: "Section", Name: "s", FilePath: "a.md", Content: secretMapText, Body: secretMapText}}}}}}); err != nil {
		t.Fatal(err)
	}
	return file
}

// pushTo runs `xray graph push` and returns what it prints.
func pushTo(t *testing.T, args ...string) (out struct {
	Ref                string
	Vectors, Encrypted bool
}, err error) {
	t.Helper()
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	err = runPush(args)
	os.Stdout = old
	w.Close()
	b, _ := io.ReadAll(r)
	if err == nil {
		if jerr := json.Unmarshal(b, &out); jerr != nil {
			t.Fatalf("%v: %s", jerr, b)
		}
	}
	return out, err
}

func pulled(t *testing.T, ref string, id *age.X25519Identity) (*engine.Snapshot, error) {
	t.Helper()
	d, err := name.NewDigest(ref)
	if err != nil {
		t.Fatal(err)
	}
	b, err := mapregistry.Pull(context.Background(), d, 1<<20, authn.DefaultKeychain, nil)
	if err != nil {
		t.Fatal(err)
	}
	return engine.DecodeMapArtifact(bytes.NewReader(b), engine.MapLimits{MaxBytes: 1 << 20, MaxNodes: 100}, isoFP, engine.MapArtifactOptions{Identity: id})
}

func TestPushToARegistry_EmbeddedHereAsTheServerDoes(t *testing.T) {
	e := isolationServer(t, true)
	host, _ := testRegistry(t)
	t.Setenv(envAuthToken, e.tok["a"])
	// The model has another name here; what counts is the vectors it makes.
	out, err := pushTo(t, "-server", e.url, "-tenant", "aa", "-to", host+"/aa/maps", "-embedding-endpoint", fakeEmbeddings(t), "-embedding-model", "called-otherwise", mapFile(t))
	if err != nil {
		t.Fatal(err)
	}
	s, err := pulled(t, out.Ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Vectors || len(s.Body.Cache) != 1 || len(s.Header.SummaryVec) != isoDims {
		t.Fatalf("%+v %+v", out, s)
	}
}

func TestPushToARegistry_AnotherModelStopsBeforeAnythingIsSent(t *testing.T) {
	e := isolationServer(t, true)
	host, writes := testRegistry(t)
	t.Setenv(envAuthToken, e.tok["a"])
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		v := make([]float32, isoDims)
		v[0] = 1
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"embedding": v}}})
	}))
	t.Cleanup(other.Close)
	_, err := pushTo(t, "-server", e.url, "-tenant", "aa", "-to", host+"/aa/maps", "-embedding-endpoint", other.URL, "-embedding-model", isoModel, mapFile(t))
	if err == nil || !strings.Contains(err.Error(), "another model") || writes.Load() != 0 {
		t.Fatalf("%v, %d writes", err, writes.Load())
	}
}

func TestPushToARegistry_WithoutVectorsAndEncrypted(t *testing.T) {
	host, _ := testRegistry(t)
	id, _ := age.GenerateX25519Identity()
	out, err := pushTo(t, "-to", host+"/aa/maps:v1", "-no-embed", "-embedding-endpoint", "http://127.0.0.1:1", "-recipient", id.Recipient().String(), mapFile(t))
	if err != nil {
		t.Fatal(err)
	}
	if out.Vectors || !out.Encrypted {
		t.Errorf("%+v", out)
	}
	if _, err := pulled(t, out.Ref, nil); err == nil {
		t.Error("opened without its key")
	}
	if s, err := pulled(t, out.Ref, id); err != nil || len(s.Body.Cache) != 0 || len(s.Body.Files) != 1 {
		t.Errorf("%+v %v", s, err)
	}
}

// Embedding takes minutes, so a registry that refuses is found out before it.
func TestPushToARegistry_ARegistryThatRefusesStopsBeforeEmbedding(t *testing.T) {
	var embedded atomic.Int32
	emb := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { embedded.Add(1) }))
	closed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/" {
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	t.Cleanup(emb.Close)
	t.Cleanup(closed.Close)
	_, err := pushTo(t, "-to", strings.TrimPrefix(closed.URL, "http://")+"/aa/maps", "-embedding-endpoint", emb.URL, mapFile(t))
	if err == nil || !strings.Contains(err.Error(), "takes no push") || embedded.Load() != 0 {
		t.Fatalf("%v, %d texts embedded", err, embedded.Load())
	}
}

// A map file built before keeps its vectors, but not that of a summary it no longer has.
func TestPushToARegistry_ANewSummaryGetsItsOwnVector(t *testing.T) {
	host, _ := testRegistry(t)
	emb, file := fakeEmbeddings(t), mapFile(t)
	s, err := engine.ReadSnapshot(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.EmbedMap(context.Background(), s, isoFP, hashEmbedder{dims: isoDims}); err != nil {
		t.Fatal(err)
	}
	if err := engine.WriteSnapshot(file, s); err != nil {
		t.Fatal(err)
	}
	args := []string{"-to", host + "/aa/maps", "-embedding-endpoint", emb, "-embedding-model", isoModel, "-embedding-dims", fmt.Sprint(isoDims)}
	out, err := pushTo(t, append(args, "-summary", "gardening questions", file)...)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pulled(t, out.Ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := hashEmbedder{dims: isoDims}.EmbedQuery(context.Background(), "gardening questions")
	if got.Header.Summary != "gardening questions" || fmt.Sprint(got.Header.SummaryVec) != fmt.Sprint(want) {
		t.Fatalf("%q has another text's vector", got.Header.Summary)
	}
}

// What is wrong with the command is said before the map is read, let alone embedded.
func TestPushToARegistry_IsCheckedBeforeTheMapIsRead(t *testing.T) {
	host, _ := testRegistry(t)
	broken := filepath.Join(t.TempDir(), "broken.graph.gob.gz")
	if err := os.WriteFile(broken, []byte("not a map"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := pushTo(t, "-to", host+"/aa/maps", "-recipient", "age1wrong", broken); err == nil || !strings.Contains(err.Error(), "-recipient") {
		t.Errorf("a wrong key: %v", err)
	}
	if _, err := pushTo(t, "-server", "http://127.0.0.1:1", "-tenant", "aa", "-to", host+"/aa/maps", broken); err == nil || !strings.Contains(err.Error(), "cannot reach the server") {
		t.Errorf("a server that is away: %v", err)
	}
}

// Without vectors nothing is compared, so a server whose embedder is down is no hindrance.
func TestPushToARegistry_NoVectorsNeedNoModel(t *testing.T) {
	host, _ := testRegistry(t)
	for references, want := range map[bool]bool{false: true, true: false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, map[string]any{"maps": []any{}, "references": references})
		}))
		t.Cleanup(srv.Close)
		if _, err := pushTo(t, "-server", srv.URL, "-tenant", "aa", "-to", host+"/aa/maps", "-no-embed", mapFile(t)); (err == nil) != want {
			t.Errorf("references %v: %v", references, err)
		}
	}
}

func TestPushTag(t *testing.T) {
	for to, want := range map[string]string{
		"ghcr.io/acme/maps": "ghcr.io/acme/maps:docs", "ghcr.io/acme/maps:v3": "ghcr.io/acme/maps:v3", "localhost:5000/m": "localhost:5000/m:docs",
		"docker.io/acme/maps": "index.docker.io/acme/maps:docs", "localhost/m": "localhost/m:docs", "acme/index.docker.io": "", "maps": "",
		"acme/maps": "", "ghcr.io/acme/maps@sha256:" + strings.Repeat("a", 64): "", "": "", "ghcr.io/Acme": "",
	} {
		if got, err := pushTag(to, "docs"); (err != nil) != (want == "") || (err == nil && got.Name() != want) {
			t.Errorf("%q: %v %v", to, got, err)
		}
	}
}
