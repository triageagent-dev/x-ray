package engine

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

var (
	roomy  = MapLimits{MaxMaps: 3, MaxBytes: 1 << 20, MaxNodes: 1000}
	always = func() bool { return true }
)

// docMap is an upload of one section per text.
func docMap(t *testing.T, texts ...string) *bytes.Buffer {
	t.Helper()
	files := map[string]parser.Result{}
	for i, text := range texts {
		rel := fmt.Sprintf("docs/%d.md", i)
		files[rel] = parser.Result{Nodes: []parser.NodeInfo{{Kind: "Section", Name: fmt.Sprintf("s%d", i), FilePath: rel, Content: text, Body: text}}}
	}
	var b bytes.Buffer
	if err := EncodeMapUpload(&b, &Snapshot{Header: SnapshotHeader{Label: "mine", RepoPath: "/Users/someone/secret-path", Summary: "mine: handbook of a project"}, Body: SnapshotBody{Files: files}}); err != nil {
		t.Fatal(err)
	}
	return &b
}

// countEmbedder counts the texts it embeds, and fails or hangs on request.
type countEmbedder struct {
	*stubEmbedder
	texts, queries  []string
	down, batchDown bool // every call fails; only the nodes' calls fail
	hang            bool // a query answers only when its context ends
}

func (c *countEmbedder) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	c.queries = append(c.queries, text)
	if c.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if c.down {
		return nil, errors.New("embedder is down")
	}
	return c.stubEmbedder.EmbedQuery(ctx, text)
}

func (c *countEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if c.down || c.batchDown {
		return nil, errors.New("embedder is down")
	}
	c.texts = append(c.texts, texts...)
	return c.stubEmbedder.EmbedBatch(ctx, texts)
}

func ownedRegistry(t *testing.T, db, model string) (*Registry, *countEmbedder) {
	t.Helper()
	emb := &countEmbedder{stubEmbedder: &stubEmbedder{dims: 32}}
	r := NewRegistry(emb, EmbedFingerprint{Model: model, Dims: 32, MaxInputChars: 8192}, 1, 0, false, zerolog.Nop())
	st, err := OpenSQLiteNotes(db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	r.SetNotesStore(st)
	if err := r.LoadOwnedMaps(context.Background()); err != nil {
		t.Fatal(err)
	}
	return r, emb
}

func hits(t *testing.T, r *Registry, label, q string) []string {
	t.Helper()
	res, err := r.Resolve(context.Background(), label, "")
	if err != nil {
		t.Fatal(err)
	}
	hs, err := res[0].Index.Search(context.Background(), q, nil, "", index.Select{}, 5)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, h := range hs {
		out = append(out, h.QN)
	}
	return out
}

func TestLabelTenant(t *testing.T) {
	for label, want := range map[string]string{
		"mem.acme": "acme", "map.acme/docs": "acme", "map.a.b/c": "a.b", "MAP.Acme/docs": "acme", " Mem.acme": "acme",
		"triage": "", "map.acme": "", "mapped/x": "", "docs/map.acme/x": "",
	} {
		got, owned := LabelTenant(label)
		if got != want || owned != (want != "") {
			t.Errorf("LabelTenant(%q) = %q, %v; want %q", label, got, owned, want)
		}
		if vis := TenantVisibility("acme")(label); vis != (want == "" || want == "acme") {
			t.Errorf("acme sees %q: %v", label, vis)
		}
		if vis := TenantVisibility("")(label); vis != (want == "") {
			t.Errorf("a caller with no tenant sees %q: %v", label, vis)
		}
	}
}

func TestOwnedMap_FoundAtOnceEmbeddedInTheBackgroundKeptOverARestart(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	r, emb := ownedRegistry(t, db, "m")
	m, err := r.PutOwnedMap(ctx, "acme", "docs", docMap(t, "zebra crossing rules", "quartz mining"), roomy, always)
	if err != nil {
		t.Fatal(err)
	}
	if m.Label != "map.acme/docs" || m.Nodes == 0 || len(emb.texts) != 0 || len(emb.queries) != 1 {
		t.Fatalf("put: %+v, embedded in the request: %v and %v, want its summary alone", m, emb.texts, emb.queries)
	}
	if got := hits(t, r, "map.acme/docs", "zebra"); len(got) == 0 || got[0] != "map.acme/docs//docs/0.md::s0" {
		t.Fatalf("not found by its words before it is embedded: %v", got)
	}
	if res, err := r.Resolve(ctx, "", "zebra crossing"); err != nil || len(res) != 1 || res[0].Label != "map.acme/docs" {
		t.Fatalf("a search that names no map does not reach it before it is embedded: %v %v", res, err)
	}
	r.EmbedOwnedMaps(ctx)
	if len(emb.texts) != 2 {
		t.Fatalf("embedded %v", emb.texts)
	}
	if ms, _ := r.OwnedMaps(ctx, "acme"); len(ms) != 1 || ms[0].Embedding || ms[0].Name != "docs" {
		t.Fatalf("list: %+v", ms)
	}

	r2, emb2 := ownedRegistry(t, db, "m")
	r2.EmbedOwnedMaps(ctx)
	if got := hits(t, r2, "map.acme/docs", "quartz"); len(got) == 0 || len(emb2.texts) != 0 {
		t.Fatalf("after a restart: %v, embedded again: %v", got, emb2.texts)
	}
	e := r2.entry("map.acme/docs")
	if e.repoPath != "" || strings.Contains(e.summary, "/Users") {
		t.Fatalf("the sender's path came along: %q %q", e.repoPath, e.summary)
	}

	// Another model: the map stays, its vectors are made again.
	r3, emb3 := ownedRegistry(t, db, "other")
	r3.EmbedOwnedMaps(ctx)
	if len(emb3.texts) != 2 || len(hits(t, r3, "map.acme/docs", "zebra")) == 0 {
		t.Fatalf("after a change of the model %v were embedded", emb3.texts)
	}
}

func TestOwnedMap_ANewVersionEmbedsOnlyWhatChanged(t *testing.T) {
	ctx := context.Background()
	r, emb := ownedRegistry(t, filepath.Join(t.TempDir(), "x.db"), "m")
	if _, err := r.PutOwnedMap(ctx, "acme", "docs", docMap(t, "stays", "goes"), roomy, always); err != nil {
		t.Fatal(err)
	}
	r.EmbedOwnedMaps(ctx)
	emb.texts = nil
	if _, err := r.PutOwnedMap(ctx, "acme", "docs", docMap(t, "stays", "comes"), roomy, always); err != nil {
		t.Fatal(err)
	}
	r.EmbedOwnedMaps(ctx)
	if len(emb.texts) != 1 || !strings.Contains(emb.texts[0], "comes") {
		t.Fatalf("embedded %v", emb.texts)
	}
	if got := hits(t, r, "map.acme/docs", "goes"); len(got) > 0 && strings.Contains(fmt.Sprint(got), "goes") {
		t.Fatalf("the old version is still served: %v", got)
	}
}

func TestOwnedMap_LimitsAndDeletion(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	r, _ := ownedRegistry(t, db, "m")
	put := func(tenant, name string, lim MapLimits, alive func() bool) error {
		_, err := r.PutOwnedMap(ctx, tenant, name, docMap(t, "one", "two"), lim, alive)
		return err
	}
	for _, name := range []string{"", "Docs", "a/b", "../x", "a//b", strings.Repeat("a", 64)} {
		if put("acme", name, roomy, always) == nil {
			t.Errorf("name %q was taken", name)
		}
	}
	one := roomy
	one.MaxMaps = 1
	if err := put("acme", "a", one, always); err != nil {
		t.Fatal(err)
	}
	if err := put("acme", "b", one, always); !errors.Is(err, ErrTooManyMaps) {
		t.Errorf("a second map at a limit of one: %v", err)
	}
	if err := put("acme", "a", one, always); err != nil {
		t.Errorf("replacing at the limit: %v", err)
	}
	if err := put("other", "a", one, always); err != nil {
		t.Errorf("one tenant's maps count against another: %v", err)
	}
	if err := put("late", "a", roomy, func() bool { return false }); !errors.Is(err, ErrTenantGone) {
		t.Errorf("a map of a deleted tenant: %v", err)
	}
	// A key that starts another key is another tenant.
	if err := put("acme.eu", "a", roomy, always); err != nil {
		t.Fatal(err)
	}
	if err := r.RemoveTenantMaps(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	r2, _ := ownedRegistry(t, db, "m")
	for _, reg := range []*Registry{r, r2} {
		if got := fmt.Sprint(reg.Labels()); got != "[map.acme.eu/a map.other/a]" {
			t.Errorf("after the tenant went: %s", got)
		}
	}
	if ok, err := r.RemoveOwnedMap(ctx, "other", "a"); !ok || err != nil {
		t.Errorf("remove: %v %v", ok, err)
	}
	if ok, _ := r.RemoveOwnedMap(ctx, "other", "a"); ok {
		t.Error("removed twice")
	}
}

// A map file or a map cell cannot take, replace or drop a tenant's map.
func TestOwnedMap_NoFileOrCellStandsInForOne(t *testing.T) {
	ctx := context.Background()
	r, _ := ownedRegistry(t, filepath.Join(t.TempDir(), "x.db"), "m")
	if _, err := r.PutOwnedMap(ctx, "acme", "docs", docMap(t, "mine"), roomy, always); err != nil {
		t.Fatal(err)
	}
	b, err := EncodeSnapshot(&Snapshot{Header: SnapshotHeader{Version: snapshotVersion, Label: "map.acme/docs", Fingerprint: r.fingerprint}})
	if err != nil {
		t.Fatal(err)
	}
	r.RemoveSnapshotByLabel("map.acme/docs") // what the map-cell sync does before it adds
	if err := r.AddSnapshotBytes(ctx, b); !errors.Is(err, ErrReservedLabel) {
		t.Errorf("a cell took the label: %v", err)
	}
	if len(hits(t, r, "map.acme/docs", "mine")) == 0 {
		t.Error("the tenant's map is gone")
	}
}

func TestMapUpload_HostileInputIsRefusedAndBounded(t *testing.T) {
	gz := func(lines ...string) *bytes.Buffer {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		w.Write([]byte(strings.Join(lines, "\n")))
		w.Close()
		return &b
	}
	node := `{"node":{"Kind":"Section","Name":"n","FilePath":"a.md"}}`
	lim := MapLimits{MaxMaps: 1, MaxBytes: 64 << 10, MaxNodes: 5}
	bomb := make([]string, 0, 3000)
	bomb = append(bomb, `{"v":1}`)
	for i := range 2999 {
		j, _ := json.Marshal(mapRecord{File: fmt.Sprintf("%d%s", i, strings.Repeat("x", 900))})
		bomb = append(bomb, string(j))
	}
	for name, tc := range map[string]struct {
		in    *bytes.Buffer
		large bool
	}{
		"not gzip":                {bytes.NewBufferString("hello"), false},
		"a snapshot file":         {func() *bytes.Buffer { b, _ := EncodeSnapshot(&Snapshot{}); return bytes.NewBuffer(b) }(), false},
		"another version":         {gz(`{"v":2}`, `{"file":"a.md"}`, node), false},
		"no nodes":                {gz(`{"v":1}`, `{"file":"a.md"}`), false},
		"a node before a file":    {gz(`{"v":1}`, node), false},
		"a file twice":            {gz(`{"v":1}`, `{"file":"a.md"}`, node, `{"file":"a.md"}`), false},
		"a name with //":          {gz(`{"v":1}`, `{"file":"a//b.md"}`, node), false},
		"a memory":                {gz(`{"v":1}`, `{"file":"a.md"}`, `{"node":{"Kind":"Memory","Name":"n"}}`), false},
		"too many nodes":          {gz(`{"v":1}`, `{"file":"a.md"}`, node, node, node, node, node, node), true},
		"one line over the limit": {gz(`{"v":1}`, `{"file":"a.md"}`, `{"node":{"Kind":"Section","Body":"`+strings.Repeat("x", maxWireRecord)+`"}}`), true},
		"unpacks too far":         {gz(bomb...), true},
	} {
		_, err := decodeMapUpload(tc.in, lim)
		if err == nil || errors.Is(err, ErrMapTooLarge) != tc.large {
			t.Errorf("%s: %v", name, err)
		}
	}
	cut := docMap(t, "one", "two")
	if _, err := decodeMapUpload(bytes.NewReader(cut.Bytes()[:cut.Len()-9]), roomy); err == nil {
		t.Error("an upload cut off on the way was taken for a whole one")
	}
}

// routedTo is the map a search that names none goes to, or "" when none is reached.
func routedTo(r *Registry, query string) string {
	res, err := r.Resolve(context.Background(), "", query)
	if err != nil || len(res) == 0 {
		return ""
	}
	return res[0].Label
}

// aboutMap is docMap with a summary of its own, for routing between maps.
func aboutMap(t *testing.T, summary, text string) *bytes.Buffer {
	t.Helper()
	var b bytes.Buffer
	if err := EncodeMapUpload(&b, &Snapshot{Header: SnapshotHeader{Summary: summary}, Body: SnapshotBody{Files: map[string]parser.Result{
		"a.md": {Nodes: []parser.NodeInfo{{Kind: "Section", Name: "s", FilePath: "a.md", Content: text, Body: text}}}}}}); err != nil {
		t.Fatal(err)
	}
	return &b
}

func TestOwnedMap_ANewMapIsPickedAmongOthersBeforeItIsEmbedded(t *testing.T) {
	ctx := context.Background()
	r, emb := ownedRegistry(t, filepath.Join(t.TempDir(), "x.db"), "m")
	emb.batchDown = true // no node gets a vector: only the summaries route
	for name, summary := range map[string]string{"one": "alpha handbook", "two": "beta handbook"} {
		if _, err := r.PutOwnedMap(ctx, "acme", name, aboutMap(t, summary, "text"), roomy, always); err != nil {
			t.Fatal(err)
		}
	}
	for query, want := range map[string]string{"about alpha": "map.acme/one", "about beta": "map.acme/two"} {
		if got := routedTo(r, query); got != want {
			t.Errorf("%q went to %q, want %q", query, got, want)
		}
	}
}

func TestOwnedMap_AnUploadWhileTheEmbedderIsDownIsKept(t *testing.T) {
	ctx := context.Background()
	db := filepath.Join(t.TempDir(), "x.db")
	r, emb := ownedRegistry(t, db, "m")
	emb.down = true
	if _, err := r.PutOwnedMap(ctx, "acme", "docs", docMap(t, "zebra crossing"), roomy, always); err != nil {
		t.Fatalf("an embedder that is down refused the map: %v", err)
	}
	r.EmbedOwnedMaps(ctx)
	// It answers again, but no node has a vector yet. A search embeds its own
	// text, so it needs the embedder on any map.
	emb.down, emb.batchDown = false, true
	if len(hits(t, r, "map.acme/docs", "zebra")) == 0 {
		t.Fatal("not found by its name")
	}
	if got := routedTo(r, "zebra"); got != "" {
		t.Fatalf("setup: reached without a summary vector: %q", got)
	}
	r.EmbedOwnedMaps(ctx)
	if got := routedTo(r, "zebra"); got != "map.acme/docs" {
		t.Fatalf("the embedder answers again and the map is not reached without its name: %q", got)
	}

	// Started again before the nodes have vectors: the summary comes first.
	r2, emb2 := ownedRegistry(t, db, "m")
	emb2.batchDown = true
	r2.EmbedOwnedMaps(ctx)
	if got := routedTo(r2, "zebra"); got != "map.acme/docs" {
		t.Fatalf("after a restart: %q", got)
	}

	// A new version while the embedder is down keeps the vector of its summary.
	emb2.down = true
	if _, err := r2.PutOwnedMap(ctx, "acme", "docs", docMap(t, "zebra crossing", "more"), roomy, always); err != nil {
		t.Fatal(err)
	}
	emb2.down = false // the search embeds its own text
	if got := routedTo(r2, "zebra"); got != "map.acme/docs" {
		t.Fatalf("the new version lost the old one's route: %q", got)
	}
}

func TestOwnedMap_ARefusedUploadCostsNoEmbedding(t *testing.T) {
	ctx := context.Background()
	r, emb := ownedRegistry(t, filepath.Join(t.TempDir(), "x.db"), "m")
	one := roomy
	one.MaxMaps = 1
	if _, err := r.PutOwnedMap(ctx, "acme", "a", docMap(t, "x"), one, always); err != nil {
		t.Fatal(err)
	}
	emb.queries = nil
	if _, err := r.PutOwnedMap(ctx, "acme", "b", docMap(t, "x"), one, always); !errors.Is(err, ErrTooManyMaps) {
		t.Fatal(err)
	}
	if _, err := r.PutOwnedMap(ctx, "late", "a", docMap(t, "x"), one, func() bool { return false }); !errors.Is(err, ErrTenantGone) {
		t.Fatal(err)
	}
	if len(emb.queries) != 0 {
		t.Fatalf("refused uploads were embedded: %v", emb.queries)
	}
}

func TestOwnedMap_AHangingEmbedderHoldsAnUploadOnlyBriefly(t *testing.T) {
	r, emb := ownedRegistry(t, filepath.Join(t.TempDir(), "x.db"), "m")
	emb.hang = true
	start := time.Now()
	if _, err := r.PutOwnedMap(context.Background(), "acme", "docs", docMap(t, "x"), roomy, always); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > routeWait+2*time.Second {
		t.Fatalf("the upload took %s", took)
	}
}
