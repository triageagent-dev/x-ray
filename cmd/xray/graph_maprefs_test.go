package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/rs/zerolog"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/cellstore"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantadmin"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantmaps"
	"github.com/triageagent-dev/x-ray/v2/internal/kubetest"
	"github.com/triageagent-dev/x-ray/v2/internal/mapregistry"
)

// plainFetch pulls from a test registry, which has no HTTPS.
type plainFetch struct{}

func (plainFetch) Fetch(ctx context.Context, _ string, ref name.Digest, most int64) ([]byte, error) {
	return mapregistry.Pull(ctx, ref, most, authn.DefaultKeychain, nil)
}

// mapRefServer is the tenant and admin part of `serve-snapshots -store cells`, with
// tenants aa and bb, an agent of each and an admin who may use neither.
func mapRefServer(t *testing.T) (e isoEnv, keys map[string]*age.X25519Identity) {
	t.Helper()
	ctx := context.Background()
	sc := runtime.NewScheme()
	if err := mcell.AddToScheme(sc); err != nil {
		t.Fatal(err)
	}
	api := kubetest.New(sc)
	svc, notes := access.NewService(cellstore.NewAccess(api, "x")), cellstore.NewNotes(api, "x")
	if err := svc.Load(ctx); err != nil {
		t.Fatal(err)
	}
	e.tok = map[string]string{}
	for agent, tenants := range map[string][]string{"a": {"aa"}, "b": {"bb"}, "root": {"aa"}} {
		if _, ok := svc.Tenant(ctx, tenants[0]); !ok {
			if _, err := svc.CreateTenant(ctx, tenants[0], "", ""); err != nil {
				t.Fatal(err)
			}
		}
		tok, err := svc.CreateAgent(ctx, agent, tenants, agent == "root", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		e.tok[agent] = tok
	}
	if err := svc.Grant(ctx, "root", "aa", true); err != nil {
		t.Fatal(err)
	}
	reg := engine.NewRegistry(hashEmbedder{dims: isoDims}, isoFP, 1, 0, false, zerolog.Nop())
	router := newTenantRouter(svc, reg, nil, "", zerolog.Nop())
	router.maps = engine.MapLimits{MaxMaps: 3, MaxBytes: 1 << 20, MaxNodes: 100}
	keys = map[string]*age.X25519Identity{}
	router.refs = tenantmaps.New(tenantmaps.Config{Registry: reg, Tenants: svc, Store: notes, Fetch: plainFetch{}, Limits: router.maps, Fingerprint: isoFP,
		Changed: router.forget, Logger: zerolog.Nop(), Key: func(tenant string) (*age.X25519Identity, error) {
			if k := keys[tenant]; k != nil {
				return k, nil
			}
			return nil, fs.ErrNotExist
		}})
	mux := http.NewServeMux()
	mux.Handle("/mcp/t/", router)
	mux.Handle("/mcp/admin", tenantadmin.Handler(svc, tenantadmin.Hooks{Changed: router.tenantsChanged, CheckMapSources: checkMapSources, MapKey: router.refs.PublicKey}))
	srv := httptest.NewServer(capBody(mux))
	t.Cleanup(srv.Close)
	e.url = srv.URL
	return e, keys
}

func setSources(t *testing.T, e isoEnv, tenant string, sources ...any) (string, bool) {
	t.Helper()
	if sources == nil {
		sources = []any{}
	}
	c, _ := isoDial(t, e.url, "/mcp/admin", e.tok["root"])
	return c.call("tenant_set_map_sources", map[string]any{"tenant": tenant, "sources": sources})
}

func TestMapRefs_FromPushToSearch(t *testing.T) {
	e, keys := mapRefServer(t)
	host, _ := testRegistry(t)
	emb := fakeEmbeddings(t)
	keys["aa"], _ = age.GenerateX25519Identity()
	t.Setenv(envAuthToken, e.tok["a"])
	args := []string{"-server", e.url, "-tenant", "aa", "-name", "book", "-to", host + "/aa/maps", "-embedding-endpoint", emb, mapFile(t)}

	err := runPush(args)
	if err == nil || !strings.Contains(err.Error(), "an admin can add it") || !strings.Contains(err.Error(), "-ref "+host+"/aa/maps@sha256:") {
		t.Fatalf("a tenant with no source: %v", err)
	}
	ref := err.Error()[strings.LastIndex(err.Error(), host):]
	if out, bad := setSources(t, e, "aa", map[string]any{"repository": host + "/aa", "encrypted": true}); bad || !strings.Contains(out, keys["aa"].Recipient().String()) {
		t.Fatal(out)
	}
	if err := runPush([]string{"-server", e.url, "-tenant", "aa", "-name", "book", "-ref", ref}); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("an agent added a map where only an admin may: %v", err)
	}
	t.Setenv(envAuthToken, e.tok["root"])
	if err := runPush([]string{"-server", e.url, "-tenant", "aa", "-name", "book", "-ref", ref}); err != nil {
		t.Fatal(err)
	}

	c, _ := isoDial(t, e.url, "/mcp/t/aa", e.tok["a"])
	if out, bad := c.call("search_graph_docs", map[string]any{"query": secretMapText, "map": "book"}); bad || !strings.Contains(out, "map.aa/book//a.md") {
		t.Fatalf("its tenant does not find it: %s", out)
	}
	b, _ := isoDial(t, e.url, "/mcp/t/bb", e.tok["b"])
	for _, m := range []string{"", "book", "map.aa/book"} {
		if out, _ := b.call("search_graph_docs", map[string]any{"query": secretMapText, "map": m}); strings.Contains(out, "map.aa/book//") {
			t.Fatalf("another tenant finds it as %q: %s", m, out)
		}
	}
	if code, _ := mapsRequest(t, "GET", e.url+"/mcp/t/aa/maps", e.tok["b"], nil); code != 404 {
		t.Errorf("another tenant's agent lists the maps: %d", code)
	}
	if code, _ := mapsRequest(t, "POST", e.url+"/mcp/t/aa", e.tok["root"], strings.NewReader("{}")); code != 404 {
		t.Errorf("an admin without a grant reaches the tenant's memory: %d", code)
	}

	if out, bad := setSources(t, e, "aa"); bad {
		t.Fatal(out)
	}
	if out, bad := c.call("search_graph_docs", map[string]any{"query": secretMapText, "map": "book"}); !bad || !strings.Contains(out, "no longer a map source") {
		t.Fatalf("after its source was withdrawn: %s", out)
	}
}

func TestMapRefs_ATenantThatMayAdds(t *testing.T) {
	e, _ := mapRefServer(t)
	host, _ := testRegistry(t)
	if out, bad := setSources(t, e, "aa", map[string]any{"repository": host + "/aa", "tenant_adds": true}); bad {
		t.Fatal(out)
	}
	t.Setenv(envAuthToken, e.tok["a"])
	if err := runPush([]string{"-server", e.url, "-tenant", "aa", "-name", "book", "-to", host + "/aa/maps", "-embedding-endpoint", fakeEmbeddings(t), mapFile(t)}); err != nil {
		t.Fatal(err)
	}
	var l struct {
		Maps []tenantmaps.Info `json:"maps"`
	}
	_, body := mapsRequest(t, "GET", e.url+"/mcp/t/aa/maps", e.tok["a"], nil)
	if err := json.Unmarshal([]byte(body), &l); err != nil || len(l.Maps) != 1 || l.Maps[0].Name != "book" || l.Maps[0].Error != "" {
		t.Fatalf("%v %s", err, body)
	}
	if code, body := mapsRequest(t, "DELETE", e.url+"/mcp/t/aa/maps/book", e.tok["a"], nil); code != 200 {
		t.Fatal(code, body)
	}
}

// A server in a cluster takes no map itself.
func TestMapRefs_NoUploads(t *testing.T) {
	e, _ := mapRefServer(t)
	if err := push(t, e, "a", "aa", "docs", "text"); err == nil || !strings.Contains(err.Error(), "push -to") {
		t.Fatal(err)
	}
	if code, _ := mapsRequest(t, "PUT", e.url+"/mcp/t/aa/maps/docs", e.tok["a"], strings.NewReader(`{"ref":"`+strings.Repeat("x", 8<<10)+`"}`)); code != http.StatusUnsupportedMediaType {
		t.Errorf("a body of 8 KB: %d", code)
	}
}

func TestSetMapSources_WhatIsRefused(t *testing.T) {
	e, _ := mapRefServer(t)
	for what, s := range map[string][]any{
		"no registry":     {map[string]any{"repository": "acme/maps"}},
		"a path upwards":  {map[string]any{"repository": "ghcr.io/acme/../maps"}},
		"a file name":     {map[string]any{"repository": "ghcr.io/acme/maps", "credential": "../../etc/passwd"}},
		"a misspelt word": {map[string]any{"repository": "ghcr.io/acme/maps", "encrypt": true}},
		"twice":           {map[string]any{"repository": "ghcr.io/acme/maps"}, map[string]any{"repository": "ghcr.io/acme/maps", "tenant_adds": true}},
	} {
		if out, bad := setSources(t, e, "aa", s...); !bad {
			t.Errorf("%s: %s", what, out)
		}
	}
	if out, bad := setSources(t, e, "nobody", map[string]any{"repository": "ghcr.io/acme/maps"}); !bad {
		t.Errorf("a tenant that does not exist: %s", out)
	}
}

// The server itself on a real API server: the conditional writes of the references, and
// the sources and maps over a restart.
func TestMapRefs_TheServerOnARealAPIServer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no KUBEBUILDER_ASSETS")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "charts", "xray", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	user, err := env.AddUser(envtest.User{Name: "xray", Groups: []string{"system:masters"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kc, err := user.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "kubeconfig"), kc, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", filepath.Join(dir, "kubeconfig"))
	sc := runtime.NewScheme()
	if err := mcell.AddToScheme(sc); err != nil {
		t.Fatal(err)
	}
	api, err := client.New(cfg, client.Options{Scheme: sc})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	notes := cellstore.NewNotes(api, "default")

	r := tenantmaps.Ref{Tenant: "tt", Name: "docs", Ref: "ghcr.io/a/b@sha256:" + strings.Repeat("a", 64), Life: "gone", At: time.Now()}
	first, err := notes.PutMapRef(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := notes.PutMapRef(ctx, r); !errors.Is(err, tenantmaps.ErrChanged) {
		t.Errorf("a second create: %v", err)
	}
	second, err := notes.PutMapRef(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := notes.PutMapRef(ctx, first); err == nil && second.Version != first.Version {
		t.Error("a write on an old version was taken")
	}
	if first.Version != second.Version {
		if _, err := notes.DeleteMapRef(ctx, first); !errors.Is(err, tenantmaps.ErrChanged) {
			t.Errorf("a delete of an old version: %v", err)
		}
	}
	if l, err := notes.MapRefs(ctx); err != nil || len(l) != 1 || l[0].Life != "gone" {
		t.Fatalf("%+v %v", l, err)
	}

	svc := access.NewService(cellstore.NewAccess(api, "default"))
	if _, err := svc.CreateTenant(ctx, "aa", "", ""); err != nil {
		t.Fatal(err)
	}
	tok, err := svc.CreateAgent(ctx, "root", []string{"aa"}, true, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"-store", "cells", "-store-namespace", "default", "-require-token", "-map-keys-dir", dir, "-map-credentials-dir", dir,
		"-embedding-endpoint", fakeEmbeddings(t), "-embedding-model", isoModel, "-embedding-dims", fmt.Sprint(isoDims), "-log-level", "error"}
	for life := range 2 {
		srv, err := buildServeSnapshots(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		web := httptest.NewServer(srv.handler)
		e := isoEnv{url: web.URL, tok: map[string]string{"root": tok}}
		if life == 0 {
			if out, bad := setSources(t, e, "aa", map[string]any{"repository": "127.0.0.1:1/acme", "credential": "ops"}); bad {
				t.Fatal(out)
			}
			body := `{"ref":"127.0.0.1:1/acme/maps@sha256:` + strings.Repeat("a", 64) + `"}`
			if code, out := mapsRequest(t, "PUT", web.URL+"/mcp/t/aa/maps/docs", tok, strings.NewReader(body)); code != http.StatusBadGateway || !strings.Contains(out, mapregistry.ErrUnavailable.Error()) {
				t.Errorf("%d %s", code, out)
			}
		}
		if _, out := mapsRequest(t, "GET", web.URL+"/mcp/t/aa/maps", tok, nil); !strings.Contains(out, "127.0.0.1:1/acme") || !strings.Contains(out, `"references": true`) {
			t.Errorf("life %d: %s", life, out)
		}
		web.Close()
		srv.close()
	}
	if l, err := notes.MapRefs(ctx); err != nil || len(l) != 0 {
		t.Errorf("the reference of a tenant that does not exist is still there: %+v %v", l, err)
	}
}
