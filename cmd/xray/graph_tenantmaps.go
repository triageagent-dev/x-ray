package main

// A tenant's own maps over HTTP (ADR-072), beside its MCP endpoint and behind the
// same check (tenantRouter): whoever may use the tenant's memory may add, list
// and remove its maps.
//
//	GET    /mcp/t/<tenant>/maps          the tenant's maps
//	PUT    /mcp/t/<tenant>/maps/<name>   add or replace one (engine.EncodeMapUpload)
//	DELETE /mcp/t/<tenant>/maps/<name>
//
// and `xray graph push`, the client that builds and sends one.

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
)

const (
	// uploadSlots is how many uploads the server reads at once, one per tenant.
	uploadSlots = 4
	// uploadTime is how long one may take to arrive and be stored.
	uploadTime = 5 * time.Minute
	// modelWait is how long a list of maps waits for the embedder.
	modelWait = 3 * time.Second
)

// tenantMapsPath splits /mcp/t/<tenant>/maps[/<name>]. ok is false for any other
// path under the tenant, which is its MCP endpoint's.
func tenantMapsPath(p string) (tenant, name string, ok bool) {
	rest, ok := strings.CutPrefix(p, "/mcp/t/")
	if !ok {
		return "", "", false
	}
	tenant, rest, _ = strings.Cut(rest, "/")
	if rest == "maps" || rest == "maps/" {
		return tenant, "", true
	}
	name, ok = strings.CutPrefix(rest, "maps/")
	return tenant, name, ok
}

// isMapUpload is the one request whose body may pass maxRequestBytes: its handler
// sets its own bound, after the caller is known.
func isMapUpload(r *http.Request) bool {
	_, name, ok := tenantMapsPath(r.URL.Path)
	return ok && name != "" && r.Method == http.MethodPut
}

func (t *tenantRouter) serveMaps(w http.ResponseWriter, r *http.Request, tenant access.Tenant, name string) {
	w.Header().Set("Cache-Control", "no-store")
	fail := func(err error) {
		code := http.StatusBadRequest
		var tooBig *http.MaxBytesError
		switch {
		case errors.As(err, &tooBig), errors.Is(err, engine.ErrMapTooLarge):
			code = http.StatusRequestEntityTooLarge
		case errors.Is(err, engine.ErrTooManyMaps):
			code = http.StatusConflict
		case errors.Is(err, engine.ErrTenantGone):
			code = http.StatusNotFound
		case errors.Is(err, engine.ErrNoMapStore):
			code = http.StatusNotImplemented
		}
		http.Error(w, err.Error(), code)
	}
	switch {
	case name == "" && r.Method == http.MethodGet:
		maps, err := t.reg.OwnedMaps(r.Context(), tenant.Key)
		if err != nil {
			t.logger.Error().Err(err).Str("tenant", tenant.Key).Msg("tenant maps: list failed")
			http.Error(w, "the maps cannot be read now", http.StatusInternalServerError)
			return
		}
		out := map[string]any{"maps": maps, "limits": map[string]any{"maps": t.maps.MaxMaps, "uploadBytes": t.maps.MaxBytes, "nodes": t.maps.MaxNodes}}
		ctx, cancel := context.WithTimeout(r.Context(), modelWait)
		defer cancel()
		if m, err := t.reg.MapModel(ctx); err == nil {
			out["model"] = m
		} else { // the list is still worth having
			t.logger.Warn().Err(err).Msg("tenant maps: the embedder does not answer, so the list does not tell the model")
		}
		writeJSON(w, out)
	case name != "" && r.Method == http.MethodPut:
		if t.maps.MaxMaps <= 0 {
			http.Error(w, "this server takes no maps from tenants (-tenant-maps 0)", http.StatusForbidden)
			return
		}
		release, ok := t.uploadSlot(tenant.Key)
		if !ok {
			w.Header().Set("Retry-After", "10")
			http.Error(w, "another upload is running; try again in a moment", http.StatusTooManyRequests)
			return
		}
		defer release()
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(uploadTime))
		ctx, cancel := context.WithTimeout(r.Context(), uploadTime)
		defer cancel()
		m, err := t.reg.PutOwnedMap(ctx, tenant.Key, name, http.MaxBytesReader(w, r.Body, t.maps.MaxBytes), t.maps, func() bool {
			now, ok := t.svc.Tenant(ctx, tenant.Key)
			return ok && now.CreatedAt.Unix() == tenant.CreatedAt.Unix() // not one created again under the key; the store keeps seconds
		})
		if err != nil {
			t.logger.Warn().Err(err).Str("tenant", tenant.Key).Str("name", name).Msg("tenant map refused")
			fail(err)
			return
		}
		t.forget(tenant.Key) // the tools' descriptions name the maps
		writeJSON(w, m)
	case name != "" && r.Method == http.MethodDelete:
		found, err := t.reg.RemoveOwnedMap(r.Context(), tenant.Key, name)
		if err != nil {
			t.logger.Error().Err(err).Str("tenant", tenant.Key).Str("name", name).Msg("tenant map not removed")
			http.Error(w, "the map was not removed; try again", http.StatusInternalServerError)
			return
		}
		t.forget(tenant.Key)
		if !found {
			http.Error(w, "no such map", http.StatusNotFound)
			return
		}
		writeJSON(w, map[string]any{"removed": name})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// uploadSlot lets one upload a tenant and uploadSlots in all be read at a time.
func (t *tenantRouter) uploadSlot(tenant string) (release func(), ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.uploading[tenant] || len(t.uploading) >= uploadSlots {
		return nil, false
	}
	if t.uploading == nil {
		t.uploading = map[string]bool{}
	}
	t.uploading[tenant] = true
	return func() {
		t.mu.Lock()
		delete(t.uploading, tenant)
		t.mu.Unlock()
	}, true
}

// runPush is `xray graph push`: it builds a map here, without an embedder, and
// adds it to a tenant of a running serve-snapshots.
func runPush(argv []string) error {
	fs := flag.NewFlagSet("push", flag.ExitOnError)
	server := fs.String("server", "http://localhost:8085", "base URL of the running `xray graph serve-snapshots`")
	tenant := fs.String("tenant", "", "the tenant the map belongs to (required)")
	name := fs.String("name", "", "the map's name in the tenant: lowercase letters, digits, '.', '_' and '-' (default: the folder's or file's name)")
	summary := fs.String("summary", "", "one or two sentences saying what questions the map answers; a search with no map named is routed by it (default: the README)")
	tokenFile := fs.String("auth-token-file", "", "file with the agent's token (default: $"+envAuthToken+"). Not needed on a local open server")
	tlsDir := fs.String("tls-dir", "", "for a server with a private authority: a folder with its ca.crt and, for one that asks for a client certificate, tls.crt and tls.key")
	list := fs.Bool("list", false, "list the tenant's maps and stop")
	remove := fs.Bool("delete", false, "delete the map -name and stop")
	followSymlinks := fs.Bool("follow-symlinks", false, "descend into symlinked directories")
	keyPath := snapshotKeyFlag(fs)
	reg := registerRegistryPushFlags(fs)
	refFlag := fs.String("ref", "", "give the server this map, which is in a registry already: registry/repository@sha256:..., as -to printed it")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "usage: xray graph push -tenant <tenant> [-name docs] <folder | map.graph.gob.gz>\n       xray graph push -tenant <tenant> -list\n       xray graph push -tenant <tenant> -name docs -delete\n       xray graph push -to <registry/repository> [-tenant <tenant>] <folder | map.graph.gob.gz>\n       xray graph push -tenant <tenant> -name docs -ref <registry/repository@sha256:...>")
		fs.PrintDefaults()
	}
	_ = fs.Parse(argv)
	if !access.ValidTenantKey(*tenant) && (*reg.to == "" || *tenant != "") {
		return fmt.Errorf("-tenant is required: a tenant key, e.g. acme")
	}
	token := os.Getenv(envAuthToken)
	if *tokenFile != "" {
		b, err := os.ReadFile(*tokenFile)
		if err != nil {
			return err
		}
		token = strings.TrimSpace(string(b))
	}
	base, err := url.Parse(strings.TrimRight(*server, "/"))
	if err != nil || base.Host == "" {
		return fmt.Errorf("-server %q is not a URL", *server)
	}
	if token != "" && base.Scheme != "https" && !loopbackHost(base.Host) {
		return fmt.Errorf("-server %s is not https: the token and the map would cross the network readable", *server)
	}
	pushTLS := (*tls.Config)(nil)
	if *tlsDir != "" {
		if pushTLS, err = httpguard.ClientTLS(*tlsDir); err != nil {
			return fmt.Errorf("-tls-dir: %w", err)
		}
	}
	maps := base.String() + "/mcp/t/" + *tenant + "/maps"
	if *reg.to != "" && (*list || *remove) {
		return fmt.Errorf("-to goes with neither -list nor -delete")
	}
	if *list {
		return pushRequest(http.MethodGet, maps, token, nil, pushTLS)
	}

	target := fs.Arg(0)
	if *name == "" && target != "" && !*remove {
		abs, err := filepath.Abs(target)
		if err != nil {
			return err
		}
		*name = strings.ToLower(strings.TrimSuffix(filepath.Base(abs), ".graph.gob.gz"))
	}
	if !engine.ValidMapName(*name) {
		return fmt.Errorf("give the map a -name: lowercase letters, digits, '.', '_' and '-', starting with a letter or digit (got %q)", *name)
	}
	if *remove {
		return pushRequest(http.MethodDelete, maps+"/"+*name, token, nil, pushTLS)
	}
	if *refFlag != "" {
		if target != "" || *reg.to != "" || *tenant == "" {
			return fmt.Errorf("-ref goes with -tenant and -name alone")
		}
		return putMapRef(maps, *name, token, *refFlag, pushTLS)
	}
	if target == "" || fs.NArg() > 1 {
		fs.Usage()
		return fmt.Errorf("give one folder or one .graph.gob.gz file")
	}

	fi, err := os.Stat(target)
	if err != nil {
		return err
	}
	var toRegistry *registryPush
	if *reg.to != "" {
		var ask func() (*serverInfo, error)
		if *tenant != "" {
			ask = func() (*serverInfo, error) { return askInfo(maps, token, pushTLS) }
		}
		if toRegistry, err = reg.prepare(context.Background(), *name, ask); err != nil {
			return err
		}
	}
	var snap *engine.Snapshot
	if fi.IsDir() {
		if snap, err = buildPushMap(context.Background(), *name, target, *followSymlinks); err != nil {
			return err
		}
	} else {
		keys, err := loadSnapshotKeys(*keyPath, "")
		if err != nil {
			return err
		}
		if snap, err = engine.ReadSnapshotWith(target, keys); err != nil {
			return err
		}
	}
	if *summary != "" {
		snap.Header.Summary, snap.Header.SummarySource = *summary, "explicit"
		snap.Header.SummaryVec = nil // that of the old summary
	}
	if toRegistry != nil {
		ref, err := toRegistry.push(context.Background(), snap)
		if err != nil || !toRegistry.references {
			return err
		}
		if err := putMapRef(maps, *name, token, ref, pushTLS); err != nil {
			return fmt.Errorf("the map is in the registry, but the server did not take it: %w\nan admin can add it: xray graph push -server %s -tenant %s -name %s -ref %s", err, base, *tenant, *name, ref)
		}
		return nil
	}
	fmt.Fprintf(os.Stderr, "sending %d nodes from %d files as map %q of tenant %q\n", snap.Header.Nodes, len(snap.Body.Files), *name, *tenant)
	pr, pw := io.Pipe()
	go func() { pw.CloseWithError(engine.EncodeMapUpload(pw, snap)) }()
	defer pr.Close()
	return pushRequest(http.MethodPut, maps+"/"+*name, token, pr, pushTLS)
}

func pushRequest(method, u, token string, body io.Reader, tlsCfg *tls.Config) error {
	b, err := askServer(method, u, token, body, tlsCfg)
	if err != nil {
		return err
	}
	var v map[string]any
	if json.Unmarshal(b, &v) != nil {
		return errNotServeSnapshots(u)
	}
	delete(v, "model") // hundreds of numbers, for push -to and not for a person
	out, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(out))
	return nil
}

func errNotServeSnapshots(u string) error {
	return fmt.Errorf("%s does not answer as serve-snapshots (is the server older than tenant maps?)", u)
}

func askServer(method, u, token string, body io.Reader, tlsCfg *tls.Config) ([]byte, error) {
	req, err := http.NewRequest(method, u, body)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/x-ndjson+gzip")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if tlsCfg != nil {
		tr.TLSClientConfig = tlsCfg
	}
	c := &http.Client{Transport: tr, Timeout: uploadTime, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := c.Do(req)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" {
			return nil, fmt.Errorf("cannot reach the server: %w", err)
		}
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the server answered %s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	return b, nil
}
