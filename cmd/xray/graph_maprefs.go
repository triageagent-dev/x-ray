package main

// A tenant's maps on a server in a cluster (ADR-074): the same routes as in
// graph_tenantmaps.go, but a PUT carries the reference to a file in a registry.
//
//	PUT /mcp/t/<tenant>/maps/<name>   {"ref": "registry/repository@sha256:..."}

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"

	"filippo.io/age"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantmaps"
	"github.com/triageagent-dev/x-ray/v2/internal/mapregistry"
)

// maxRefBody bounds the body of a PUT.
const maxRefBody = 4 << 10

// mapRef is that body.
type mapRef struct {
	Ref string `json:"ref"`
}

func (t *tenantRouter) serveMapRefs(w http.ResponseWriter, r *http.Request, tenant access.Tenant, name string, admin bool) {
	w.Header().Set("Cache-Control", "no-store")
	fail := func(err error) {
		code := http.StatusBadRequest
		switch {
		case errors.Is(err, tenantmaps.ErrStore):
			t.logger.Error().Err(err).Str("tenant", tenant.Key).Msg("tenant maps: the store failed")
			http.Error(w, tenantmaps.ErrStore.Error(), http.StatusInternalServerError)
			return
		case errors.Is(err, tenantmaps.ErrNotAllowed):
			code = http.StatusForbidden
		case errors.Is(err, engine.ErrMapTooLarge), errors.Is(err, mapregistry.ErrTooLarge):
			code = http.StatusRequestEntityTooLarge
		case errors.Is(err, engine.ErrTooManyMaps), errors.Is(err, tenantmaps.ErrChanged):
			code = http.StatusConflict
		case errors.Is(err, tenantmaps.ErrGone):
			code = http.StatusNotFound
		case errors.Is(err, mapregistry.ErrUnavailable):
			code = http.StatusBadGateway
		}
		http.Error(w, err.Error(), code)
	}
	switch {
	case name == "" && r.Method == http.MethodGet:
		t.listMapRefs(w, r, tenant, admin)
	case name != "" && r.Method == http.MethodPut:
		if t.maps.MaxMaps <= 0 {
			http.Error(w, "this server takes no maps from tenants (-tenant-maps 0)", http.StatusForbidden)
			return
		}
		var body mapRef
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRefBody)).Decode(&body); err != nil || body.Ref == "" {
			http.Error(w, "this server takes a reference to a map in a registry, {\"ref\": \"registry/repository@sha256:...\"}, and no map itself: push it with `xray graph push -to <registry/repository>`", http.StatusUnsupportedMediaType)
			return
		}
		release, ok := t.uploadSlot(tenant.Key)
		if !ok {
			w.Header().Set("Retry-After", "10")
			http.Error(w, "another map is being added; try again in a moment", http.StatusTooManyRequests)
			return
		}
		defer release()
		ctx, cancel := context.WithTimeout(r.Context(), uploadTime)
		defer cancel()
		i, err := t.refs.Put(ctx, tenant, name, body.Ref, admin)
		if err != nil {
			fail(err)
			return
		}
		writeJSON(w, i)
	case name != "" && r.Method == http.MethodDelete:
		found, err := t.refs.Delete(r.Context(), tenant, name, admin)
		if err != nil {
			fail(err)
			return
		}
		if !found {
			http.Error(w, "no such map", http.StatusNotFound)
			return
		}
		writeJSON(w, map[string]any{"removed": name})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// listMapRefs answers with all that `xray graph push` must know before it builds a map.
func (t *tenantRouter) listMapRefs(w http.ResponseWriter, r *http.Request, tenant access.Tenant, admin bool) {
	maps, err := t.refs.List(r.Context(), tenant)
	if err != nil {
		t.logger.Error().Err(err).Str("tenant", tenant.Key).Msg("tenant maps: list failed")
		http.Error(w, tenantmaps.ErrStore.Error(), http.StatusInternalServerError)
		return
	}
	sources := []map[string]any{}
	for _, s := range tenant.MapSources {
		if admin || s.TenantAdds {
			sources = append(sources, map[string]any{"repository": s.Repository, "encrypted": s.Encrypted, "tenant_adds": s.TenantAdds})
		}
	}
	out := map[string]any{"maps": maps, "references": true, "sources": sources, "limits": map[string]any{"maps": t.maps.MaxMaps, "bytes": t.maps.ArtifactBytes(t.refs.Fingerprint.Dims), "nodes": t.maps.MaxNodes}}
	if k := t.refs.PublicKey(tenant.Key); k != "" {
		out["key"] = k
	}
	ctx, cancel := context.WithTimeout(r.Context(), modelWait)
	defer cancel()
	if m, err := t.reg.MapModel(ctx); err == nil {
		out["model"] = m
	} else {
		t.logger.Warn().Err(err).Msg("tenant maps: the embedder does not answer, so the list does not tell the model")
	}
	writeJSON(w, out)
}

// tenantKeys reads a tenant's private key from dir, <tenant>.key. It is read each
// time, so a key added to the folder works without a restart.
func tenantKeys(dir string) func(string) (*age.X25519Identity, error) {
	if dir == "" {
		return nil
	}
	return func(tenant string) (*age.X25519Identity, error) {
		if !access.ValidTenantKey(tenant) {
			return nil, fmt.Errorf("%q is not a tenant key", tenant)
		}
		return engine.ReadIdentity(filepath.Join(dir, tenant+".key"))
	}
}

// checkMapSources is what tenant_set_map_sources accepts. It returns the sources as
// they are compared.
func checkMapSources(in []access.MapSource) ([]access.MapSource, error) {
	const most = 20
	if len(in) > most {
		return nil, fmt.Errorf("at most %d map sources", most)
	}
	out, seen := make([]access.MapSource, 0, len(in)), map[string]bool{}
	for _, s := range in {
		r, err := mapregistry.ParseRepository(s.Repository)
		if err != nil {
			return nil, err
		}
		if !mapregistry.ValidCredential(s.Credential) {
			return nil, fmt.Errorf("%q is not the name of a login: lowercase letters, digits, '.', '_' and '-'", s.Credential)
		}
		s.Repository = r.Name()
		if seen[s.Repository] {
			return nil, fmt.Errorf("%s is given twice", s.Repository)
		}
		seen[s.Repository] = true
		out = append(out, s)
	}
	return out, nil
}

// putMapRef gives the server a reference and prints what it answers.
func putMapRef(maps, name, token, ref string, tlsCfg *tls.Config) error {
	b, err := json.Marshal(mapRef{Ref: ref})
	if err != nil {
		return err
	}
	return pushRequest(http.MethodPut, maps+"/"+name, token, bytes.NewReader(b), tlsCfg)
}
