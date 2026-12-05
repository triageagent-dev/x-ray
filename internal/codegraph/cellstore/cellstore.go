// Package cellstore keeps the server's writable state as MemoryCell objects in
// Kubernetes, so it lives in etcd instead of a file (ADR-071): a notes map as
// one cell per note, and the tenants, agents and grants of ADR-069 as one cell
// each. It is the cluster counterpart of the SQLite store; the in-memory copy
// still serves every request, and a write goes through to the cluster.
package cellstore

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

const (
	labelPrefix = "xray.triageagent.dev/"
	// labelKind selects a store's cells; labelMap selects one notes map's.
	labelKind = labelPrefix + "store"
	labelMap  = labelPrefix + "notes-map"
	annHash   = labelPrefix + "hash"
	annMap    = labelPrefix + "map-label"
	annRel    = labelPrefix + "rel"

	kindNote   = "note"
	kindTenant = "x-ray-tenant"
	kindAgent  = "x-ray-agent"
)

func sum(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

func now() metav1.Time { return metav1.NewTime(time.Now().UTC()) }

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// ---- notes ----------------------------------------------------------------

// Notes is an engine.NotesStore over MemoryCells: one cell per note, holding the
// note's parse result and its vector as data blobs, named by a hash of the map
// and the note's file so a write is an update of that one cell.
type Notes struct {
	c  client.Client
	ns string

	mu    sync.Mutex
	known map[string]map[string]string // map label → cell name → hash
}

// NewNotes returns a notes store in namespace ns.
func NewNotes(c client.Client, ns string) *Notes {
	return &Notes{c: c, ns: ns, known: map[string]map[string]string{}}
}

func (n *Notes) Close() error { return nil }

func noteCellName(label, rel string) string { return "n-" + sum(label + "\x00" + rel)[:30] }

func mapSelector(label string) client.MatchingLabels {
	return client.MatchingLabels{labelKind: "notes", labelMap: sum(label)[:32]}
}

// pages lists the cells matching sel in pages, handing each page to visit,
// which returns that page's continue token.
func (n *Notes) pages(ctx context.Context, sel client.ListOption, limit int64, newList func() client.ObjectList, visit func(client.ObjectList) string) error {
	cont := ""
	for {
		l := newList()
		opts := []client.ListOption{client.InNamespace(n.ns), sel, client.Limit(limit)}
		if cont != "" {
			opts = append(opts, client.Continue(cont))
		}
		if err := n.c.List(ctx, l, opts...); err != nil {
			return err
		}
		if cont = visit(l); cont == "" {
			return nil
		}
	}
}

func (n *Notes) list(ctx context.Context, sel client.ListOption) ([]mcell.MemoryCell, error) {
	var out []mcell.MemoryCell
	err := n.pages(ctx, sel, 200, func() client.ObjectList { return &mcell.MemoryCellList{} }, func(l client.ObjectList) string {
		ml := l.(*mcell.MemoryCellList)
		out = append(out, ml.Items...)
		return ml.Continue
	})
	return out, err
}

// Versions hashes, per map, the names and resource versions of its note cells:
// a write by any process moves its map's hash. It reads metadata only, so the
// poll does not pull every note's text and vector.
func (n *Notes) Versions(ctx context.Context) (map[string]string, error) {
	parts := map[string][]string{}
	newList := func() client.ObjectList {
		l := &metav1.PartialObjectMetadataList{}
		l.SetGroupVersionKind(mcell.GroupVersion.WithKind("MemoryCellList"))
		return l
	}
	err := n.pages(ctx, client.MatchingLabels{labelKind: "notes"}, 500, newList, func(l client.ObjectList) string {
		ml := l.(*metav1.PartialObjectMetadataList)
		for _, c := range ml.Items {
			if m := c.Annotations[annMap]; m != "" {
				parts[m] = append(parts[m], c.Name+"@"+c.ResourceVersion)
			}
		}
		return ml.Continue
	})
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(parts))
	for m, p := range parts {
		out[m] = fmt.Sprintf("%x", hashParts(p))
	}
	return out, nil
}

// hashParts is an order-free hash of names and resource versions.
func hashParts(parts []string) uint64 {
	sort.Strings(parts)
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.Join(parts, "|")))
	return h.Sum64()
}

func (n *Notes) Labels(ctx context.Context) ([]string, error) {
	v, err := n.Versions(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(v))
	for l := range v {
		out = append(out, l)
	}
	sort.Strings(out)
	return out, nil
}

func (n *Notes) Load(ctx context.Context, label string) (*engine.NotesData, error) {
	cells, err := n.list(ctx, mapSelector(label))
	if err != nil {
		return nil, err
	}
	d := &engine.NotesData{Files: map[string]parser.Result{}, Cache: map[string][]float32{}}
	known := map[string]string{}
	for _, c := range cells {
		raw, ok := c.Spec.Data["result"]
		if !ok {
			continue
		}
		b, err := base64.StdEncoding.DecodeString(raw.Bytes)
		if err != nil {
			return nil, fmt.Errorf("note cell %s: %w", c.Name, err)
		}
		var res parser.Result
		if err := json.Unmarshal(b, &res); err != nil {
			return nil, fmt.Errorf("note cell %s: %w", c.Name, err)
		}
		rel := c.Annotations[annRel]
		d.Files[rel] = res
		known[c.Name] = c.Annotations[annHash]
		if v, ok := c.Spec.Data["vec"]; ok {
			vb, err := base64.StdEncoding.DecodeString(v.Bytes)
			if err != nil {
				return nil, fmt.Errorf("note cell %s: %w", c.Name, err)
			}
			if text := noteText(res); text != "" {
				d.Cache[text] = decodeVec(vb)
			}
		}
	}
	n.mu.Lock()
	n.known[label] = known
	n.mu.Unlock()
	if len(d.Files) == 0 {
		return nil, nil
	}
	return d, nil
}

// noteText is the text a note is embedded by: the node's Content, as the index
// reads it. A note has one node.
func noteText(r parser.Result) string {
	for _, nd := range r.Nodes {
		if nd.Content != "" {
			return nd.Content
		}
	}
	return ""
}

func (n *Notes) Sync(ctx context.Context, label string, d engine.NotesData) error {
	n.mu.Lock()
	known, ok := n.known[label]
	n.mu.Unlock()
	if !ok {
		if _, err := n.Load(ctx, label); err != nil {
			return err
		}
		n.mu.Lock()
		known = n.known[label]
		n.mu.Unlock()
	}
	next := make(map[string]string, len(d.Files))
	for rel, res := range d.Files {
		blob, err := json.Marshal(res)
		if err != nil {
			return fmt.Errorf("note %s/%s: %w", label, rel, err)
		}
		vec := d.Cache[noteText(res)]
		h := sum(string(blob) + "\x00" + string(encodeVec(vec)))
		name := noteCellName(label, rel)
		next[name] = h
		if known[name] == h {
			continue
		}
		cell := &mcell.MemoryCell{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: n.ns,
				Labels:      map[string]string{labelKind: "notes", labelMap: sum(label)[:32]},
				Annotations: map[string]string{annHash: h, annMap: label, annRel: rel},
			},
			Spec: mcell.MemoryCellSpec{
				ID: name, Kind: kindNote, Scope: "private", Subject: label,
				Title: titleOf(res, rel), Content: previewOf(res), Confidence: "1.0", Status: "active",
				CreatedAt: now(), UpdatedAt: now(),
				Data: map[string]mcell.DataEntry{"result": {Bytes: b64(blob), Mime: "application/json"}},
			},
		}
		if len(vec) > 0 {
			cell.Spec.Data["vec"] = mcell.DataEntry{Bytes: b64(encodeVec(vec)), Mime: "application/octet-stream"}
		}
		if err := n.upsert(ctx, cell); err != nil {
			return err
		}
	}
	for name := range known {
		if _, ok := next[name]; !ok {
			if err := n.c.Delete(ctx, &mcell.MemoryCell{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: n.ns}}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	n.mu.Lock()
	n.known[label] = next
	n.mu.Unlock()
	return nil
}

func (n *Notes) Delete(ctx context.Context, label string) error {
	cells, err := n.list(ctx, mapSelector(label))
	if err != nil {
		return err
	}
	for i := range cells {
		if err := n.c.Delete(ctx, &cells[i]); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	n.mu.Lock()
	delete(n.known, label)
	n.mu.Unlock()
	return nil
}

// upsert creates the cell or replaces its labels, annotations and spec.
func (n *Notes) upsert(ctx context.Context, cell *mcell.MemoryCell) error {
	return upsertCell(ctx, n.c, cell)
}

func upsertCell(ctx context.Context, c client.Client, cell *mcell.MemoryCell) error {
	var cur mcell.MemoryCell
	err := c.Get(ctx, client.ObjectKeyFromObject(cell), &cur)
	if apierrors.IsNotFound(err) {
		return c.Create(ctx, cell)
	}
	if err != nil {
		return err
	}
	cur.Labels, cur.Annotations = cell.Labels, cell.Annotations
	created := cur.Spec.CreatedAt
	cur.Spec = cell.Spec
	cur.Spec.CreatedAt = created
	return c.Update(ctx, &cur)
}

func titleOf(r parser.Result, rel string) string {
	for _, nd := range r.Nodes {
		if t := nd.Attrs["title"]; t != "" {
			return t
		}
		if nd.Name != "" {
			return nd.Name
		}
	}
	return rel
}

func previewOf(r parser.Result) string {
	t := noteText(r)
	if len([]rune(t)) > 300 {
		t = string([]rune(t)[:300])
	}
	if t == "" {
		t = "note"
	}
	return t
}

func encodeVec(v []float32) []byte {
	b := make([]byte, 4*len(v))
	for i, f := range v {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(f))
	}
	return b
}

func decodeVec(b []byte) []float32 {
	v := make([]float32, len(b)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	return v
}

// ---- access ----------------------------------------------------------------

// Access is an access.Store over MemoryCells: a cell per tenant and a cell per
// agent. An agent cell holds the SHA-256 of its token, never the token.
type Access struct {
	c  client.Client
	ns string
}

// NewAccess returns an access store in namespace ns.
func NewAccess(c client.Client, ns string) *Access { return &Access{c: c, ns: ns} }

func (a *Access) Close() error { return nil }

func tenantCell(key string) string { return "t-" + sum("tenant\x00" + key)[:30] }
func agentCell(name string) string { return "a-" + sum("agent\x00" + name)[:30] }

func firstAdminCell(hash string) string { return "f-" + sum("first-admin\x00" + hash)[:30] }

type tenantJSON struct {
	Key       string    `json:"key"`
	Name      string    `json:"name,omitempty"`
	FlushDir  string    `json:"flush_dir,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// agentJSON has the fields of access.Agent (the stored form differs only in
// the tags), so the two convert directly and a new field breaks the build here.
type agentJSON struct {
	Name      string    `json:"name"`
	Hash      string    `json:"hash"`
	Tenants   []string  `json:"tenants"`
	Admin     bool      `json:"admin"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

func (a *Access) list(ctx context.Context, kind string) ([]mcell.MemoryCell, error) {
	var l mcell.MemoryCellList
	if err := a.c.List(ctx, &l, client.InNamespace(a.ns), client.MatchingLabels{labelKind: kind}); err != nil {
		return nil, err
	}
	return l.Items, nil
}

// Version hashes the names and resource versions of every access cell: any
// write, by any process, changes it.
func (a *Access) Version(ctx context.Context) (int64, error) {
	var parts []string
	for _, k := range []string{"tenant", "agent"} {
		cells, err := a.list(ctx, k)
		if err != nil {
			return 0, err
		}
		for _, c := range cells {
			parts = append(parts, c.Name+"@"+c.ResourceVersion)
		}
	}
	return int64(hashParts(parts) >> 1), nil
}

func (a *Access) Tenants(ctx context.Context) ([]access.Tenant, error) {
	cells, err := a.list(ctx, "tenant")
	if err != nil {
		return nil, err
	}
	var out []access.Tenant
	for _, c := range cells {
		var t tenantJSON
		if err := decode(c, &t); err != nil {
			return nil, err
		}
		out = append(out, access.Tenant{Key: t.Key, Name: t.Name, FlushDir: t.FlushDir, CreatedAt: t.CreatedAt})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (a *Access) Agents(ctx context.Context) ([]access.Agent, error) {
	cells, err := a.list(ctx, "agent")
	if err != nil {
		return nil, err
	}
	var out []access.Agent
	for _, c := range cells {
		var j agentJSON
		if err := decode(c, &j); err != nil {
			return nil, err
		}
		out = append(out, access.Agent(j))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func decode(c mcell.MemoryCell, v any) error {
	e, ok := c.Spec.Data["record"]
	if !ok {
		return fmt.Errorf("access cell %s has no record", c.Name)
	}
	b, err := base64.StdEncoding.DecodeString(e.Bytes)
	if err != nil {
		return fmt.Errorf("access cell %s: %w", c.Name, err)
	}
	return json.Unmarshal(b, v)
}

func (a *Access) put(ctx context.Context, name, kind, title string, rec any) error {
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	cell := &mcell.MemoryCell{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: a.ns, Labels: map[string]string{labelKind: kind}},
		Spec: mcell.MemoryCellSpec{
			ID: name, Kind: "x-ray-" + kind, Scope: "private", Title: title, Content: title, Confidence: "1.0", Status: "active",
			CreatedAt: now(), UpdatedAt: now(),
			Data: map[string]mcell.DataEntry{"record": {Bytes: b64(b), Mime: "application/json"}},
		},
	}
	return upsertCell(ctx, a.c, cell)
}

func (a *Access) PutTenant(ctx context.Context, t access.Tenant) error {
	return a.put(ctx, tenantCell(t.Key), "tenant", t.Key, tenantJSON{Key: t.Key, Name: t.Name, FlushDir: t.FlushDir, CreatedAt: t.CreatedAt})
}

func (a *Access) PutAgent(ctx context.Context, g access.Agent) error {
	return a.put(ctx, agentCell(g.Name), "agent", g.Name, agentJSON(g))
}

// UpdateAgent reads the agent's cell and writes it back with the resource
// version it read, so a write that raced it makes the update conflict; it then
// reads again and applies f to the newer record (client-go's retry, 5 tries).
func (a *Access) UpdateAgent(ctx context.Context, name string, f func(*access.Agent)) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cell mcell.MemoryCell
		if err := a.c.Get(ctx, client.ObjectKey{Namespace: a.ns, Name: agentCell(name)}, &cell); err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Errorf("no agent %q", name)
			}
			return err
		}
		var j agentJSON
		if err := decode(cell, &j); err != nil {
			return err
		}
		g := access.Agent(j)
		f(&g)
		b, err := json.Marshal(agentJSON(g))
		if err != nil {
			return err
		}
		cell.Spec.Data = map[string]mcell.DataEntry{"record": {Bytes: b64(b), Mime: "application/json"}}
		cell.Spec.UpdatedAt = now()
		return a.c.Update(ctx, &cell)
	})
}

type firstAdminJSON struct {
	Hash   string    `json:"hash"`
	UsedAt time.Time `json:"used_at"`
}

// FirstAdminTokenUsed and MarkFirstAdminToken keep a cell per first-admin token
// given out, named by its hash (access.Service reads them at start).
func (a *Access) FirstAdminTokenUsed(ctx context.Context, hash string) (bool, error) {
	var c mcell.MemoryCell
	err := a.c.Get(ctx, client.ObjectKey{Namespace: a.ns, Name: firstAdminCell(hash)}, &c)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}

func (a *Access) MarkFirstAdminToken(ctx context.Context, hash string) error {
	err := a.put(ctx, firstAdminCell(hash), "first-admin", "first-admin token given out", firstAdminJSON{Hash: hash, UsedAt: time.Now().UTC()})
	if apierrors.IsAlreadyExists(err) {
		return nil // another replica recorded the same token first
	}
	return err
}

func (a *Access) del(ctx context.Context, name string) error {
	err := a.c.Delete(ctx, &mcell.MemoryCell{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: a.ns}})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// DeleteTenant removes the tenant and takes it out of every agent's grants.
func (a *Access) DeleteTenant(ctx context.Context, key string) error {
	agents, err := a.Agents(ctx)
	if err != nil {
		return err
	}
	for _, g := range agents {
		var keep []string
		changed := false
		for _, t := range g.Tenants {
			if t == key {
				changed = true
				continue
			}
			keep = append(keep, t)
		}
		if changed {
			g.Tenants = keep
			if err := a.PutAgent(ctx, g); err != nil {
				return err
			}
		}
	}
	return a.del(ctx, tenantCell(key))
}

func (a *Access) DeleteAgent(ctx context.Context, name string) error {
	return a.del(ctx, agentCell(name))
}
