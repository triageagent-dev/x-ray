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
	"maps"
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
	// annVecFP is the EmbedFingerprint.Digest of the embedder that made the
	// note's data.vec, written in the same update as the vector. It is not the
	// memory server's embedding-fingerprint annotation (ADR-005), whose value
	// also covers the text and the vector: a note's vector is keyed by its
	// text already, and the registry compares this value with its own.
	annVecFP = labelPrefix + "vec-fingerprint"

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
	known map[string]map[string]seenCell // map label → cell name → what this store last read or wrote there
}

// seenCell is what a Notes last read from a cell or wrote to it: the cellHash,
// the vector's fingerprint, and the hash of the note alone, without its vector.
// Sync tells a change of this replica's own (the note differs) from a vector
// embedded again (only the vector or its fingerprint differs) by the last.
type seenCell struct{ hash, fp, note string }

// cellHash is a cell's annHash, over the note and its vector. The fingerprint is
// not in it: a version older than fingerprints writes back, as is, every cell
// whose hash is not this one, over what another replica changed there since.
func cellHash(blob, vec []byte) string { return sum(string(blob) + "\x00" + string(vec)) }

// NewNotes returns a notes store in namespace ns.
func NewNotes(c client.Client, ns string) *Notes {
	return &Notes{c: c, ns: ns, known: map[string]map[string]seenCell{}}
}

func (n *Notes) Close() error { return nil }

func noteCellName(label, rel string) string { return "n-" + sum(label + "\x00" + rel)[:30] }

func mapSelector(label string) client.MatchingLabels {
	return client.MatchingLabels{labelKind: "notes", labelMap: sum(label)[:32]}
}

func (n *Notes) list(ctx context.Context, sel client.ListOption) ([]mcell.MemoryCell, error) {
	var out []mcell.MemoryCell
	cont := ""
	for {
		var l mcell.MemoryCellList
		opts := []client.ListOption{client.InNamespace(n.ns), sel, client.Limit(200)}
		if cont != "" {
			opts = append(opts, client.Continue(cont))
		}
		if err := n.c.List(ctx, &l, opts...); err != nil {
			return nil, err
		}
		out = append(out, l.Items...)
		cont = l.Continue
		if cont == "" {
			return out, nil
		}
	}
}

func (n *Notes) Labels(ctx context.Context) ([]string, error) {
	cells, err := n.list(ctx, client.MatchingLabels{labelKind: "notes"})
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, c := range cells {
		if l := c.Annotations[annMap]; l != "" && !forgotten(&c) {
			seen[l] = true
		}
	}
	out := make([]string, 0, len(seen))
	for l := range seen {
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
	d := &engine.NotesData{Files: map[string]parser.Result{}, Cache: map[string][]float32{}, Fingerprints: map[string]string{}}
	known := map[string]seenCell{}
	for _, c := range cells {
		sn, blob, vb, err := decodeNote(&c)
		if err != nil {
			return nil, err
		}
		if len(blob) == 0 {
			continue
		}
		d.Files[sn.Rel] = sn.Result
		seen := seenCell{hash: c.Annotations[annHash], fp: sn.Fingerprint, note: sum(string(blob))}
		if text := noteText(sn.Result); text != "" && vb != nil {
			d.Cache[text] = sn.Vec
			d.Fingerprints[text] = sn.Fingerprint
		}
		// 2.22.0 and 2.22.1 had the fingerprint in the hash. Such a cell is up to
		// date; without this the first write of the map would update every one.
		if seen.fp != "" && seen.hash == sum(string(blob)+"\x00"+string(vb)+"\x00"+seen.fp) {
			seen.hash = cellHash(blob, vb)
		}
		known[c.Name] = seen
	}
	n.mu.Lock()
	n.known[label] = known
	n.mu.Unlock()
	if len(d.Files) == 0 {
		return nil, nil
	}
	return d, nil
}

// decodeNote reads the note of a cell. A cell without one, the mark of a forgotten
// note, gives no blob. blob is the note as Sync writes it, vb its vector's bytes.
func decodeNote(c *mcell.MemoryCell) (n engine.StoredNote, blob, vb []byte, err error) {
	n.Rel, n.Fingerprint = c.Annotations[annRel], c.Annotations[annVecFP]
	raw, ok := c.Spec.Data["result"]
	if !ok {
		return n, nil, nil, nil
	}
	b, err := base64.StdEncoding.DecodeString(raw.Bytes)
	if err != nil {
		return n, nil, nil, fmt.Errorf("note cell %s: %w", c.Name, err)
	}
	if err := json.Unmarshal(b, &n.Result); err != nil {
		return n, nil, nil, fmt.Errorf("note cell %s: %w", c.Name, err)
	}
	if blob, err = json.Marshal(n.Result); err != nil {
		return n, nil, nil, fmt.Errorf("note cell %s: %w", c.Name, err)
	}
	if v, ok := c.Spec.Data["vec"]; ok {
		if vb, err = base64.StdEncoding.DecodeString(v.Bytes); err != nil {
			return n, nil, nil, fmt.Errorf("note cell %s: %w", c.Name, err)
		}
		n.Vec = decodeVec(vb)
	}
	return n, blob, vb, nil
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

// noteSum is the hash of a note without its vector, as Sync writes the note:
// a result read back is marshalled again, so the two compare equal.
func noteSum(res parser.Result) (string, error) {
	blob, err := json.Marshal(res)
	if err != nil {
		return "", err
	}
	return sum(string(blob)), nil
}

// Sync writes the notes of d that differ from what this store last read or
// wrote. Replicas share the cells and each holds its own copy of the notes,
// so it writes as is only a change of this replica's own: a note whose text
// or attributes differ, a new note, a note gone from d. A note whose only
// change is its vector, embedded again for another model, gets just the
// vector and its fingerprint, and only while its cell still holds the same
// note; a cell another replica deleted or changed keeps what it holds. Then
// no note another replica forgot comes back and none of its edits is undone
// (docs/tla/NotesStore.tla, variant guard-every-flush).
func (n *Notes) Sync(ctx context.Context, label string, d engine.NotesData) error {
	n.mu.Lock()
	known := n.known[label] // nil when never loaded: what is stored is not this process's to remove
	n.mu.Unlock()
	// Every cell this call may have written is known from then on, also when it
	// fails on the way: a later one removes what it no longer holds, and does not
	// write again what already landed.
	held := make(map[string]seenCell, len(d.Files))
	maps.Copy(held, known)
	defer func() {
		n.mu.Lock()
		n.known[label] = held
		n.mu.Unlock()
	}()
	next := make(map[string]struct{}, len(d.Files))
	var vectors []func() error // written last: a cell that refuses one must not hold up the notes changed here
	for rel, res := range d.Files {
		blob, err := json.Marshal(res)
		if err != nil {
			return fmt.Errorf("note %s/%s: %w", label, rel, err)
		}
		text := noteText(res)
		vec, fp := d.Cache[text], ""
		if len(vec) > 0 {
			fp = d.Fingerprints[text]
		}
		h := cellHash(blob, encodeVec(vec))
		name := noteCellName(label, rel)
		note := sum(string(blob))
		next[name] = struct{}{}
		seen, had := known[name]
		if had && seen.hash == h && seen.fp == fp {
			continue
		}
		if had && seen.note == note { // only the vector changed
			vectors = append(vectors, func() error {
				// On an error the cell keeps what it held here, so a later call
				// writes the vector again, by the same rule.
				if err := n.setVector(ctx, name, note, h, vec, fp); err != nil {
					return fmt.Errorf("note %s/%s: %w", label, rel, err)
				}
				held[name] = seenCell{hash: h, fp: fp, note: note}
				return nil
			})
			continue
		}
		cell := n.noteCell(label, rel, res, blob, vec, fp)
		held[name] = seenCell{} // a write can land and still report an error: the next call writes it as is again
		if err := n.upsert(ctx, cell); err != nil {
			return err
		}
		held[name] = seenCell{hash: h, fp: fp, note: note}
	}
	for name := range known {
		if _, ok := next[name]; !ok {
			if err := n.mark(ctx, name); err != nil {
				return err
			}
			delete(held, name)
		}
	}
	var left error
	failed := 0 // in a row: a store that takes none is not asked for all of them
	for _, write := range vectors {
		if err := write(); err == nil {
			failed = 0
		} else if left, failed = err, failed+1; failed == 3 {
			break
		}
	}
	if left != nil {
		return fmt.Errorf("%w: %w", engine.ErrVectorsLeft, left)
	}
	return nil
}

// noteCell is the cell of a note; blob is res as JSON.
func (n *Notes) noteCell(label, rel string, res parser.Result, blob []byte, vec []float32, fp string) *mcell.MemoryCell {
	name := noteCellName(label, rel)
	ann := map[string]string{annHash: cellHash(blob, encodeVec(vec)), annMap: label, annRel: rel}
	if fp != "" {
		ann[annVecFP] = fp
	}
	cell := &mcell.MemoryCell{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: n.ns, Labels: noteLabels(label), Annotations: ann},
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
	return cell
}

func (n *Notes) Delete(ctx context.Context, label string) error {
	cells, err := n.list(ctx, mapSelector(label))
	if err != nil {
		return err
	}
	for i := range cells {
		if err := n.mark(ctx, cells[i].Name); err != nil {
			return err
		}
	}
	n.mu.Lock()
	delete(n.known, label)
	n.mu.Unlock()
	return nil
}

// setVector writes a note's vector, its fingerprint and the cell's hash, and
// nothing else, to the cell name, and only while the cell holds the note whose
// hash is note. A cell that is gone or holds another note is left as it is; one
// that changed between the read and the update (its resource version) is read
// and checked again. It never creates a cell.
func (n *Notes) setVector(ctx context.Context, name, note, h string, vec []float32, fp string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		return n.trySetVector(ctx, name, note, h, vec, fp)
	})
}

func (n *Notes) trySetVector(ctx context.Context, name, note, h string, vec []float32, fp string) error {
	var cur mcell.MemoryCell
	err := n.c.Get(ctx, client.ObjectKey{Namespace: n.ns, Name: name}, &cur)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	raw, ok := cur.Spec.Data["result"]
	if !ok {
		return nil
	}
	b, err := base64.StdEncoding.DecodeString(raw.Bytes)
	if err != nil {
		return nil // not a note this store can read: leave it
	}
	var res parser.Result
	if json.Unmarshal(b, &res) != nil {
		return nil
	}
	if held, err := noteSum(res); err != nil || held != note {
		return nil
	}
	if cur.Annotations == nil {
		cur.Annotations = map[string]string{}
	}
	cur.Annotations[annHash] = h
	if fp != "" {
		cur.Annotations[annVecFP] = fp
	} else {
		delete(cur.Annotations, annVecFP)
	}
	if len(vec) > 0 {
		cur.Spec.Data["vec"] = mcell.DataEntry{Bytes: b64(encodeVec(vec)), Mime: "application/octet-stream"}
	} else {
		delete(cur.Spec.Data, "vec")
	}
	return client.IgnoreNotFound(n.c.Update(ctx, &cur))
}

// upsert creates the cell or replaces its labels, annotations and spec. When
// another replica writes the cell between the read and the write, it reads again
// and writes: a replica's own change is written as is.
func (n *Notes) upsert(ctx context.Context, cell *mcell.MemoryCell) error {
	raced := func(err error) bool { return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) }
	return retry.OnError(retry.DefaultRetry, raced, func() error { return upsertCell(ctx, n.c, cell.DeepCopy()) })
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
	replaceCell(&cur, cell)
	return c.Update(ctx, &cur)
}

// replaceCell gives cur the content of cell.
func replaceCell(cur, cell *mcell.MemoryCell) {
	created := cur.Spec.CreatedAt
	if forgotten(cur) {
		created = cell.Spec.CreatedAt // a note under the name of a forgotten one is a new note
	}
	cur.Labels, cur.Annotations = cell.Labels, cell.Annotations
	cur.Spec = cell.Spec
	cur.Spec.CreatedAt = created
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

type tenantJSON struct {
	Key       string    `json:"key"`
	Name      string    `json:"name,omitempty"`
	FlushDir  string    `json:"flush_dir,omitempty"`
	CreatedAt time.Time `json:"created_at"`

	Life       string             `json:"life,omitempty"`
	MapSources []access.MapSource `json:"map_sources,omitempty"`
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
	sort.Strings(parts)
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.Join(parts, "|")))
	return int64(h.Sum64() >> 1), nil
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
		out = append(out, access.Tenant(t))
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
	cell, err := a.cell(name, kind, title, rec)
	if err != nil {
		return err
	}
	return upsertCell(ctx, a.c, cell)
}

func (a *Access) cell(name, kind, title string, rec any) (*mcell.MemoryCell, error) {
	b, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	return &mcell.MemoryCell{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: a.ns, Labels: map[string]string{labelKind: kind}},
		Spec: mcell.MemoryCellSpec{
			ID: name, Kind: "x-ray-" + kind, Scope: "private", Title: title, Content: title, Confidence: "1.0", Status: "active",
			CreatedAt: now(), UpdatedAt: now(),
			Data: map[string]mcell.DataEntry{"record": {Bytes: b64(b), Mime: "application/json"}},
		},
	}, nil
}

// PutAgentIf stores g when there is no agent of its name, or when replace accepts the
// one there is. Of several replicas that try at once, one succeeds: the create, or
// the update of the version that was read.
func (a *Access) PutAgentIf(ctx context.Context, g access.Agent, replace func(access.Agent) bool) (bool, error) {
	next, err := a.cell(agentCell(g.Name), "agent", g.Name, agentJSON(g))
	if err != nil {
		return false, err
	}
	if err = a.c.Create(ctx, next); err == nil || !apierrors.IsAlreadyExists(err) {
		return err == nil, err
	}
	var cur mcell.MemoryCell
	if err := a.c.Get(ctx, client.ObjectKeyFromObject(next), &cur); err != nil {
		return false, err
	}
	var j agentJSON
	if err := decode(cur, &j); err != nil {
		return false, err
	}
	if !replace(access.Agent(j)) {
		return false, nil
	}
	replaceCell(&cur, next)
	if err := a.c.Update(ctx, &cur); err != nil {
		if apierrors.IsConflict(err) {
			return false, nil // another replica was first
		}
		return false, err
	}
	return true, nil
}

func (a *Access) PutTenant(ctx context.Context, t access.Tenant) error {
	return a.put(ctx, tenantCell(t.Key), "tenant", t.Key, tenantJSON(t))
}

// UpdateTenant changes the tenant's cell on the version it read (access.tenantUpdater).
func (a *Access) UpdateTenant(ctx context.Context, key string, f func(*access.Tenant) error) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cell mcell.MemoryCell
		if err := a.c.Get(ctx, client.ObjectKey{Namespace: a.ns, Name: tenantCell(key)}, &cell); err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Errorf("no tenant %q", key)
			}
			return err
		}
		var j tenantJSON
		if err := decode(cell, &j); err != nil {
			return err
		}
		t := access.Tenant(j)
		if err := f(&t); err != nil {
			return err
		}
		b, err := json.Marshal(tenantJSON(t))
		if err != nil {
			return err
		}
		cell.Spec.Data = map[string]mcell.DataEntry{"record": {Bytes: b64(b), Mime: "application/json"}}
		cell.Spec.UpdatedAt = now()
		return a.c.Update(ctx, &cell)
	})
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
	drop := func(ts []string) ([]string, bool) {
		var keep []string
		changed := false
		for _, t := range ts {
			if t == key {
				changed = true
				continue
			}
			keep = append(keep, t)
		}
		return keep, changed
	}
	for _, g := range agents {
		if _, changed := drop(g.Tenants); !changed {
			continue
		}
		// Change the agent in place, read fresh under a conflict retry: writing
		// back the listed copy whole would undo a rotation or grant another
		// replica made in between, and bring the old token hash back.
		err := a.UpdateAgent(ctx, g.Name, func(cur *access.Agent) { cur.Tenants, _ = drop(cur.Tenants) })
		if err != nil && !strings.Contains(err.Error(), "no agent") {
			return err
		}
	}
	return a.del(ctx, tenantCell(key))
}

func (a *Access) DeleteAgent(ctx context.Context, name string) error {
	return a.del(ctx, agentCell(name))
}
