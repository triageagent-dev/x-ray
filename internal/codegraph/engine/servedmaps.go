package engine

// A tenant's map whose file is kept elsewhere (ADR-074): package tenantmaps decides
// which map is served, and nothing here stores or embeds one.

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"
)

// ReadyMap is a map that has been built once and can be served.
type ReadyMap struct {
	head  SnapshotHeader
	bytes []byte
}

// Nodes and Edges are the size of the built graph.
func (m *ReadyMap) Nodes() int { return m.head.Nodes }
func (m *ReadyMap) Edges() int { return m.head.Edges }

// PrepareMap builds snap as tenant's map name, so that a map that cannot be served is
// refused here and not on every search. It calls no embedder.
func (r *Registry) PrepareMap(ctx context.Context, tenant, name string, snap *Snapshot) (*ReadyMap, error) {
	label := OwnedMapLabel(tenant, name)
	snap.Header.Label, snap.Header.Fingerprint, snap.Header.BuiltAt = label, r.fingerprint, time.Now()
	snap.Header.Summary = capSummary(name + ": " + strings.TrimSpace(snap.Header.Summary))
	pending, err := r.prepareOwned(ctx, snap)
	if err != nil {
		return nil, fmt.Errorf("the map cannot be served: %w", err)
	}
	if len(snap.Header.SummaryVec) > 0 && pending > 0 {
		return nil, fmt.Errorf("the map cannot be served: %d of its texts have no vector", pending)
	}
	var b bytes.Buffer // in memory only, so not encrypted
	if err := encodeSnapshot(&b, snap, nil); err != nil {
		return nil, err
	}
	return &ReadyMap{head: snap.Header, bytes: b.Bytes()}, nil
}

// ServeMap serves m in place of what its label named.
func (r *Registry) ServeMap(m *ReadyMap) { r.registerOwned(m.head, m.bytes, nil) }

// DropMap stops serving tenant's map name. Nothing stored is touched.
func (r *Registry) DropMap(tenant, name string) {
	label := OwnedMapLabel(tenant, name)
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := r.entries[label]; e != nil && e.owned {
		delete(r.entries, label)
	}
}
