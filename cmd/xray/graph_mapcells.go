package main

// Maps from the cluster, for `-store cells`: a mental_map cell carries a graph
// inline (Data["graph"], base64) or a digest-pinned OCI reference (Data["graphRef"]),
// as the memory server reads them. The snapshot server has no controller, so it
// lists the cells itself, registers each as an in-memory map, and follows
// changes and deletions.

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/xray"
)

type mapCells struct {
	c          client.Client
	ns         string
	reg        *engine.Registry
	pullSecret string
	logger     zerolog.Logger

	mu     sync.Mutex
	hashes map[string]string // map label → hash of the payload last registered
	owner  map[string]string // cell name → map label it registered
}

func newMapCells(c client.Client, ns string, reg *engine.Registry, pullSecret string, logger zerolog.Logger) *mapCells {
	return &mapCells{c: c, ns: ns, reg: reg, pullSecret: pullSecret, logger: logger, hashes: map[string]string{}, owner: map[string]string{}}
}

// sync lists the namespace's mental_map cells once and brings the registry level
// with them. The store's own cells (notes, tenants, agents) carry a label the
// selector leaves out, so a large notes map is not listed here.
func (m *mapCells) sync(ctx context.Context) (registered int, err error) {
	req, err := labels.NewRequirement("xray.triageagent.dev/store", selection.DoesNotExist, nil)
	if err != nil {
		return 0, err
	}
	var l mcell.MemoryCellList
	if err := m.c.List(ctx, &l, client.InNamespace(m.ns), client.MatchingLabelsSelector{Selector: labels.NewSelector().Add(*req)}); err != nil {
		return 0, err
	}
	seen := map[string]bool{}
	for i := range l.Items {
		cell := &l.Items[i]
		if cell.Spec.Kind != "mental_map" {
			continue
		}
		seen[cell.Name] = true
		label := cell.Spec.Subject
		if label == "" {
			label = cell.Spec.ID
		}
		var payload string
		var load func() ([]byte, error)
		if e, ok := cell.Spec.Data[xray.GraphDataKey]; ok && e.Bytes != "" {
			payload = e.Bytes
			load = func() ([]byte, error) { return base64.StdEncoding.DecodeString(e.Bytes) }
		} else if e, ok := cell.Spec.Data[xray.GraphRefDataKey]; ok && strings.TrimSpace(e.Bytes) != "" {
			payload = strings.TrimSpace(e.Bytes)
			load = func() ([]byte, error) {
				return xray.PullGraphArtifact(ctx, m.c, m.ns, m.pullSecret, payload)
			}
		} else {
			continue
		}
		sum := sha256.Sum256([]byte(payload))
		h := hex.EncodeToString(sum[:])
		m.mu.Lock()
		unchanged := m.hashes[label] == h
		m.mu.Unlock()
		if unchanged {
			registered++
			continue
		}
		raw, err := load()
		if err != nil {
			m.logger.Warn().Err(err).Str("cell", cell.Name).Str("map", label).Msg("map cell: could not load the graph; will retry")
			continue
		}
		// Its hash goes with it: if the new graph is refused, going back to the
		// old one must load it.
		m.reg.RemoveSnapshotByLabel(label)
		m.mu.Lock()
		delete(m.hashes, label)
		m.mu.Unlock()
		if err := m.reg.AddSnapshotBytes(ctx, raw); err != nil {
			if errors.Is(err, engine.ErrReservedLabel) {
				// Refused for its name: remember this payload, so an unchanged
				// cell is not pulled and refused again every pass.
				m.mu.Lock()
				m.hashes[label] = h
				m.mu.Unlock()
			}
			m.logger.Warn().Err(err).Str("cell", cell.Name).Str("map", label).Msg("map cell: not registered")
			continue
		}
		m.mu.Lock()
		m.hashes[label] = h
		m.owner[cell.Name] = label
		m.mu.Unlock()
		registered++
		m.logger.Info().Str("cell", cell.Name).Str("map", label).Int("bytes", len(raw)).Bool("oci", strings.HasPrefix(payload, "sha") || strings.Contains(payload, "@sha256:")).Msg("map registered from a cell")
	}
	// A cell that is gone takes its map with it.
	m.mu.Lock()
	for name, label := range m.owner {
		if !seen[name] {
			m.reg.RemoveSnapshotByLabel(label)
			delete(m.hashes, label)
			delete(m.owner, name)
			m.logger.Info().Str("cell", name).Str("map", label).Msg("map removed: its cell is gone")
		}
	}
	m.mu.Unlock()
	return registered, nil
}

// run syncs now and then every interval until ctx is done.
func (m *mapCells) run(ctx context.Context, every time.Duration) {
	for {
		if _, err := m.sync(ctx); err != nil && ctx.Err() == nil {
			m.logger.Warn().Err(err).Msg("map cells: listing failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

var _ = fmt.Sprintf
