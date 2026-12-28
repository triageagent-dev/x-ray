package main

// Maps from the cluster, for `-store cells`: a mental_map cell carries a graph
// inline (Data["graph"], base64) or a digest-pinned OCI reference (Data["graphRef"]),
// as the memory server reads them. The snapshot server has no controller, so it
// lists the cells itself, registers each as an in-memory map, and follows
// changes and deletions.

import (
	"context"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"

	"github.com/rs/zerolog"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/xray"
)

type mapCells struct {
	c      client.Client
	ns     string
	maps   *xray.MapCells
	logger zerolog.Logger
}

func newMapCells(c client.Client, ns string, reg *engine.Registry, pullSecret string, logger zerolog.Logger) *mapCells {
	return &mapCells{c: c, ns: ns, logger: logger, maps: &xray.MapCells{Registry: reg, Logger: logger,
		Pull: func(ctx context.Context, ns, ref string) ([]byte, error) {
			return xray.PullGraphArtifact(ctx, c, ns, pullSecret, ref)
		}}}
}

// sync lists the namespace's mental_map cells once and brings the registry level
// with them. The store's own cells (notes, tenants, agents) carry a label the
// selector leaves out, so a large notes map is not listed here.
func (m *mapCells) sync(ctx context.Context) error {
	req, err := labels.NewRequirement("xray.triageagent.dev/store", selection.DoesNotExist, nil)
	if err != nil {
		return err
	}
	var l mcell.MemoryCellList
	if err := m.c.List(ctx, &l, client.InNamespace(m.ns), client.MatchingLabelsSelector{Selector: labels.NewSelector().Add(*req)}); err != nil {
		return err
	}
	seen := map[string]bool{}
	for i := range l.Items {
		cell := &l.Items[i]
		if cell.Spec.Kind != "mental_map" {
			continue
		}
		seen[cell.Name] = true
		if err := m.maps.Apply(ctx, cell); err != nil {
			m.logger.Warn().Err(err).Str("cell", cell.Name).Msg("map cell: not registered; will retry")
		}
	}
	m.maps.Keep(seen)
	return nil
}

// run syncs now and then every interval until ctx is done.
func (m *mapCells) run(ctx context.Context, every time.Duration) {
	for {
		if err := m.sync(ctx); err != nil && ctx.Err() == nil {
			m.logger.Warn().Err(err).Msg("map cells: listing failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}
