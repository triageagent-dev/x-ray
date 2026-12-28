package xray

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/rs/zerolog"
	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
)

// MapCells keeps a registry level with the graph-carrying cells of a cluster: a graph is
// inline (Data["graph"], base64) or a digest-pinned OCI reference (Data["graphRef"]);
// inline wins when both are present. The memory server feeds it from its reconciler, the
// snapshot server from a list.
type MapCells struct {
	Registry MapRegistrar
	Pull     func(ctx context.Context, namespace, ref string) ([]byte, error)
	Logger   zerolog.Logger

	loading sync.Mutex // one load at a time
	mu      sync.Mutex
	hashes  map[string]string // label → hash of the payload that is registered
	refused map[string]string // label → hash of a payload refused for its name
	owner   map[string]string // cell → label
}

// mapPayload is what a cell's graph is told by: the base64 blob, or the reference.
func mapPayload(cell *mcell.MemoryCell) (payload string, inline bool) {
	if e, ok := cell.Spec.Data[graphDataKey]; ok && e.Bytes != "" {
		return e.Bytes, true
	}
	return strings.TrimSpace(cell.Spec.Data[graphRefDataKey].Bytes), false
}

func mapHash(payload string) string {
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:])
}

// Apply registers the cell's graph, in place of what its label had. A payload that is
// registered already costs nothing: registering makes the routing vector again (an
// embedder call), and a reconciler replays its cells.
func (m *MapCells) Apply(ctx context.Context, cell *mcell.MemoryCell) error {
	payload, inline := mapPayload(cell)
	if payload == "" {
		return nil
	}
	label, h := mapLabelForCell(cell), mapHash(payload)
	m.loading.Lock()
	defer m.loading.Unlock()
	m.mu.Lock()
	if m.owner == nil {
		m.hashes, m.refused, m.owner = map[string]string{}, map[string]string{}, map[string]string{}
	}
	m.owner[cell.Name] = label
	known := m.hashes[label] == h || m.refused[label] == h
	m.mu.Unlock()
	if known {
		return nil
	}
	var raw []byte
	var err error
	if inline {
		if raw, err = base64.StdEncoding.DecodeString(payload); err != nil {
			return fmt.Errorf("decode graph blob: %w", err)
		}
	} else if raw, err = m.Pull(ctx, cell.Namespace, payload); err != nil {
		return err
	}
	// The old graph goes first, so an update leaves no stale one. Its hash goes with it:
	// if the new graph is refused, going back to the old one must load it.
	m.Registry.RemoveSnapshotByLabel(label)
	err = m.Registry.AddSnapshotBytes(ctx, raw)
	m.mu.Lock()
	delete(m.hashes, label)
	delete(m.refused, label)
	switch {
	case err == nil:
		m.hashes[label] = h
	case errors.Is(err, mcpserver.ErrReservedLabel): // an unchanged cell is not pulled and refused again
		m.refused[label] = h
	}
	m.mu.Unlock()
	if err != nil {
		return fmt.Errorf("register map snapshot: %w", err)
	}
	m.Logger.Info().Str("cell", cell.Name).Str("map", label).Int("bytes", len(raw)).Bool("oci", !inline).Msg("map registered from a cell")
	return nil
}

// Pending reports a cell whose referenced graph is not registered yet, because the pull
// failed: it is to be tried again.
func (m *MapCells) Pending(cell *mcell.MemoryCell) bool {
	payload, inline := mapPayload(cell)
	if inline || payload == "" {
		return false
	}
	label, h := mapLabelForCell(cell), mapHash(payload)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hashes[label] != h && m.refused[label] != h
}

// Drop removes the map the named cell carried, unless another cell carries the same
// label. label is for a cell Apply has not seen.
func (m *MapCells) Drop(name, label string) {
	m.mu.Lock()
	seen, ok := m.owner[name]
	m.mu.Unlock()
	if ok {
		label = seen
		m.loading.Lock() // a load in progress ends first, then its map goes
		defer m.loading.Unlock()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.owner, name)
	for _, l := range m.owner {
		if l == label {
			return
		}
	}
	mine := m.hashes[label] != "" || !ok // else it never registered, and a map of that name is somebody else's
	delete(m.hashes, label)
	delete(m.refused, label)
	if mine {
		m.Registry.RemoveSnapshotByLabel(label)
	}
}

// Keep drops the maps of the cells that are not in names.
func (m *MapCells) Keep(names map[string]bool) {
	m.mu.Lock()
	var gone []string
	for name := range m.owner {
		if !names[name] {
			gone = append(gone, name)
		}
	}
	m.mu.Unlock()
	for _, name := range gone {
		m.Drop(name, "")
		m.Logger.Info().Str("cell", name).Msg("map removed: its cell is gone")
	}
}
