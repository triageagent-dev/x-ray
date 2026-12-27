//go:build cgo

package main

import (
	"context"
	"path/filepath"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
)

// buildPushMap parses dir into a map with no vectors, calling no embedder.
func buildPushMap(ctx context.Context, name, dir string, followSymlinks bool) (*engine.Snapshot, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	ixr, err := engine.NewIndexerSeeded(ctx, []string{name + "=" + abs}, nil, newLogger("warn"), followSymlinks, nil, true)
	if err != nil {
		return nil, err
	}
	return ixr.SnapshotFor(ctx, name, engine.EmbedFingerprint{}, nil)
}
