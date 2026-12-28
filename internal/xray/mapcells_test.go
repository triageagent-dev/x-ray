package xray

import (
	"context"
	"errors"
	"testing"

	"github.com/rs/zerolog"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
)

// refusing is a registry that refuses every graph for its name.
type refusing struct{ added, removed int }

func (r *refusing) AddSnapshotBytes(context.Context, []byte) error {
	r.added++
	return mcpserver.ErrReservedLabel
}
func (r *refusing) RemoveSnapshotByLabel(string) { r.removed++ }

// A cell refused for its label is not loaded again while it is unchanged, and when it
// goes the map that has the name stays.
func TestMapCells_ARefusedCellIsLeftAlone(t *testing.T) {
	ctx, reg := context.Background(), &refusing{}
	m := &MapCells{Registry: reg, Logger: zerolog.Nop()}
	cell := graphCell("mem.acme", "squat", []byte("planted"))
	if err := m.Apply(ctx, cell); !errors.Is(err, mcpserver.ErrReservedLabel) {
		t.Fatal(err)
	}
	if err := m.Apply(ctx, cell); err != nil || reg.added != 1 {
		t.Fatalf("%v, tried %d times", err, reg.added)
	}
	before := reg.removed
	m.Keep(nil)
	if reg.removed != before {
		t.Fatal("a refused cell took somebody else's map with it")
	}
}
