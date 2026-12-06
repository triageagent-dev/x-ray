package index

import (
	"context"
	"testing"

	"github.com/rs/zerolog"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/graph"
)

// A map with no vector at all (a tenant whose every note was forgotten) is searched without a panic.
func TestSearch_AMapWithNoVectorsDoesNotPanic(t *testing.T) {
	ix := New(graph.New(), &statsStubEmbedder{queryVec: []float32{1, 0, 0, 0}}, zerolog.Nop())
	if err := ix.Build(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := ix.Search(context.Background(), "anything", nil, "", Select{}, 5); err != nil {
		t.Fatal(err)
	}
}
