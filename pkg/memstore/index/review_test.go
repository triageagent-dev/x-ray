package index

import (
	"math"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
)

// An empty vector sets no dimension and makes no block the next ones would join.
func TestCheckDim_RejectsAnEmptyVector(t *testing.T) {
	s := NewCellStore(nil, zerolog.Nop())
	assert.False(t, s.checkDim("a", nil))
	assert.True(t, s.checkDim("b", vec(1, 0, 0)))
	assert.False(t, s.checkDim("c", nil))
}

// A vector with no direction is stored as NaN and is like nothing.
func TestCosineSim_OfAVectorWithNoDirectionIsZero(t *testing.T) {
	nan := float32(math.NaN())
	for _, v := range [][]float32{{0, 0}, {nan, nan}} {
		assert.Zero(t, cosineSim(v, []float32{1, 0}))
		assert.Zero(t, cosineSim([]float32{1, 0}, v))
	}
}
