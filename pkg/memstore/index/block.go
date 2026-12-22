package index

import (
	"container/heap"
	"math"
	"slices"
	"sort"
)

// SharedTag marks a cell as visible to every partition, whatever its own.
const SharedTag = "shared"

// blockKey is the block a cell lives in: its partition's, or the common block
// for a cell of no partition and for a shared one.
func blockKey(doc *IndexEntry) string {
	if slices.Contains(doc.Tags, SharedTag) {
		return ""
	}
	return doc.Partition
}

// block holds the cells of one partition. Their vectors lie one after another in
// one slice, each scaled to length 1, so comparing a query with all of them is
// one pass over adjacent memory with one multiplication per number. A change
// overwrites one row and a delete moves the last row into the gap, so nothing is
// ever rebuilt and a search sees every change at once.
type block struct {
	dim  int
	vecs []float32
	docs []IndexEntry
	rows map[string]int
}

func newBlock(dim int) *block { return &block{dim: dim, rows: make(map[string]int)} }

func (b *block) vec(row int) []float32 { return b.vecs[row*b.dim : (row+1)*b.dim : (row+1)*b.dim] }

func (b *block) put(doc IndexEntry, embedding []float32) {
	row, ok := b.rows[doc.ID]
	if !ok {
		row = len(b.docs)
		b.rows[doc.ID] = row
		b.docs = append(b.docs, doc)
		b.vecs = append(b.vecs, embedding...)
	} else {
		b.docs[row] = doc
		copy(b.vec(row), embedding)
	}
	normalize(b.vec(row))
}

func (b *block) remove(id string) bool {
	row, ok := b.rows[id]
	if !ok {
		return false
	}
	last := len(b.docs) - 1
	if row != last {
		b.docs[row] = b.docs[last]
		copy(b.vec(row), b.vec(last))
		b.rows[b.docs[row].ID] = row
	}
	b.docs[last] = IndexEntry{} // let go of its strings
	b.docs, b.vecs = b.docs[:last], b.vecs[:last*b.dim]
	delete(b.rows, id)
	if cap(b.docs) > 64 && len(b.docs) < cap(b.docs)/4 {
		b.docs, b.vecs = slices.Clone(b.docs), slices.Clone(b.vecs)
	}
	return true
}

// normalize scales v to length 1. A vector with no direction (all zeros, or a
// number that is not finite) becomes NaN: it has no similarity to anything, and
// every score made of it says so.
func normalize(v []float32) {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	scale := float32(1 / math.Sqrt(sum))
	if sum == 0 || math.IsInf(sum, 0) || math.IsNaN(sum) {
		scale = float32(math.NaN())
	}
	for i := range v {
		v[i] *= scale
	}
}

// dot is the inner product of two vectors of the same length: the cosine of two
// scaled ones. Four sums at a time, so the processor need not wait for one
// addition before it starts the next.
func dot(a, b []float32) float32 {
	b = b[:len(a)]
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+8 <= len(a); i += 8 {
		x, y := a[i:i+8:i+8], b[i:i+8:i+8]
		s0 += x[0]*y[0] + x[4]*y[4]
		s1 += x[1]*y[1] + x[5]*y[5]
		s2 += x[2]*y[2] + x[6]*y[6]
		s3 += x[3]*y[3] + x[7]*y[7]
	}
	for ; i < len(a); i++ {
		s0 += a[i] * b[i]
	}
	return s0 + s1 + s2 + s3
}

// scan is what a search asks of the blocks.
type scan struct {
	topK int // all when not positive
	kind string
	// keep, when set, decides whether the caller may have a cell. It is asked
	// only of a cell that would take a place, so it may be slow.
	keep func(*IndexEntry) bool
}

// hit is a cell and its cosine to the query. doc points into a block.
type hit struct {
	doc *IndexEntry
	vec []float32
	cos float32
}

// ahead orders hits best first with NaN last: a NaN loses every comparison, so at
// the root of the heap it would never leave. Equal ones (templated texts embed
// alike) go to the newer cell, then to the lower id, so one search has one answer.
func ahead(a, b *hit) bool {
	aNaN, bNaN := a.cos != a.cos, b.cos != b.cos
	switch {
	case aNaN != bNaN:
		return bNaN
	case !aNaN && a.cos != b.cos:
		return a.cos > b.cos
	case !a.doc.Timestamp.Equal(b.doc.Timestamp):
		return a.doc.Timestamp.After(b.doc.Timestamp)
	}
	return a.doc.ID < b.doc.ID
}

// hitHeap is a min-heap: its root is the weakest hit kept.
type hitHeap []hit

func (h hitHeap) Len() int           { return len(h) }
func (h hitHeap) Less(i, j int) bool { return ahead(&h[j], &h[i]) }
func (h hitHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *hitHeap) Push(x any)        { *h = append(*h, x.(hit)) }
func (h *hitHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// scanBlocks is the hits of q over blocks, best first. The caller holds the read
// lock for as long as it uses them.
func scanBlocks(q []float32, blocks []*block, sc scan) []hit {
	q = slices.Clone(q)
	normalize(q)
	var top hitHeap
	for _, b := range blocks {
		if len(q) != b.dim {
			continue
		}
		for row := range b.docs {
			h := hit{doc: &b.docs[row], vec: b.vec(row)}
			if sc.kind != "" && h.doc.Kind != sc.kind {
				continue
			}
			h.cos = dot(q, h.vec)
			full := sc.topK > 0 && len(top) == sc.topK
			if full && !ahead(&h, &top[0]) {
				continue
			}
			if sc.keep != nil && !sc.keep(h.doc) {
				continue
			}
			switch {
			case sc.topK <= 0:
				top = append(top, h)
			case full:
				top[0] = h
				heap.Fix(&top, 0)
			default:
				heap.Push(&top, h)
			}
		}
	}
	sort.Slice(top, func(i, j int) bool { return ahead(&top[i], &top[j]) })
	return top
}

// results copies hits out of their blocks. The score of a cosine c is 0.75+c/4,
// the scale every caller's thresholds are set on.
func results(hits []hit) []CellSearchResult {
	if len(hits) == 0 {
		return nil
	}
	out := make([]CellSearchResult, len(hits))
	for i, h := range hits {
		out[i] = CellSearchResult{Document: *h.doc, Score: 0.75 + h.cos/4}
	}
	return out
}
