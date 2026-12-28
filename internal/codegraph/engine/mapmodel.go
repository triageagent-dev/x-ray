package engine

// Whether two machines embed with the same model (ADR-074). A model's name does
// not settle it: it is "nomic" on one and "nomic-embed-text" on another.

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// probeText is the sentence both sides embed.
const probeText = "The quick brown fox signs in with an expired token while the database is restarting."

// sameModel is the least cosine between the two vectors of probeText that counts
// as one model. The Q4 and Q8 builds of nomic-embed-text-v1.5 give 0.93 to 0.96 for
// one sentence (at 256 dimensions), and unlike sentences in one build at most 0.51.
const sameModel = 0.85

// MapModel is what a person who embeds a map must know of the server.
type MapModel struct {
	Fingerprint EmbedFingerprint `json:"fingerprint"`
	Probe       []float32        `json:"probe"` // the server's vector of a fixed sentence
}

// MapModel returns the server's own. The embedder keeps the vector, so asking
// again costs nothing.
func (r *Registry) MapModel(ctx context.Context) (*MapModel, error) {
	if r.embedder == nil {
		return nil, errors.New("this server has no embedder")
	}
	v, err := r.embedder.EmbedQuery(ctx, probeText)
	if err != nil {
		return nil, err
	}
	return &MapModel{Fingerprint: r.fingerprint, Probe: v}, nil
}

// Check embeds the sentence with e and fails when the vector is not the server's.
func (m *MapModel) Check(ctx context.Context, e index.Embedder) error {
	v, err := e.EmbedQuery(ctx, probeText)
	if err != nil {
		return fmt.Errorf("the local embedder: %w", err)
	}
	if len(v) != len(m.Probe) {
		return fmt.Errorf("%w: the local vectors have %d numbers, the server's %d", ErrOtherModel, len(v), len(m.Probe))
	}
	var dot, a, b float64
	for i := range v {
		dot += float64(v[i]) * float64(m.Probe[i])
		a += float64(v[i]) * float64(v[i])
		b += float64(m.Probe[i]) * float64(m.Probe[i])
	}
	if c := dot / math.Sqrt(a*b); !(c >= sameModel) { // also when it is no number
		return fmt.Errorf("%w: the local embedder and the server (%s) make different vectors of the same sentence (cosine %.3f)", ErrOtherModel, m.Fingerprint.Model, c)
	}
	return nil
}

// EmbedMap gives every node of s that has none, and the summary, a vector from e.
func EmbedMap(ctx context.Context, s *Snapshot, fp EmbedFingerprint, e index.Embedder) error {
	if s.Header.Fingerprint != fp {
		s.Body.Cache, s.Header.SummaryVec = nil, nil // of another model
	}
	cache := map[string][]float32{}
	var texts []string
	add := func(n parser.NodeInfo) {
		t := index.NodeText(n)
		if _, seen := cache[t]; seen {
			return
		}
		cache[t] = s.Body.Cache[t]
		if len(cache[t]) != fp.Dims {
			texts = append(texts, t)
		}
	}
	for _, res := range s.Body.Files {
		for _, n := range res.Nodes {
			add(n)
		}
	}
	vecs, err := e.EmbedBatch(ctx, texts)
	if err != nil {
		return err
	}
	for i, t := range texts {
		cache[t] = vecs[i]
	}
	if len(s.Header.SummaryVec) != fp.Dims {
		if s.Header.SummaryVec, err = e.EmbedQuery(ctx, s.Header.Summary); err != nil {
			return err
		}
	}
	s.Header.Fingerprint, s.Header.NoEmbed, s.Body.Cache = fp, false, cache
	return nil
}
