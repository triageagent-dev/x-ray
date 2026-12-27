package engine

// A replica that follows a shard (ADR-073) holds the notes of the shard's maps as
// the store has them and writes none of them: another replica does. What it holds
// changes only by FollowMap and ApplyStored. Nothing here calls the embedder for a
// note; the vector comes with it from the store.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/hub"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// ErrFollowed is a write to a map that this replica only follows.
var ErrFollowed = errors.New("another replica writes this map")

// StoredNote is one note as the store has it, or its absence.
type StoredNote struct {
	Rel    string
	Result parser.Result // no nodes: the note is gone
	Vec    []float32     // nil: stored without one
	// Fingerprint names the embedder that made Vec (NotesData.Fingerprints).
	Fingerprint string
}

// FollowMap makes the map label the one in d, whatever was held before, and marks
// it as followed.
func (r *Registry) FollowMap(ctx context.Context, label string, d NotesData) error {
	fresh := &Registry{entries: map[string]*projectEntry{}, embedder: r.embedder, fingerprint: r.fingerprint, logger: r.logger, keys: r.snapshotKeys(), stats: r.stats, searchStats: r.searchStats}
	if err := fresh.registerStoredNotes(ctx, label, &d); err != nil {
		return err
	}
	e := fresh.entries[label]
	e.followed = true
	// Built before it is put in place: a search in between finds the old one.
	if _, err := fresh.loadEntry(ctx, e); err != nil {
		return err
	}
	e.snapshotBytes = nil // the store has it; a followed map is never evicted
	r.mu.Lock()
	r.entries[label] = e
	r.mu.Unlock()
	return nil
}

// ApplyStored brings changes of the store into the map label, which FollowMap has
// put there; a label that is not held yet starts empty.
func (r *Registry) ApplyStored(ctx context.Context, label string, notes []StoredNote) error {
	r.mu.RLock()
	e := r.entries[label]
	r.mu.RUnlock()
	if e == nil {
		d := NotesData{Files: map[string]parser.Result{}, Cache: map[string][]float32{}, Fingerprints: map[string]string{}}
		for _, n := range notes {
			delete(d.Files, n.Rel)
			if len(n.Result.Nodes) > 0 {
				d.Files[n.Rel] = n.Result
				if t := n.text(); t != "" && len(n.Vec) > 0 {
					d.Cache[t], d.Fingerprints[t] = n.Vec, n.Fingerprint
				}
			}
		}
		if len(d.Files) == 0 {
			return nil
		}
		return r.FollowMap(ctx, label, d)
	}
	e.mu.RLock()
	ixr, followed := e.ixr, e.followed
	e.mu.RUnlock()
	if !followed || ixr == nil {
		return fmt.Errorf("map %q is not followed", label)
	}
	if err := ixr.applyStored(notes, r.fingerprint); err != nil {
		return fmt.Errorf("follow %s: %w", label, err)
	}
	left := len(ixr.Graph().Nodes())
	e.mu.Lock()
	e.nodes = left
	e.mu.Unlock()
	if left == 0 {
		r.ForgetMap(label) // the store holds no such map any more
	}
	return nil
}

func (n StoredNote) text() string {
	for _, nd := range n.Result.Nodes {
		if nd.Content != "" {
			return nd.Content
		}
	}
	return ""
}

func (ixr *Indexer) applyStored(notes []StoredNote, own EmbedFingerprint) error {
	ixr.mu.Lock()
	defer ixr.mu.Unlock()
	if len(ixr.repos) != 1 {
		return fmt.Errorf("expected exactly one repo, have %d", len(ixr.repos))
	}
	rs := ixr.repos[0]
	vecs := map[string][]float32{}
	paths := make([]string, 0, len(notes))
	for _, n := range notes {
		paths = append(paths, repoRelPath(rs.label, n.Rel))
		if len(n.Result.Nodes) == 0 {
			delete(rs.files, n.Rel)
			continue
		}
		rs.files[n.Rel] = n.Result
		// A vector of another model of the same size serves until the writer has
		// replaced it, as in registerStoredNotes.
		if t := n.text(); t != "" && len(n.Vec) == own.Dims {
			vecs[t] = n.Vec
			if n.Fingerprint == own.Digest() {
				delete(ixr.stale, t)
			} else {
				if ixr.stale == nil {
					ixr.stale = map[string]string{}
				}
				ixr.stale[t] = n.Fingerprint
			}
		}
	}
	ixr.ix.LoadCache(vecs)
	ixr.buildGraphLocked()
	ixr.ix.Reindex()
	ixr.ix.PruneCache()
	if len(ixr.stale) > 0 {
		kept := ixr.ix.CacheSnapshot()
		maps.DeleteFunc(ixr.stale, func(text, _ string) bool { _, ok := kept[text]; return !ok })
	}
	ixr.lastBuilt = time.Now()
	hub.PublishChange(hub.ChangeEvent{Op: "update", Paths: paths})
	return nil
}

// PrepareNote makes of n what is stored in the map label, with its vector. It keeps
// nothing: the note is held when the store has it and this replica has followed.
func (r *Registry) PrepareNote(ctx context.Context, label string, n Note) (StoredNote, Remembered, error) {
	if strings.TrimSpace(n.Text) == "" {
		return StoredNote{}, Remembered{}, fmt.Errorf("text is required: a note with nothing in it cannot be found again")
	}
	at := time.Now()
	expires := r.expiresAt(n, at)
	rel, res, name := noteResult(n, at, expires)
	out := StoredNote{Rel: rel, Result: res, Fingerprint: r.fingerprint.Digest()}
	vecs, err := r.embedder.EmbedBatch(ctx, []string{out.text()})
	if err != nil {
		return StoredNote{}, Remembered{}, fmt.Errorf("embed the note: %w", err)
	}
	if len(vecs) != 1 {
		return StoredNote{}, Remembered{}, fmt.Errorf("embed the note: %d vectors for one text", len(vecs))
	}
	out.Vec = vecs[0]
	return out, Remembered{Map: label, QN: repoRelPath(label, rel+"::"+name), At: at, Expires: expires}, nil
}

// FollowedNotes is how many notes a followed map holds.
func (r *Registry) FollowedNotes(label string) int {
	if ixr := r.followed(label); ixr != nil {
		return ixr.Graph().Stats().ByKind[memoryKind]
	}
	return 0
}

// FollowedSize is how many notes a followed map holds, the size of their texts, and
// the size of the one saved under key, -1 when there is none.
func (r *Registry) FollowedSize(label, key string) (notes int, size, of int64) {
	of = -1
	ixr := r.followed(label)
	if ixr == nil {
		return 0, 0, of
	}
	for _, n := range ixr.Graph().Nodes() {
		if n.Kind != memoryKind {
			continue
		}
		notes++
		size += int64(len(n.Body))
		if key != "" && n.FilePath == "memory/"+key+".md" {
			of = int64(len(n.Body))
		}
	}
	return notes, size, of
}

func (r *Registry) followed(label string) *Indexer {
	r.mu.RLock()
	e := r.entries[label]
	r.mu.RUnlock()
	if e == nil {
		return nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if !e.followed {
		return nil
	}
	return e.ixr
}

// FindFollowed returns the file and the qualified name of a note of a followed map,
// asked for by one of the two: its qn, or the key it was saved under.
func (r *Registry) FindFollowed(label, qn, key string) (rel, name string, err error) {
	ixr := r.followed(label)
	if ixr == nil {
		return "", "", fmt.Errorf("no map named %q", label)
	}
	if key != "" {
		rel := "memory/" + key + ".md"
		for _, n := range ixr.Graph().Nodes() {
			if n.Kind == memoryKind && n.FilePath == rel {
				return rel, n.QN, nil
			}
		}
		return "", "", fmt.Errorf("no memory %q in map %q", key, label)
	}
	n, ok := ixr.Graph().Get(qn)
	if !ok || n.Kind != memoryKind {
		return "", "", fmt.Errorf("no note %q in map %q (it may have expired or been forgotten already; recall lists what is there)", qn, label)
	}
	return n.FilePath, n.QN, nil
}

// NoteExpired reports whether a stored note's time is over.
func NoteExpired(res parser.Result, now time.Time) bool {
	for _, n := range res.Nodes {
		if t, err := time.Parse(time.RFC3339, n.Attrs[expiresAttr]); err == nil && !t.After(now) {
			return true
		}
	}
	return false
}

// EmbedStored embeds the texts of stored notes and names the embedder. What failed
// is missing from the result.
func (r *Registry) EmbedStored(ctx context.Context, texts []string) (map[string][]float32, string, error) {
	vecs, err := embedEach(ctx, r.embedder, texts)
	return vecs, r.fingerprint.Digest(), err
}

// FingerprintDigest names the embedder of this registry in stored notes.
func (r *Registry) FingerprintDigest() string { return r.fingerprint.Digest() }
