package cellstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/shard"
)

var (
	// ErrNotSaved is a write that did not happen.
	ErrNotSaved = errors.New("nothing was saved")
	// ErrMaybeSaved is a write that may be stored, but that nobody confirmed. Saving
	// the same note under the same name again is safe.
	ErrMaybeSaved = errors.New("it may or may not be saved")
)

const (
	writeTries  = 5
	writeWithin = 45 * time.Second // longer than it takes to replace a reader that died
)

// Primary tells a Writer whether it may write, and waits until a write is seen
// (shard.Replica).
type Primary interface {
	// Begin starts a write; a planned hand-over of the shard waits until end is called.
	Begin(s int) (end func(), ok bool)
	Writes(s int) bool
	Confirm(ctx context.Context, s int, version string) error
}

// Writer is a mcpserver.Rememberer for the shards this replica is the primary of
// (ADR-073). It writes to the cluster first; the notes in memory change when the
// change comes back through the Follower, here as on the readers.
type Writer struct {
	n      *Notes
	reg    *engine.Registry
	p      Primary
	logger zerolog.Logger

	mu    sync.Mutex
	notes map[string]*noteLock // cell → one write at a time
}

type noteLock struct {
	ch    chan struct{}
	users int
}

// NewWriter returns a writer over the client of f, which reads from the API server.
func NewWriter(f *Follower, p Primary) *Writer {
	return &Writer{n: NewNotes(f.c, f.ns), reg: f.reg, p: p, logger: f.logger, notes: map[string]*noteLock{}}
}

type wantedKey struct{}

// WithWanted returns a context for a write that came over another replica: before the
// cluster is changed, wanted is asked whether the caller still waits for it. A request
// can lie on a broken connection for long, and arrive after its caller was told that
// nobody knows, and has saved something newer. The question is asked under the note's
// lock, so a newer write of the same note comes after this one or stops it.
func WithWanted(ctx context.Context, wanted func(context.Context) bool) context.Context {
	return context.WithValue(ctx, wantedKey{}, wanted)
}

// ErrNotWanted is a write that was not done because its caller waits no more, or could not
// be asked.
var ErrNotWanted = errors.New("the replica it came through could not be asked for it")

func (w *Writer) lock(ctx context.Context, cell string) (unlock func(), err error) {
	w.mu.Lock()
	l := w.notes[cell]
	if l == nil {
		l = &noteLock{ch: make(chan struct{}, 1)}
		w.notes[cell] = l
	}
	l.users++
	w.mu.Unlock()
	leave := func() {
		w.mu.Lock()
		if l.users--; l.users == 0 {
			delete(w.notes, cell)
		}
		w.mu.Unlock()
	}
	select {
	case l.ch <- struct{}{}:
		return func() { <-l.ch; leave() }, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}

// change writes one cell on the condition that it is still what was read. edit
// changes cur, which is nil when there is no cell, and returns what to store, or
// nil when there is nothing to do: then the version is "" and there is nothing to
// confirm. What a caller is told is done must be a change of the cell, or a write
// sent earlier could still land after it.
func (w *Writer) change(ctx context.Context, s int, name string, edit func(cur *mcell.MemoryCell) (*mcell.MemoryCell, error)) (version string, err error) {
	for range writeTries {
		cur := &mcell.MemoryCell{}
		err := w.n.c.Get(ctx, client.ObjectKey{Namespace: w.n.ns, Name: name}, cur)
		if apierrors.IsNotFound(err) {
			cur = nil
		} else if err != nil {
			return "", fmt.Errorf("%w: %w", ErrNotSaved, err)
		}
		next, err := edit(cur)
		if err != nil {
			return "", err
		}
		if next == nil {
			return "", nil
		}
		if wanted, ok := ctx.Value(wantedKey{}).(func(context.Context) bool); ok && !wanted(ctx) {
			return "", fmt.Errorf("%w: %w", ErrNotSaved, ErrNotWanted)
		}
		// Asked after the read: a replica that was paused before it, while another took
		// the shard over, finds out here. One that is paused after this finds the cell
		// changed, or changes what nobody else has touched.
		if !w.p.Writes(s) {
			return "", fmt.Errorf("%w: %w", ErrNotSaved, shard.ErrNotPrimary)
		}
		if cur == nil {
			err = w.n.c.Create(ctx, next)
		} else {
			err = w.n.c.Update(ctx, next)
		}
		switch {
		case err == nil:
			return next.ResourceVersion, nil
		case apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) || apierrors.IsNotFound(err):
			continue // a former primary, or a person, wrote it: look again
		case apierrors.IsInvalid(err) || apierrors.IsForbidden(err) || apierrors.IsBadRequest(err) || apierrors.IsRequestEntityTooLargeError(err) || apierrors.IsTooManyRequests(err):
			return "", fmt.Errorf("%w: %w", ErrNotSaved, err)
		default:
			return "", fmt.Errorf("%w: %w", ErrMaybeSaved, err)
		}
	}
	return "", fmt.Errorf("%w: the note was changed by others all the time", ErrNotSaved)
}

func (w *Writer) confirm(ctx context.Context, s int, version string) error {
	if err := w.p.Confirm(ctx, s, version); err != nil {
		return fmt.Errorf("%w: %w", ErrMaybeSaved, err)
	}
	return nil
}

// Remember saves n and returns when every replica that answers searches has it.
func (w *Writer) Remember(ctx context.Context, label string, n mcpserver.Note) (mcpserver.Remembered, error) {
	s := ShardOf(label)
	if !w.p.Writes(s) {
		return mcpserver.Remembered{}, fmt.Errorf("%w: %w", ErrNotSaved, shard.ErrNotPrimary)
	}
	ctx, cancel := context.WithTimeout(ctx, writeWithin)
	defer cancel()
	note, out, err := w.reg.PrepareNote(ctx, label, n)
	if err != nil {
		return mcpserver.Remembered{}, fmt.Errorf("%w: %w", ErrNotSaved, err)
	}
	blob, err := json.Marshal(note.Result)
	if err != nil {
		return mcpserver.Remembered{}, fmt.Errorf("%w: %w", ErrNotSaved, err)
	}
	name := noteCellName(label, note.Rel)
	unlock, err := w.lock(ctx, name)
	if err != nil {
		return mcpserver.Remembered{}, fmt.Errorf("%w: %w", ErrNotSaved, err)
	}
	defer unlock()
	end, ok := w.p.Begin(s)
	if !ok {
		return mcpserver.Remembered{}, fmt.Errorf("%w: %w", ErrNotSaved, shard.ErrNotPrimary)
	}
	defer end()
	version, err := w.change(ctx, s, name, func(cur *mcell.MemoryCell) (*mcell.MemoryCell, error) {
		cell := w.n.noteCell(label, note.Rel, note.Result, blob, note.Vec, note.Fingerprint)
		if cur == nil {
			return cell, nil
		}
		replaceCell(cur, cell)
		return cur, nil
	})
	if err != nil {
		return mcpserver.Remembered{}, err
	}
	if err := w.confirm(ctx, s, version); err != nil {
		return mcpserver.Remembered{}, err
	}
	out.Notes = w.reg.FollowedNotes(label)
	return out, nil
}

// Forget removes the note qn and returns when no replica finds it any more.
func (w *Writer) Forget(ctx context.Context, label, qn string) (mcpserver.Forgotten, error) {
	qn = strings.TrimSpace(qn)
	if qn == "" {
		return mcpserver.Forgotten{}, fmt.Errorf("qn is required")
	}
	return w.forget(ctx, label, qn, "")
}

// ForgetKey removes the note saved under key.
func (w *Writer) ForgetKey(ctx context.Context, label, key string) (mcpserver.Forgotten, error) {
	key = strings.TrimSpace(key)
	if key == "" {
		return mcpserver.Forgotten{}, fmt.Errorf("key is required")
	}
	return w.forget(ctx, label, "", key)
}

func (w *Writer) forget(ctx context.Context, label, qn, key string) (mcpserver.Forgotten, error) {
	s := ShardOf(label)
	if !w.p.Writes(s) {
		return mcpserver.Forgotten{}, fmt.Errorf("%w: %w", ErrNotSaved, shard.ErrNotPrimary)
	}
	rel, qn, err := w.reg.FindFollowed(label, qn, key)
	if err != nil {
		return mcpserver.Forgotten{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, writeWithin)
	defer cancel()
	if err := w.remove(ctx, s, noteCellName(label, rel), nil); err != nil {
		return mcpserver.Forgotten{}, err
	}
	return mcpserver.Forgotten{Map: label, QN: qn, Notes: w.reg.FollowedNotes(label)}, nil
}

// remove leaves a mark in place of the note, if only allows it (nil: always).
func (w *Writer) remove(ctx context.Context, s int, name string, only func(engine.StoredNote) bool) error {
	unlock, err := w.lock(ctx, name)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrNotSaved, err)
	}
	defer unlock()
	end, ok := w.p.Begin(s)
	if !ok {
		return fmt.Errorf("%w: %w", ErrNotSaved, shard.ErrNotPrimary)
	}
	defer end()
	version, err := w.change(ctx, s, name, func(cur *mcell.MemoryCell) (*mcell.MemoryCell, error) {
		if cur == nil {
			return nil, nil
		}
		if only != nil {
			if n, blob, _, err := decodeNote(cur); err != nil || len(blob) == 0 || !only(n) {
				return nil, nil
			}
		}
		// A note that is forgotten already is marked once more: only a change of the
		// cell stops a save that was sent before and is still on its way.
		makeMark(cur)
		return cur, nil
	})
	if err != nil || version == "" {
		return err
	}
	return w.confirm(ctx, s, version)
}

// Tend removes the expired notes of shard s and embeds those whose vector is
// missing or of another model, if this replica is its primary. It reads the shard
// from the cluster: a follower hides an expired note, and does not say so.
func (w *Writer) Tend(ctx context.Context, s int, at time.Time) error {
	if !w.p.Writes(s) {
		return nil
	}
	cells, err := w.n.list(ctx, shardSelector(s))
	if err != nil {
		return err
	}
	own := w.reg.FingerprintDigest()
	var left error
	type pending struct{ cell, note, text string }
	var embed []pending
	var texts []string
	for i := range cells {
		n, blob, vb, err := decodeNote(&cells[i])
		if err != nil || len(blob) == 0 {
			continue
		}
		if engine.NoteExpired(n.Result, at) {
			// A note saved again meanwhile, with a new time, stays.
			if err := w.remove(ctx, s, cells[i].Name, func(n engine.StoredNote) bool { return engine.NoteExpired(n.Result, at) }); err != nil {
				left = err // the others are not held up by one
			}
			continue
		}
		if text := noteText(n.Result); text != "" && (vb == nil || n.Fingerprint != own) {
			embed = append(embed, pending{cells[i].Name, sum(string(blob)), text})
			texts = append(texts, text)
		}
	}
	if len(texts) == 0 {
		return left
	}
	vecs, fp, failed := w.reg.EmbedStored(ctx, texts)
	for _, p := range embed {
		vec := vecs[p.text]
		if vec == nil {
			continue
		}
		if err := w.vector(ctx, s, p.cell, p.note, vec, fp); err != nil {
			left = err
		}
	}
	return errors.Join(left, failed)
}

// vector gives a note its vector while the cell still holds that note.
func (w *Writer) vector(ctx context.Context, s int, name, note string, vec []float32, fp string) error {
	unlock, err := w.lock(ctx, name)
	if err != nil {
		return err
	}
	defer unlock()
	_, err = w.change(ctx, s, name, func(cur *mcell.MemoryCell) (*mcell.MemoryCell, error) {
		if cur == nil {
			return nil, nil
		}
		_, blob, _, err := decodeNote(cur)
		if err != nil || len(blob) == 0 || sum(string(blob)) != note {
			return nil, nil
		}
		cur.Annotations[annHash], cur.Annotations[annVecFP] = cellHash(blob, encodeVec(vec)), fp
		cur.Spec.Data["vec"] = mcell.DataEntry{Bytes: b64(encodeVec(vec)), Mime: "application/octet-stream"}
		return cur, nil
	})
	return err // not confirmed: a reader finds the note without it
}
