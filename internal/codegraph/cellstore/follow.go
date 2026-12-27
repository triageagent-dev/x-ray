package cellstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/rs/zerolog"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

// Follower keeps the maps of the shards this replica holds as the cluster has
// them (ADR-073): it lists the cells of a shard, puts them in the registry, and
// watches for changes from the version of the list. It writes nothing.
type Follower struct {
	c      client.WithWatch
	ns     string
	reg    *engine.Registry
	logger zerolog.Logger
	retry  time.Duration // after a failure, doubled up to a minute

	mu sync.Mutex
	at map[int]string // shard → the version up to which it is followed
}

// ConnectFollower returns a follower of the notes in namespace ns. It makes its
// own client: a list from a cache can be older than what was there before (rule 5).
func ConnectFollower(cfg *rest.Config, ns string, reg *engine.Registry, logger zerolog.Logger) (*Follower, error) {
	sc := runtime.NewScheme()
	if err := mcell.AddToScheme(sc); err != nil {
		return nil, err
	}
	c, err := client.NewWithWatch(cfg, client.Options{Scheme: sc})
	if err != nil {
		return nil, fmt.Errorf("follow notes: %w", err)
	}
	return newFollower(c, ns, reg, logger), nil
}

func newFollower(c client.WithWatch, ns string, reg *engine.Registry, logger zerolog.Logger) *Follower {
	return &Follower{c: c, ns: ns, reg: reg, logger: logger, retry: time.Second, at: map[int]string{}}
}

// holding is what a followed shard has put into the registry.
type holding struct {
	maps  map[string]bool
	cells map[string]noteRef // cell → its note: a mark does not say which one it was
}

type noteRef struct{ label, rel string }

func shardSelector(s int) client.MatchingLabels {
	return client.MatchingLabels{labelKind: "notes", LabelShard: strconv.Itoa(s)}
}

// Has reports whether shard s is held with every change up to version, a cell's
// resourceVersion.
func (f *Follower) Has(s int, version string) bool {
	f.mu.Lock()
	at := f.at[s]
	f.mu.Unlock()
	if at == "" {
		return false
	}
	c, err := resourceversion.CompareResourceVersion(at, version)
	return err == nil && c >= 0
}

func (f *Follower) reached(s int, version string) {
	f.mu.Lock()
	f.at[s] = version
	f.mu.Unlock()
}

// Follow loads shard s, calls loaded once it is held whole, and follows it until
// ctx is done. Then it drops the shard's maps and returns. A failure is tried
// again; until it succeeds the maps stay as they were.
func (f *Follower) Follow(ctx context.Context, s int, loaded func()) {
	held := &holding{maps: map[string]bool{}, cells: map[string]noteRef{}}
	defer func() {
		f.mu.Lock()
		delete(f.at, s)
		f.mu.Unlock()
		for label := range held.maps {
			f.reg.ForgetMap(label)
		}
	}()
	wait := f.retry
	first := true
	for ctx.Err() == nil {
		version, err := f.load(ctx, s, held)
		if err == nil {
			f.reached(s, version)
			if first {
				first = false
				loaded()
			}
			wait = f.retry
			err = f.watch(ctx, s, version, held)
		}
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, errTooOld) {
			continue // the watch cannot go on from here: list again, at once
		}
		f.logger.Warn().Err(err).Int("shard", s).Dur("again_in", wait).Msg("notes: a shard is not followed")
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(2*wait, time.Minute)
	}
}

// load lists the shard and puts what it holds into the registry. The list names no
// version, so the API server answers with what is stored now, and its pages all
// show that one moment.
func (f *Follower) load(ctx context.Context, s int, held *holding) (string, error) {
	maps, cells := map[string]*engine.NotesData{}, map[string]noteRef{}
	cont, version := "", ""
	for {
		var l mcell.MemoryCellList
		if err := f.c.List(ctx, &l, client.InNamespace(f.ns), shardSelector(s), client.Limit(200), client.Continue(cont)); err != nil {
			return "", fmt.Errorf("list shard %d: %w", s, err)
		}
		if version == "" {
			version = l.ResourceVersion
		}
		for i := range l.Items {
			c := &l.Items[i]
			label := c.Annotations[annMap]
			n, blob, _, err := decodeNote(c)
			if err != nil { // one bad cell must not keep a shard from being served
				f.logger.Error().Err(err).Msg("notes: a cell is not readable and is left out")
				continue
			}
			if len(blob) == 0 || label == "" {
				continue
			}
			d := maps[label]
			if d == nil {
				d = &engine.NotesData{Files: map[string]parser.Result{}, Cache: map[string][]float32{}, Fingerprints: map[string]string{}}
				maps[label] = d
			}
			cells[c.Name] = noteRef{label, n.Rel}
			d.Files[n.Rel] = n.Result
			if t := noteText(n.Result); t != "" && n.Vec != nil {
				d.Cache[t], d.Fingerprints[t] = n.Vec, n.Fingerprint
			}
		}
		if cont = l.Continue; cont == "" {
			break
		}
	}
	for label, d := range maps {
		if err := f.reg.FollowMap(ctx, label, *d); err != nil {
			return "", err
		}
		held.maps[label] = true
	}
	for label := range held.maps {
		if maps[label] == nil {
			f.reg.ForgetMap(label)
			delete(held.maps, label)
		}
	}
	held.cells = cells
	return version, nil
}

var errTooOld = errors.New("the version is too old to follow from")

// watch applies changes from version on. It opens the watch again when the server
// ends it, and returns only with an error or when ctx is done.
func (f *Follower) watch(ctx context.Context, s int, version string, held *holding) error {
	for {
		w, err := f.c.Watch(ctx, &mcell.MemoryCellList{}, client.InNamespace(f.ns), shardSelector(s),
			&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: version, AllowWatchBookmarks: true}})
		if err != nil {
			if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) {
				return errTooOld
			}
			return fmt.Errorf("watch shard %d: %w", s, err)
		}
		next, err := f.drain(ctx, s, version, w, held)
		w.Stop()
		if err != nil || ctx.Err() != nil {
			return err
		}
		if next == version { // it ended with nothing: do not ask in a tight loop
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(f.retry / 10):
			}
		}
		version = next
	}
}

// batchMax bounds how many changes are applied at once.
const batchMax = 200

func (f *Follower) drain(ctx context.Context, s int, version string, w watch.Interface, held *holding) (string, error) {
	for {
		var ev watch.Event
		var ok bool
		select {
		case <-ctx.Done():
			return version, nil
		case ev, ok = <-w.ResultChan():
		}
		// Changes that are there already go in together: each application builds the
		// map's graph once.
		changed := map[string][]engine.StoredNote{}
		next, n := version, 0
		for ok {
			if ev.Type == watch.Error {
				err := apierrors.FromObject(ev.Object)
				if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) {
					err = errTooOld
				}
				return version, err
			}
			if c, is := ev.Object.(*mcell.MemoryCell); is {
				next = c.ResourceVersion
				if ev.Type != watch.Bookmark {
					if label, note, ok := f.change(ev.Type, c, held); ok {
						changed[label] = append(changed[label], note)
					}
				}
			}
			if n++; n == batchMax {
				break
			}
			more := false
			select {
			case ev, ok = <-w.ResultChan():
				more = true
			default:
			}
			if !more {
				break
			}
		}
		for label, notes := range changed {
			if err := f.reg.ApplyStored(ctx, label, notes); err != nil {
				return version, err // lists again: what is held may be anything between
			}
			held.maps[label] = true
		}
		if next != version {
			version = next
			f.reached(s, version)
		}
		if !ok {
			return version, nil // the server ended the watch
		}
	}
}

// change is what an event says about a note; ok is false when nothing changes.
func (f *Follower) change(t watch.EventType, c *mcell.MemoryCell, held *holding) (label string, n engine.StoredNote, ok bool) {
	if forgotten(c) || t == watch.Deleted {
		ref, had := held.cells[c.Name]
		delete(held.cells, c.Name)
		return ref.label, engine.StoredNote{Rel: ref.rel}, had
	}
	n, blob, _, err := decodeNote(c)
	if err != nil {
		f.logger.Error().Err(err).Msg("notes: a changed cell is not readable; the note is held as it was")
		return "", n, false
	}
	if label = c.Annotations[annMap]; len(blob) == 0 || label == "" {
		return "", n, false
	}
	held.cells[c.Name] = noteRef{label, n.Rel}
	return label, n, true
}

// FollowerForTest returns a follower on a client of a test, which must answer as the
// API server does (internal/kubetest).
func FollowerForTest(c client.WithWatch, ns string, reg *engine.Registry, logger zerolog.Logger) *Follower {
	f := newFollower(c, ns, reg, logger)
	f.retry = 50 * time.Millisecond
	return f
}
