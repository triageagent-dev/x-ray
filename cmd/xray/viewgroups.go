package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/xray"
)

// viewGroups puts every cell of the --view-store files in the group of its
// project, live, as the stand's one-off export (~/.cairn/xray/view/load.py)
// did (--view-projects). A cell's project is the one cairn's link marks give
// it (memory-links.db, a knowledge mark and a project mark on one row); a
// cell with no such mark falls back to load.py's rules: a human cell by the
// journal event its evidence names, an agent cell by the Claude project
// directory in its evidence path. Projects with fewer than viewGroupMin
// active cells share the group "прочее". The groups, their colours and places
// are fixed at start; a cell that arrives later goes to its project's group,
// or "прочее" for a project new since the start. A link mark written after its
// cell moves the cell when the marks are next read (Watch).
type viewGroups struct {
	links   *sql.DB
	version int64
	home    string // the Claude project directory prefix of the home dir

	mu      sync.Mutex
	project map[string]string // knowledge id → project, from the link marks

	journal map[string]string          // event id → project, read at start
	big     map[string]map[string]bool // layer → projects with their own group
	cats    []xray.CategoryConfig
}

const viewGroupMin = 40

// viewLayer is one kind of --view-store file: what its cells are shown as.
type viewLayer struct {
	label, kind, prefix string
	tier, angle0        float64
	colorOffset         int
}

var viewLayers = map[string]viewLayer{
	"human": {label: "Слово владельца", kind: "stable_fact", prefix: "own", tier: 0.5, angle0: 0, colorOffset: 0},
	"agent": {label: "Заметки агентов", kind: "note", prefix: "agent", tier: 0.78, angle0: math.Pi, colorOffset: 5},
}

var viewPalette = []string{"#4ade80", "#38bdf8", "#fb923c", "#a78bfa", "#f472b6", "#fbbf24", "#22d3ee", "#a3e635", "#f87171", "#e879f9", "#818cf8", "#2dd4bf", "#94a3b8"}

const (
	viewOther   = "прочее"
	viewUnknown = "неизвестно"
)

// viewStoreArg is one --view-store value: a file and, with --view-projects,
// its layer ("human=path" or "agent=path").
type viewStoreArg struct{ layer, path string }

func parseViewStore(v string) viewStoreArg {
	if layer, path, ok := strings.Cut(v, "="); ok {
		if _, known := viewLayers[layer]; known {
			return viewStoreArg{layer: layer, path: path}
		}
	}
	return viewStoreArg{path: v}
}

// openViewGroups reads the link marks and journals under root (~/.cairn) and
// counts the active cells of each store's file by project, all read-only.
func openViewGroups(ctx context.Context, root string, stores []viewStoreArg) (*viewGroups, error) {
	home, _ := os.UserHomeDir()
	g := &viewGroups{
		home:    strings.Trim(strings.NewReplacer("/", "-", ".", "-").Replace(home), "-"),
		journal: map[string]string{},
		big:     map[string]map[string]bool{},
	}
	db, err := sql.Open("sqlite", "file:"+filepath.Join(root, "memory-links.db")+"?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(1)")
	if err != nil {
		return nil, fmt.Errorf("view projects: %w", err)
	}
	db.SetMaxOpenConns(1) // data_version is per connection
	g.links = db
	if _, err := g.readLinks(ctx); err != nil {
		db.Close()
		return nil, err
	}
	journals, _ := filepath.Glob(filepath.Join(root, "projects", "*", "journal*.db"))
	for _, f := range journals {
		if err := readJournal(ctx, f, g.journal); err != nil {
			db.Close()
			return nil, err
		}
	}
	counts := map[string]map[string]int{}
	for _, s := range stores {
		if s.layer == "" {
			db.Close()
			return nil, fmt.Errorf("view projects: --view-store %s names no layer (human= or agent=)", s.path)
		}
		if err := g.count(ctx, s, counts); err != nil {
			db.Close()
			return nil, err
		}
	}
	g.categories(counts)
	return g, nil
}

// readLinks reads every project mark of a knowledge id and returns the ids
// whose project changed since the last read. A later mark wins; "unknown" is
// no project.
func (g *viewGroups) readLinks(ctx context.Context) (map[string]bool, error) {
	conn, err := g.links.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("view projects: links: %w", err)
	}
	defer conn.Close()
	var version int64
	if err := conn.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&version); err != nil {
		return nil, fmt.Errorf("view projects: links: %w", err)
	}
	rows, err := conn.QueryContext(ctx, `SELECT k.value, p.value FROM mark k JOIN mark p ON p.row = k.row
		WHERE k.kind = 'knowledge' AND p.kind = 'project' ORDER BY k.row`)
	if err != nil {
		return nil, fmt.Errorf("view projects: links: %w", err)
	}
	defer rows.Close()
	next := map[string]string{}
	for rows.Next() {
		var id, project string
		if err := rows.Scan(&id, &project); err != nil {
			return nil, fmt.Errorf("view projects: links: %w", err)
		}
		if project != "" && project != "unknown" {
			next[id] = project
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("view projects: links: %w", err)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	changed := map[string]bool{}
	for id, p := range next {
		if g.project[id] != p {
			changed[id] = true
		}
	}
	for id := range g.project {
		if _, ok := next[id]; !ok {
			changed[id] = true
		}
	}
	g.project, g.version = next, version
	return changed, nil
}

func readJournal(ctx context.Context, path string, into map[string]string) error {
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(1)")
	if err != nil {
		return fmt.Errorf("view projects: journal %s: %w", path, err)
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT id, project FROM events`)
	if err != nil {
		return nil // not a journal load.py could read either: skipped as it did
	}
	defer rows.Close()
	for rows.Next() {
		var id, project string
		if rows.Scan(&id, &project) == nil {
			if _, ok := into[id]; !ok {
				into[id] = project
			}
		}
	}
	return rows.Err()
}

func (g *viewGroups) count(ctx context.Context, s viewStoreArg, counts map[string]map[string]int) error {
	cells, err := xray.OpenSQLiteCellsReadOnly(s.path)
	if err != nil {
		return fmt.Errorf("view projects: %w", err)
	}
	defer cells.Close()
	loaded, err := cells.Load(ctx)
	if err != nil {
		return fmt.Errorf("view projects: %s: %w", s.path, err)
	}
	if counts[s.layer] == nil {
		counts[s.layer] = map[string]int{}
	}
	for i := range loaded {
		if viewActive(&loaded[i]) {
			counts[s.layer][g.projectOf(s.layer, &loaded[i].Spec)]++
		}
	}
	return nil
}

// categories fixes the groups as load.py did: per layer, biggest first and
// "прочее" last, spread over the layer's half circle.
func (g *viewGroups) categories(counts map[string]map[string]int) {
	for _, layer := range []string{"human", "agent"} {
		c, ok := counts[layer]
		if !ok {
			continue
		}
		big := map[string]bool{}
		size := map[string]int{}
		for p, n := range c {
			if n >= viewGroupMin {
				big[p] = true
				size[p] += n
			} else {
				size[viewOther] += n
			}
		}
		g.big[layer] = big
		names := make([]string, 0, len(size))
		for p := range size {
			names = append(names, p)
		}
		sort.Slice(names, func(i, j int) bool {
			a, b := names[i], names[j]
			if (a == viewOther) != (b == viewOther) {
				return b == viewOther
			}
			if size[a] != size[b] {
				return size[a] > size[b]
			}
			return a < b
		})
		l := viewLayers[layer]
		for i, p := range names {
			g.cats = append(g.cats, xray.CategoryConfig{
				ID:    l.prefix + "-" + p,
				Label: l.label + " · " + p,
				Kind:  l.kind,
				Tag:   l.prefix + ":" + p,
				Color: viewPalette[(i+l.colorOffset)%len(viewPalette)],
				Tier:  l.tier,
				Angle: l.angle0 + (float64(i)+0.5)*math.Pi/float64(len(names)),
			})
		}
	}
}

// Categories are the groups as UI categories.
func (g *viewGroups) Categories() []xray.CategoryConfig { return g.cats }

// Shape is the view shape of a store of layer: an active cell is shown as the
// layer's kind with one tag, its group; any other cell is hidden.
func (g *viewGroups) Shape(layer string) xray.ViewShape {
	l := viewLayers[layer]
	return func(cell *mcell.MemoryCell) bool {
		if !viewActive(cell) {
			return false
		}
		group := g.projectOf(layer, &cell.Spec)
		if !g.big[layer][group] {
			group = viewOther
		}
		cell.Spec.Kind = l.kind
		cell.Spec.Scope = "public"
		cell.Spec.Tags = []string{l.prefix + ":" + group}
		return true
	}
}

func viewActive(cell *mcell.MemoryCell) bool {
	return cell.Spec.Status == "" || cell.Spec.Status == "active"
}

var claudeProjectDir = regexp.MustCompile(`/\.claude/projects/([^/]+)/`)
var expeditionDir = regexp.MustCompile(`cairn-expeditions-(.+)$`)
var workPrefix = regexp.MustCompile(`^(work-p2bid-|work-|ai-)`)

func (g *viewGroups) projectOf(layer string, spec *mcell.MemoryCellSpec) string {
	g.mu.Lock()
	p, ok := g.project[spec.ID]
	g.mu.Unlock()
	if ok {
		return p
	}
	for _, raw := range spec.EvidenceRefs {
		var ref struct{ Kind, Ref string }
		if json.Unmarshal([]byte(raw), &ref) != nil {
			continue
		}
		if layer == "human" {
			if ref.Kind == "journal" {
				if p, ok := g.journal[ref.Ref]; ok {
					return p
				}
			}
			continue
		}
		if m := claudeProjectDir.FindStringSubmatch(ref.Ref); m != nil {
			if e := expeditionDir.FindStringSubmatch(m[1]); e != nil {
				return e[1]
			}
			d := strings.TrimLeft(strings.TrimPrefix(strings.TrimLeft(m[1], "-"), g.home), "-")
			if d = workPrefix.ReplaceAllString(d, ""); d == "" {
				return "домашний каталог"
			}
			return d
		}
	}
	return viewUnknown
}

// Watch reads the link marks again whenever cairn has committed to them, and
// touches the cells whose project changed in every store, so the stores' own
// Watch moves them to their group. Returns when ctx is done.
func (g *viewGroups) Watch(ctx context.Context, every time.Duration, stores []*xray.ViewStore, report func(moved int, err error)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		var cur int64
		err := g.links.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&cur)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			report(0, fmt.Errorf("view projects: links: %w", err))
			continue
		}
		g.mu.Lock()
		same := cur == g.version
		g.mu.Unlock()
		if same {
			continue
		}
		changed, err := g.readLinks(ctx)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return
		}
		if err != nil {
			report(0, err)
			continue
		}
		for _, v := range stores {
			v.Touch(changed)
		}
		report(len(changed), nil)
	}
}

// Close closes the link marks.
func (g *viewGroups) Close() error { return g.links.Close() }

// startViewStores opens every --view-store file into mem, grouped by project
// when projectsRoot is set, and follows the files (and the link marks) every
// poll until ctx is done. A file or a project source that cannot be read at
// start is fatal.
func startViewStores(ctx context.Context, logger zerolog.Logger, mem *xray.MemoryStore, cw *xray.ConfigWatcher, args []viewStoreArg, projectsRoot string, poll time.Duration) {
	var groups *viewGroups
	if projectsRoot != "" {
		var err error
		if groups, err = openViewGroups(ctx, projectsRoot, args); err != nil {
			logger.Fatal().Err(err).Msg("view projects")
		}
		cw.SetCategories(groups.Categories())
		logger.Info().Int("groups", len(groups.Categories())).Msg("view projects grouped")
	}
	var stores []*xray.ViewStore
	for _, a := range args {
		var shape xray.ViewShape
		if groups != nil {
			shape = groups.Shape(a.layer)
		}
		vs, res, err := xray.OpenViewStore(ctx, a.path, mem, shape)
		if vs == nil {
			logger.Fatal().Err(err).Str("path", a.path).Msg("view store")
		}
		logViewSync(logger, a.path, "view store restored", res, err)
		stores = append(stores, vs)
		if poll > 0 {
			path := a.path
			go vs.Watch(ctx, poll, func(res xray.SyncResult, err error) {
				logViewSync(logger, path, "view store synced", res, err)
			})
		}
	}
	if groups != nil && poll > 0 {
		go groups.Watch(ctx, poll, stores, func(changed int, err error) {
			if err != nil {
				logger.Warn().Err(err).Msg("view projects: link marks")
				return
			}
			logger.Debug().Int("changed", changed).Msg("view projects: link marks read")
		})
	}
}
