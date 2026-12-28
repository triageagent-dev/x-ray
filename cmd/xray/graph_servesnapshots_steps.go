package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/rs/zerolog"
	"sigs.k8s.io/controller-runtime/pkg/client"

	tenantacc "github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/cellstore"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/hub"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantadmin"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/ui"
	buildinfo "github.com/triageagent-dev/x-ray/v2/internal/version"
)

// mapServer is `xray graph serve-snapshots` while it is put together: its options, and
// what each step of buildServeSnapshots adds.
type mapServer struct {
	*snapshotOptions
	logger  zerolog.Logger
	tls     *tls.Config
	keys    engine.SnapshotKeys
	guard   httpguard.Config
	noteTTL time.Duration

	reg        *engine.Registry
	registered int // maps found at start

	kind        string // of the store: "", sqlite or cells
	store       engine.NotesStore
	access      *tenantacc.Service // nil without a store
	cells       client.Client      // with -store cells
	cellNS      string
	localOpen   bool                    // a loopback server without sign-in
	hideTenants func(label string) bool // what pages show without sign-in; nil: everything

	memory, plainMemory mcpserver.Rememberer // of the tenants, and of the plain /mcp
	closers             []func()
}

func (m *mapServer) closeAll() {
	for i := len(m.closers) - 1; i >= 0; i-- {
		m.closers[i]()
	}
}

func (m *mapServer) loadTLS() error {
	if m.tlsDir != "" {
		var err error
		if m.tls, err = httpguard.ServerTLS(m.tlsDir, m.tlsClient, func(err error) {
			m.logger.Error().Err(err).Msg("tls: the renewed certificate cannot be used; the old one is still served")
		}); err != nil {
			return fmt.Errorf("-tls-dir: %w", err)
		}
		m.logger.Info().Str("dir", m.tlsDir).Bool("clientCert", m.tlsClient).Msg("tls: serving HTTPS")
	} else if m.tlsClient {
		return fmt.Errorf("-tls-require-client-cert needs -tls-dir")
	}
	return nil
}

// setGuard decides who may call: the sign-in flags, and whether the server is local and open.
func (m *mapServer) setGuard() error {
	var err error
	if m.guard, err = m.sign.configAuth(m.addr, m.logger, m.requireToken); err != nil {
		return err
	}
	// Local and open: no auth mode, a loopback address, and no other Host
	// accepted. -allowed-hosts means something other than this machine's own
	// clients reaches the port (a reverse proxy, a tunnel), so the tenant path
	// alone no longer names the caller (audit T6).
	var foreignHosts []string
	for _, h := range m.guard.AllowedHosts {
		if !loopbackHost(h) {
			foreignHosts = append(foreignHosts, h)
		}
	}
	m.localOpen = !m.requireToken && httpguard.IsLoopback(m.addr) && len(foreignHosts) == 0
	if !m.requireToken && httpguard.IsLoopback(m.addr) && !m.localOpen {
		m.logger.Warn().Strs("allowedHosts", foreignHosts).Msg("tenancy: not local and open, because -allowed-hosts names hosts beyond this machine; tenant paths need an agent token and the UI hides tenant memory")
	}
	return nil
}

// openRegistry makes the registry that serves the maps, still empty.
func (m *mapServer) openRegistry(ctx context.Context) error {
	embedder, err := index.NewEmbedder(ctx, m.endpoint, m.model, m.dims, m.maxInputChars, m.logger)
	if err != nil {
		return fmt.Errorf("embedder: %w", err)
	}
	embedder.SetMaxInputTokens(m.maxInputTokens)
	fp := engine.EmbedFingerprint{Model: m.model, Dims: m.dims, MaxInputChars: m.maxInputChars, MaxInputTokens: m.maxInputTokens}

	if m.noteTTL, err = mcpserver.ParseTTL(m.memoryTTL); err != nil {
		return fmt.Errorf("-memory-ttl: %w", err)
	}

	graphTTL := time.Duration(m.graphTTLMin) * time.Minute
	m.reg = engine.NewRegistry(embedder, fp, m.fanout, graphTTL, m.writable, m.logger)
	m.reg.SetSnapshotDir(m.snapDir) // where a memory map created by remember is written
	m.reg.SetMemoryTTL(m.noteTTL)
	m.reg.SetSnapshotKeys(m.keys)
	m.logKeys()
	return nil
}

func (m *mapServer) logKeys() {
	// The key reads, the recipient writes (engine/snapshotkeys.go). Say which
	// of the two this process has, because the difference decides what the
	// session notes map looks like on disk after the first remember.
	if m.keys.CanDecrypt() {
		m.logger.Info().Str("key", m.keys.KeyPath()).Str("identityRecipient", m.keys.IdentityRecipient()).
			Msg("snapshots: key loaded (reads encrypted maps; encrypted maps stay encrypted on flush; plaintext maps stay plaintext)")
	}
	if m.keys.Encrypts() {
		m.logger.Info().Str("recipient", m.keys.Recipient()).
			Msgf("snapshots: writes encrypt to %s (new maps and plaintext maps included)", m.keys.Recipient())
		if !m.keys.CanDecrypt() {
			m.logger.Warn().Msg("snapshots: recipient set without a key — this server encrypts what it writes but cannot read it back after a restart")
		}
	}
	if m.keys.RecipientMismatch() {
		m.logger.Warn().Str("recipient", m.keys.Recipient()).Str("identityRecipient", m.keys.IdentityRecipient()).
			Msg("snapshots: -snapshot-recipient differs from the key's own public key — flushes go to a key this server cannot open after a restart (fine while rotating, a lockout otherwise)")
	}
	if !m.keys.CanDecrypt() && !m.keys.Encrypts() {
		m.logger.Info().Msg("snapshots: no key; encrypted snapshots are skipped, flushes are plaintext")
	}
}

// openStore opens what keeps notes, tenants and agents, and returns where the last two lie.
func (m *mapServer) openStore() (tenantacc.Store, error) {
	m.kind = m.storeKind
	if m.kind == "" && m.storePath != "" {
		m.kind = "sqlite"
	}
	if m.kind != "" && m.kind != "sqlite" && m.kind != "cells" {
		return nil, fmt.Errorf("-store %q: use sqlite or cells", m.kind)
	}
	if m.kind == "sqlite" && m.storePath == "" {
		return nil, fmt.Errorf("-store sqlite needs -store-path")
	}
	if m.kind == "cells" && m.storePath != "" {
		return nil, fmt.Errorf("-store cells keeps everything in the cluster: do not give -store-path")
	}
	var accessBackend tenantacc.Store
	switch m.kind {
	case "sqlite":
		sn, err := engine.OpenSQLiteNotes(m.storePath)
		if err != nil {
			return nil, fmt.Errorf("-store-path: %w", err)
		}
		m.closers = append(m.closers, func() { sn.Close() })
		m.store = sn
		as, err := tenantacc.OpenSQLite(m.storePath)
		if err != nil {
			return nil, fmt.Errorf("access store: %w", err)
		}
		m.closers = append(m.closers, func() { as.Close() })
		accessBackend = as
		m.logger.Info().Str("path", m.storePath).Msg("store: SQLite; notes maps persist as rows, not as files")
	case "cells":
		kc, ns, err := clusterClient(m.storeNS)
		if err != nil {
			return nil, fmt.Errorf("-store cells: %w", err)
		}
		m.cells, m.cellNS = kc, ns
		m.store = cellstore.NewNotes(kc, ns)
		accessBackend = cellstore.NewAccess(kc, ns)
		m.logger.Info().Str("namespace", ns).Msg("store: MemoryCells in Kubernetes; notes and access records live in etcd")
	}
	if m.store != nil {
		m.reg.SetNotesStore(m.store)
	}
	return accessBackend, nil
}

// openAccess reads the tenants and agents, adds what the flags name, and sees to it that
// there is an admin (ADR-069).
func (m *mapServer) openAccess(ctx context.Context, accessBackend tenantacc.Store) error {
	seedTenants, err := parseTenants(m.tenantsFlag)
	if err != nil {
		return err
	}
	seedFlush, err := parseFlushDirs(m.flushDirs)
	if err != nil {
		return err
	}
	if m.kind == "" && (len(seedTenants) > 0 || len(seedFlush) > 0 || m.grantsFile != "" || m.requireToken) {
		return fmt.Errorf("-tenants, -memory-flush-dir, -agent-grants-file, and -require-token need a store (-store-path or -store cells): tenants and agents live in the store")
	}
	if accessBackend != nil {
		m.access = tenantacc.NewService(accessBackend)
		if err := m.access.Load(ctx); err != nil {
			return fmt.Errorf("access store: %w", err)
		}
		if err := seedAccess(ctx, m.access, seedTenants, seedFlush, m.grantsFile, m.logger); err != nil {
			return err
		}
		// A fresh store (or one whose every admin has expired) gets an admin.
		// Its token is printed once, here, and only its hash is kept.
		firstTTL, err := tenantacc.ParseTTL(m.tokenTTL)
		if err != nil {
			return fmt.Errorf("-agent-token-ttl: %w", err)
		}
		tok, err := m.access.EnsureAdmin(ctx, firstTTL)
		if err != nil {
			return fmt.Errorf("first admin: %w", err)
		}
		if tok != "" {
			fmt.Fprintf(os.Stderr, "\nX-Ray: no working admin agent, so agent %q was given a new token.\n"+
				"It is shown this once and is not stored anywhere (only its hash is):\n\n    %s\n\n"+
				"Use it on /mcp/admin or to sign in at /login, then create named agents with agent_create.\n\n",
				tenantacc.FirstAdminName, tok)
			m.logger.Warn().Str("agent", tenantacc.FirstAdminName).Msg("first admin created; its token was printed once on stderr")
		}
		// The UI's pages and live feed: in auth mode each request shows what its
		// agent's grants allow (pageVisibility). Without auth, a loopback server
		// is reachable only from its own machine and shows every map; one open
		// to the network with no sign-in hides every tenant's memory. The plain
		// /mcp hides it in every case.
		if !m.requireToken && !m.localOpen {
			m.hideTenants = engine.TenantVisibility("")
		}
	}
	return nil
}

// setMemory decides which endpoints take notes. remember needs somewhere to persist: on a
// read-only dir the tool is left unregistered rather than registered-and-failing.
func (m *mapServer) setMemory() {
	if m.memoryMap != "" && (m.writable || m.store != nil) {
		m.memory = m.reg
	}
	// The plain /mcp takes notes with a store only behind a credential or on
	// loopback: a store alone must not open writes to anyone who can reach a
	// public port (audit T5). -writable still opts in explicitly.
	m.plainMemory = m.memory
	if !m.writable && !(m.requireToken || m.guard.Token != "" || m.localOpen) {
		m.plainMemory = nil
	}
	if m.memory != nil && m.plainMemory == nil {
		m.logger.Warn().Str("map", m.memoryMap).Msg("remember is off on the plain /mcp: a public address with no token and no -writable (tenant endpoints keep it)")
	} else if m.memory != nil {
		m.logger.Info().Str("map", m.memoryMap).Str("defaultTTL", mcpserver.FormatTTL(m.noteTTL)).Msgf("memory: notes map %q, default ttl %s", m.memoryMap, mcpserver.FormatTTL(m.noteTTL))
	} else if m.memoryMap != "" {
		m.logger.Info().Msg("remember disabled: snapshot dir is read-only (run with -writable to enable); recall still serves the notes map if it is shipped")
	}
}

// loadMaps registers the snapshot files and what the store holds.
func (m *mapServer) loadMaps(ctx context.Context) error {
	var matches []string
	var err error
	if m.snapDir != "" {
		if m.writable {
			engine.RemoveLeftovers(m.snapDir)
		}
		matches, err = filepath.Glob(filepath.Join(m.snapDir, "*.graph.gob.gz"))
		if err != nil {
			return fmt.Errorf("glob snapshots: %w", err)
		}
		if len(matches) == 0 && m.kind != "cells" {
			return fmt.Errorf("no *.graph.gob.gz snapshots in %s — build them with `xray graph snapshot`", m.snapDir)
		}
	}
	m.registered = 0
	for _, path := range matches {
		if err := m.reg.AddSnapshot(path); err != nil {
			// An encrypted map without the key is a configuration gap, not a
			// broken file: warn with the flag to pass and keep serving the rest.
			if errors.Is(err, engine.ErrSnapshotEncrypted) {
				m.logger.Warn().Err(err).Str("path", path).Msg("skip snapshot: encrypted and no matching -snapshot-key")
				continue
			}
			m.logger.Error().Err(err).Str("path", path).Msg("skip snapshot")
			continue
		}
		m.registered++
	}
	if m.store != nil {
		if err := m.loadStored(ctx); err != nil {
			return err
		}
	}
	if m.registered == 0 && m.kind != "cells" {
		return fmt.Errorf("no usable snapshots in %s (all failed fingerprint/format checks)", m.snapDir)
	}
	return nil
}

func (m *mapServer) loadStored(ctx context.Context) error {
	// The store's maps replace any file of the same label; then the files
	// named for import are copied in once, if the store does not hold them.
	if err := m.reg.LoadStoredNotes(ctx); err != nil {
		return err
	}
	if err := m.reg.LoadOwnedMaps(ctx); err != nil {
		return err
	}
	imports := splitList(m.storeImport)
	if len(imports) == 0 && m.memoryMap != "" {
		imports = []string{m.memoryMap}
	}
	if m.storeImport == "-" {
		imports = nil
	}
	for _, label := range imports {
		if _, err := m.reg.ImportNotesFile(ctx, label); err != nil {
			return err
		}
	}
	if dropped := m.reg.DropUnstoredTenantMaps(); len(dropped) > 0 {
		m.logger.Warn().Strs("maps", dropped).Msg("snapshot files under a tenant's label (mem.<tenant>, map.<tenant>/<name>) not served: a tenant's memory and maps live in the store (-store-import copies a memory in, xray graph push a map)")
	}
	if err := m.dropDeletedTenants(ctx); err != nil {
		return err
	}

	if m.registered == 0 {
		m.registered = len(m.reg.Labels())
	}
	return nil
}

func (m *mapServer) dropDeletedTenants(ctx context.Context) error {
	if m.access == nil {
		return nil
	}
	// Memory and maps of a tenant that no longer exists (deleted on
	// another replica while a sync wrote it back) go now. The tenants are
	// read after the notes: a tenant is stored before its first note,
	// so a note whose tenant is missing here is one whose tenant went.
	if err := m.access.Load(ctx); err != nil {
		return err
	}
	for _, l := range m.reg.Labels() {
		key, ok := engine.LabelTenant(l)
		if !ok {
			continue
		}
		if _, live := m.access.Tenant(ctx, key); live {
			continue
		}
		if err := m.reg.RemoveTenantMaps(ctx, key); err != nil {
			return fmt.Errorf("remove the memory and maps of deleted tenant %q: %w", key, err)
		}
		m.logger.Warn().Str("map", l).Msg("memory and maps of a deleted tenant removed from the store")
	}
	return nil
}

// startBackground starts what goes on while the server runs.
func (m *mapServer) startBackground(ctx context.Context) {
	// Snapshots are registered header-only (bodies load lazily on first use), so
	// steady-state footprint is just the routing vectors until a project is hit.
	runtime.GC()
	debug.FreeOSMemory()

	m.reg.StartSweeper(ctx)
	// Expired notes are also swept on every load of a notes map (so no reader
	// sees one); the timer is for a map nobody reads, so its file still shrinks.
	m.reg.StartMemorySweeper(ctx, time.Hour)
	if m.store != nil {
		// Stored notes without a vector of this embedder (another model, or
		// stored before vectors carried a fingerprint) are embedded in the
		// background; a failed attempt is tried again a minute later.
		m.reg.StartNotesEmbedder(ctx, time.Minute)
		m.reg.StartOwnedMapEmbedder(ctx, time.Minute)
	}

	// Watch the snapshot dir so snapshots added/refreshed/removed at runtime (e.g.
	// a remounted OCI image-volume) are picked up without a restart.
	if m.snapDir != "" {
		if err := m.reg.WatchDir(ctx, m.snapDir); err != nil {
			m.logger.Warn().Err(err).Msg("snapshot dir watch disabled (added snapshots need a restart)")
		}
	}
	if m.cells != nil {
		mc := newMapCells(m.cells, m.cellNS, m.reg, m.pullSecret, m.logger)
		go mc.run(ctx, m.mapCellEvery)
	}
}

func (m *mapServer) mountMCP(ctx context.Context, mux *http.ServeMux) {
	// With tenancy on, the plain endpoint sees no tenant's memory.
	var plain mcpserver.Resolver = m.reg
	var sharedNotes func() bool
	if m.access != nil {
		plain = scopedResolver{Registry: m.reg, visible: engine.TenantVisibility("")}
		m.plainMemory = scopeMemory(m.plainMemory, engine.TenantVisibility(""))
		sharedNotes = func() bool { ts, err := m.access.Tenants(ctx); return err != nil || len(ts) > 0 }
	}
	mux.Handle("/mcp", mcpserver.NewReadOnly(mcpserver.Deps{Resolver: plain, Logger: m.logger, SkillsMap: m.skillsMap, Memory: m.plainMemory, MemoryMap: m.memoryMap, MemoryTTL: m.noteTTL, SharedNotes: sharedNotes}))
}

// mountTenants serves each tenant's endpoint and the admin tools.
func (m *mapServer) mountTenants(ctx context.Context, mux *http.ServeMux) error {
	router := newTenantRouter(m.access, m.reg, m.memory, m.skillsMap, m.logger)
	// Local and open: no auth mode on a loopback address, so a client picks
	// its tenant by path and needs no token. Anywhere else a token is checked.
	router.open = m.localOpen
	router.maps = engine.MapLimits{MaxMaps: m.tenantMaps, MaxBytes: int64(m.tenantMapMB) << 20, MaxNodes: m.tenantMapNodes}
	if router.open {
		m.logger.Info().Msg("tenancy: local and open, a tenant is chosen by its path with no token (loopback, no -require-token)")
	}
	var syncs *syncManager
	if !m.noImport {
		syncs = &syncManager{reg: m.reg, svc: m.access, every: m.syncEvery, logger: m.logger, running: map[string]*runningSync{}}
		go syncs.loop(ctx)
	}
	defTTL, err := tenantacc.ParseTTL(m.tokenTTL)
	if err != nil {
		return fmt.Errorf("-agent-token-ttl: %w", err)
	}
	admin := tenantadmin.Handler(m.access, tenantadmin.Hooks{
		DefaultTokenTTL: defTTL,
		DeleteMemory: func(ctx context.Context, tenant string) error {
			router.forget(tenant)
			return m.reg.RemoveTenantMaps(ctx, tenant)
		},
		Changed: func() {
			router.forgetAll()
			if syncs != nil {
				syncs.poke()
			}
		},
	})
	// Checks are served from memory; this notices a change another process made to the store.
	go m.access.Watch(ctx, 3*time.Second, func() {
		router.forgetAll()
		if syncs != nil {
			syncs.poke()
		}
	})
	mux.Handle("/mcp/t/", router)
	mux.Handle("/mcp/admin", admin)
	mux.Handle("/mcp/admin/", admin)
	ts, _ := m.access.Tenants(ctx)
	as, _ := m.access.Agents(ctx)
	m.logger.Info().Int("tenants", len(ts)).Int("agents", len(as)).Msg("tenancy: tenant endpoints at /mcp/t/<tenant>, admin tools at /mcp/admin")
	if len(as) == 0 {
		m.logger.Warn().Msg("tenancy: no agents yet, so no token opens a tenant or the admin endpoint; create the first admin with `xray graph agent-token -admin`")
	}
	return nil
}

// mountPages serves the web UI and what it reads.
func (m *mapServer) mountPages(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, m.reg.StatusWhere(pageVisibility(r, m.hideTenants)))
	})

	// GET /version — the build version stamped into the binary (internal/version).
	// The UI reads this for its HUD; it is also the quickest way to tell which
	// build a running server is, without shelling into it.
	mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]string{"version": buildinfo.Version})
	})

	// GET /metrics — process-lifetime search-quality metrics (search-metrics.md):
	// hybrid search counters (semantic/lexical partition, keyword promotions,
	// latency), routing outcomes, per-map search/hit totals, map load/eviction
	// counts, and query-embedding call/cache-hit counts. Same numbers as
	// get_graph_stats' "_metrics" block, reachable without an MCP client.
	// Unauthenticated and read-only, matching every other endpoint here.
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, scrubMetrics(m.reg.Metrics(), pageVisibility(r, m.hideTenants)))
	})

	// GET /ui (+ /ui/*.js) — the browser graph view. Multi-project: the page reads
	// a project selector (populated from /projects) and passes ?project= to /graph
	// and /node, which resolve through the registry (loading/reviving as needed).
	uiHandler := ui.Handler()
	mux.Handle("/ui", uiHandler)
	mux.Handle("/ui/", uiHandler)

	// GET /ws — live hub.Frame stream (search hits + incremental graph
	// updates) so /ui can render a "graph in use" effect instead of polling.
	mux.HandleFunc("/ws", hub.ServeWSVisible(m.logger, func(r *http.Request) func(string) bool { return pageVisibility(r, m.hideTenants) }))

	// GET /projects — labels + residency for the UI's project selector.
	mux.HandleFunc("/projects", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, m.reg.ProjectListWhere(pageVisibility(r, m.hideTenants)))
	})

	// GET /graph?project=… — the selected project's whole-graph dump for the UI.
	mux.HandleFunc("/graph", func(w http.ResponseWriter, r *http.Request) {
		res, err := m.reg.ResolveMap(visibleCtx(r.Context(), pageVisibility(r, m.hideTenants)), r.URL.Query().Get("project"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, res.Graph.Dump())
	})

	// GET /search?q=…&kind=all|code|docs&limit=…&project=…[&attr=k=v][&order=key[:desc]] — the same hybrid
	// search (semantic channel + trigram lexical channel, fused by RRF —
	// index.Index.Search) that backs search_graph/search_graph_docs, reachable
	// over plain HTTP for the browser UI (which can't speak MCP directly outside
	// an MCP-Apps host). project omitted lets the registry route the query
	// semantically across every loaded map, exactly like /graph and /node do when
	// theirs is omitted; kind mirrors the UI's All/Docs/Code segmented control
	// onto the same codeKinds/docKinds split those MCP tools already use
	// (KindsForFilter, so the mapping can't drift out of sync with them). This
	// goes through mcpserver.SearchDirect — the identical Resolve + Index.Search
	// + RecordSearch path search_graph/search_graph_docs use — so the
	// search-quality counters on /metrics count UI searches exactly like MCP
	// ones.
	mux.HandleFunc("/search", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		if q == "" {
			http.Error(w, "q query param required", http.StatusBadRequest)
			return
		}
		attr, aerr := index.ParseAttrFilter(r.URL.Query().Get("attr"))
		if aerr != nil {
			http.Error(w, aerr.Error(), http.StatusBadRequest)
			return
		}
		// order sorts a selection by an attribute (the MCP tools' order arg),
		// so the UI can answer a superlative the same way the tools do.
		order, oerr := index.ParseOrder(r.URL.Query().Get("order"))
		if oerr != nil {
			http.Error(w, oerr.Error(), http.StatusBadRequest)
			return
		}
		out, err := mcpserver.SearchDirect(visibleCtx(r.Context(), pageVisibility(r, m.hideTenants)),
			mcpserver.Deps{Resolver: m.reg, Logger: m.logger},
			r.URL.Query().Get("project"), q, searchLimitParam(r),
			mcpserver.KindsForFilter(r.URL.Query().Get("kind")), index.Select{Attr: attr, Order: order}, r.URL.Query().Get("cutoff") == "gap")
		if err != nil {
			m.logger.Error().Err(err).Str("q", q).Msg("search failed")
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(out))
	})

	// GET /node?qn=… — one node's content + relationships. The qn is repo-namespaced
	// (label//…), so it routes to the owning project by prefix.
	mux.HandleFunc("/node", func(w http.ResponseWriter, r *http.Request) {
		qn := r.URL.Query().Get("qn")
		if qn == "" {
			http.Error(w, "qn query param required", http.StatusBadRequest)
			return
		}
		res, err := m.reg.ResolveByQN(visibleCtx(r.Context(), pageVisibility(r, m.hideTenants)), qn)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		out, ok := mcpserver.NodeJSON(res.Graph, qn)
		if !ok {
			http.Error(w, "node not found", http.StatusNotFound)
			return
		}
		writeJSON(w, out)
	})
}
