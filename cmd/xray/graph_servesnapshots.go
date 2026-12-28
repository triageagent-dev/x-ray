package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"github.com/rs/zerolog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"strings"
	"syscall"
	"time"

	tenantacc "github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/cellstore"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/hub"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/limits"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantadmin"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantmaps"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/ui"
	"github.com/triageagent-dev/x-ray/v2/internal/mapregistry"
	buildinfo "github.com/triageagent-dev/x-ray/v2/internal/version"
	"github.com/triageagent-dev/x-ray/v2/pkg/mesh"
	ctrl "sigs.k8s.io/controller-runtime"
)

// runServeSnapshots is the read-only Mode B server: it serves the
// recall MCP read tools over per-project graphs loaded from offline snapshots,
// with semantic routing and idle-TTL eviction. It NEVER embeds nodes — snapshots
// carry their vectors — so the embedder is used only to embed queries (search
// and routing). Repos are baked into snapshots by `xray graph snapshot`; there is
// no -repo flag and no update/reindex control plane (snapshots are immutable).
// snapshotServer is a built serve-snapshots server: its handler, ready to
// listen, and what it must close.
type snapshotServer struct {
	handler http.Handler
	addr    string
	tls     *tls.Config // nil: plain HTTP
	health  string      // address of a listener with /healthz alone; "" for none
	ready   func() bool
	reg     *engine.Registry
	logger  zerolog.Logger
	close   func()
}

func runServeSnapshots(argv []string) error {
	ctx := context.Background()
	s, err := buildServeSnapshots(ctx, argv)
	if err != nil {
		return err
	}
	defer s.close()
	// A slow client cannot hold a connection open by trickling its headers, and
	// idle keep-alives are closed (audit T9). No ReadTimeout or WriteTimeout:
	// the MCP event stream and the /ws feed are long-lived by design.
	srv := &http.Server{Addr: s.addr, Handler: s.handler, TLSConfig: s.tls, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	if s.health != "" {
		// The kubelet shows no client certificate, so its probe has a port of its
		// own, which answers this one path and tells nothing.
		hl, err := net.Listen("tcp", s.health)
		if err != nil {
			return fmt.Errorf("-health-addr: %w", err)
		}
		hs := &http.Server{Handler: healthOnly(s.ready), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
		go func() { _ = hs.Serve(hl) }()
		defer hs.Close()
	}

	// Graceful shutdown: on SIGINT/SIGTERM, flush every dirty worked copy back to
	// its snapshot so edits made since the last eviction survive the restart.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		s.logger.Info().Msg("shutdown: flushing dirty worked copies")
		s.reg.FlushAll(ctx)
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	listen := srv.ListenAndServe
	if s.tls != nil {
		listen = func() error { return srv.ListenAndServeTLS("", "") }
	}
	if err := listen(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func readyHandler(ready func() bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}
}

func healthOnly(ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", readyHandler(ready))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	return mux
}

// buildServeSnapshots parses the flags and assembles the server without
// listening, so a test can serve the same handler (the tenant isolation suite).
func buildServeSnapshots(ctx context.Context, argv []string) (_ *snapshotServer, err error) {
	var closers []func()
	closeAll := func() {
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
	}
	defer func() {
		if err != nil {
			closeAll()
		}
	}()
	fs := flag.NewFlagSet("serve-snapshots", flag.ExitOnError)
	snapDir := fs.String("snapshot-dir", "", "directory of <label>.graph.gob.gz snapshots to serve (required)")
	addr := fs.String("addr", "127.0.0.1:8085", "MCP HTTP listen address; loopback by default — give a host (\":8085\" for every interface, as the container does) to expose it, and set -auth-token-file when you do")
	tlsDir := fs.String("tls-dir", "", "serve HTTPS with tls.crt and tls.key of this folder (a mounted cert-manager Secret); a renewed certificate is picked up without a restart. Empty = plain HTTP")
	tlsClient := fs.Bool("tls-require-client-cert", false, "with -tls-dir: refuse a caller without a certificate signed by ca.crt of that folder (mutual TLS). Agent tokens are checked as before")
	healthAddr := fs.String("health-addr", "", "a second listener, plain HTTP, that answers /healthz and nothing else, for a probe that cannot use the main one")
	graphTTLMin := fs.Int("graph-ttl-min", 0, "evict a project's in-memory graph after this many idle MINUTES (0 = never; reloads from snapshot on next use)")
	fanout := fs.Int("route-fanout", 1, "number of projects a semantic (no explicit project) search consults")
	writable := fs.Bool("writable", false, "treat -snapshot-dir as READ-WRITE: update_code_graph edits the worked copy and flushes back to the .gob.gz on eviction/shutdown. Default false (read-only): the dir is assumed immutable (e.g. an OCI image volume), update_code_graph is refused, and no flush is attempted")
	endpoint := fs.String("embedding-endpoint", "http://localhost:8090", "OpenAI-compatible /v1/embeddings endpoint (llama.cpp) — used for QUERY embedding only")
	model := fs.String("embedding-model", "nomic", "embedding model name (must match the snapshots' fingerprint)")
	dims := fs.Int("embedding-dims", 256, "embedding output dimensions (must match the snapshots' fingerprint)")
	maxInputChars := fs.Int("embedding-max-input-chars", 8192, "hard char cap on input before embedding (must match the snapshots' fingerprint)")
	maxInputTokens := fs.Int("embedding-max-input-tokens", 0, "the model's input window in tokens (0 = unknown; must match the snapshots' fingerprint); an input over it is cut to the longest prefix that fits, counted by the endpoint's own tokenizer (llama.cpp POST /tokenize). nomic-embed-text-v2-moe reads 512.")
	skillsMap := fs.String("skills-map", "skills", "map label backing list_skills/get_skill (one Doc node per SKILL.md); empty disables both tools")
	memoryMap := fs.String("memory-map", "session", "map label that remember writes into by default; created on first use; empty disables the tool (needs -writable)")
	memoryTTL := fs.String("memory-ttl", mcpserver.FormatTTL(mcpserver.DefaultMemoryTTL), "how long a note lives when remember names no ttl: a duration (7d, 24h, 90m) or never; expired notes are swept on read and hourly")
	storePath := fs.String("store-path", "", "keep notes maps (the -memory-map, and every tenant's memory) in this SQLite file instead of rewriting their .graph.gob.gz on each note (ADR-071). Notes still serve from memory; the file is read once at start. Empty = notes live in -snapshot-dir as before")
	storeKind := fs.String("store", "", "where notes, tenants and agents live: sqlite (the file of -store-path, the default when it is set) or cells (MemoryCell objects in Kubernetes, in etcd, through the in-cluster config or the kubeconfig; no file, so maps come read-only from an OCI image volume as -snapshot-dir)")
	storeNS := fs.String("store-namespace", "", "namespace of the cells with -store cells (default: this pod's namespace, else xray)")
	storeImport := fs.String("store-import", "", "comma list of notes maps to copy from their .graph.gob.gz into -store-path on first start (default: the -memory-map; a lone dash means none). The files are read, never changed")
	tenantsFlag := fs.String("tenants", "", "comma list of tenants to create at start if missing (needs a store: -store-path or -store cells). Tenants are normally created while the server runs, with the admin endpoint /mcp/admin; this only seeds the store (ADR-069)")
	grantsFile := fs.String("agent-grants-file", "", "import the agents of an earlier grants file (JSON: name, sha256 of the token, tenants) into the store at start, skipping any agent that exists. Agents are normally created with the admin endpoint or `xray graph agent-token`")
	requireToken := fs.Bool("require-token", false, "auth mode: no route, MCP or UI, answers without an agent's bearer token except /healthz (needs a store: -store-path or -store cells). The plain /mcp and the UI need an agent granted every tenant; /mcp/t/<tenant> and /mcp/admin need a token here and are then checked against the tenant grant and the admin flag. A browser signs in at /login (the token in a POST body, never a URL; the cookie holds a session id)")
	pullSecret := fs.String("registry-pull-secret", "", "with -store cells: a dockerconfigjson Secret in the store's namespace with the credentials for pulling a mental_map cell's graphRef artifact; empty = anonymous")
	mapCellEvery := fs.Duration("map-cells-interval", 30*time.Second, "with -store cells: how often mental_map cells (inline graph or graphRef) are read to add, update and remove maps")
	tokenTTL := fs.String("agent-token-ttl", "90d", "how long a new agent token lasts when its creator names no ttl: 90d, 24h, or never. Existing tokens keep the expiry they have")
	syncEvery := fs.Duration("memory-sync-interval", 10*time.Second, "how often a tenant's memory directory (-memory-flush-dir) is read for files that are new or were edited outside X-Ray; 0 reads it once at start (ADR-070)")
	noImport := fs.Bool("no-memory-import", false, "do not read the memory directory into the map at start or on a timer; the map and the files then only change through remember and forget")
	flushDirs := fs.String("memory-flush-dir", "", "tenant=dir[,tenant=dir]: set where a tenant's memories are written as Claude Code's Markdown files, creating the tenant if missing (needs a store: -store-path or -store cells). The same can be set with the admin endpoint (ADR-070)")
	tenantMaps := fs.Int("tenant-maps", 10, "how many maps of its own a tenant may have, added with `xray graph push` (needs a store); 0 takes none. With -store cells they come from a registry (ADR-074), otherwise they are uploaded (ADR-072)")
	mapLogins := fs.String("map-credentials-dir", "", "with -store cells: folder with the registry logins for tenants' maps, one docker config a file, <name>.json; a tenant's map source names one")
	mapKeys := fs.String("map-keys-dir", "", "with -store cells: folder with the tenants' private age keys, <tenant>.key (xray graph keygen); a tenant's encrypted maps open with its own key only")
	tenantMapMB := fs.Int("tenant-map-mb", 16, "the largest map of a tenant, in MiB as sent (compressed), without its vectors")
	tenantMapNodes := fs.Int("tenant-map-nodes", 20000, "the most nodes in one map of a tenant; of an uploaded map each is embedded here, with -embedding-endpoint")
	shards := fs.Bool("shards", false, "share the tenants among several replicas (ADR-073): each holds a part of them and passes on requests for the others. Needs -store cells, -require-token, the -mesh flags and POD_NAME. Do not turn it on while a replica of 2.24.0 or older runs on the same cells")
	shardReaders := fs.Int("shard-readers", 1, "with -shards: how many replicas besides the one that writes answer a tenant's searches")
	meshTLS := fs.String("mesh-tls-dir", "", "with -shards: folder with ca.crt, tls.crt and tls.key of the replica mesh, an authority of its own that no agent has a certificate of")
	meshAddr := fs.String("mesh-address", ":8087", "with -shards: listen address of the replica mesh")
	meshPort := fs.Int("mesh-port", 8087, "with -shards: the port the other replicas listen on")
	meshSvc := fs.String("mesh-service", "", "with -shards: DNS name of the headless Service over the replicas")
	limAtOnce := fs.Int("tenant-requests", 8, "with -shards: how many requests of one tenant a replica serves at once; 0 = no limit")
	limWrites := fs.Int("tenant-writes-per-minute", 120, "with -shards: how often one tenant may save or forget a note; 0 = no limit")
	limNotes := fs.Int("tenant-notes", 10000, "with -shards: how many notes one tenant may keep; 0 = no limit")
	limMB := fs.Int("tenant-notes-mb", 32, "with -shards: how much text the notes of one tenant may hold, in MiB; 0 = no limit")
	embedAtOnce := fs.Int("embed-at-once", 2, "with -shards: how many requests go to the embedder at a time; a search goes before a write")
	logLevel := fs.String("log-level", "info", "debug|info|warn|error")
	keyPath := snapshotKeyFlag(fs)
	recipient := snapshotRecipientFlag(fs)
	access := registerAccessFlags(fs)
	_ = fs.Parse(argv)

	if *snapDir == "" && *storeKind != "cells" {
		return nil, fmt.Errorf("-snapshot-dir is required (build snapshots with `xray graph snapshot`); with -store cells maps may come from mental_map cells instead")
	}

	logger := newLogger(*logLevel)

	var tlsCfg *tls.Config
	if *tlsDir != "" {
		if tlsCfg, err = httpguard.ServerTLS(*tlsDir, *tlsClient, func(err error) {
			logger.Error().Err(err).Msg("tls: the renewed certificate cannot be used; the old one is still served")
		}); err != nil {
			return nil, fmt.Errorf("-tls-dir: %w", err)
		}
		logger.Info().Str("dir", *tlsDir).Bool("clientCert", *tlsClient).Msg("tls: serving HTTPS")
	} else if *tlsClient {
		return nil, fmt.Errorf("-tls-require-client-cert needs -tls-dir")
	}

	keys, err := loadSnapshotKeys(*keyPath, *recipient)
	if err != nil {
		return nil, err
	}
	accessCfg, err := access.configAuth(*addr, logger, *requireToken)
	if err != nil {
		return nil, err
	}
	// Local and open: no auth mode, a loopback address, and no other Host
	// accepted. -allowed-hosts means something other than this machine's own
	// clients reaches the port (a reverse proxy, a tunnel), so the tenant path
	// alone no longer names the caller (audit T6).
	var foreignHosts []string
	for _, h := range accessCfg.AllowedHosts {
		if !loopbackHost(h) {
			foreignHosts = append(foreignHosts, h)
		}
	}
	localOpen := !*requireToken && httpguard.IsLoopback(*addr) && len(foreignHosts) == 0
	if !*requireToken && httpguard.IsLoopback(*addr) && !localOpen {
		logger.Warn().Strs("allowedHosts", foreignHosts).Msg("tenancy: not local and open, because -allowed-hosts names hosts beyond this machine; tenant paths need an agent token and the UI hides tenant memory")
	}

	embedder, err := index.NewEmbedder(ctx, *endpoint, *model, *dims, *maxInputChars, logger)
	if err != nil {
		return nil, fmt.Errorf("embedder: %w", err)
	}
	embedder.SetMaxInputTokens(*maxInputTokens)
	fp := engine.EmbedFingerprint{Model: *model, Dims: *dims, MaxInputChars: *maxInputChars, MaxInputTokens: *maxInputTokens}

	noteTTL, err := mcpserver.ParseTTL(*memoryTTL)
	if err != nil {
		return nil, fmt.Errorf("-memory-ttl: %w", err)
	}

	graphTTL := time.Duration(*graphTTLMin) * time.Minute
	var emb index.Embedder = embedder
	if *shards {
		emb = limits.NewQueue(embedder, *embedAtOnce)
	}
	reg := engine.NewRegistry(emb, fp, *fanout, graphTTL, *writable, logger)
	reg.SetSnapshotDir(*snapDir) // where a memory map created by remember is written
	reg.SetMemoryTTL(noteTTL)
	reg.SetSnapshotKeys(keys)
	// The key reads, the recipient writes (engine/snapshotkeys.go). Say which
	// of the two this process has, because the difference decides what the
	// session notes map looks like on disk after the first remember.
	if keys.CanDecrypt() {
		logger.Info().Str("key", keys.KeyPath()).Str("identityRecipient", keys.IdentityRecipient()).
			Msg("snapshots: key loaded (reads encrypted maps; encrypted maps stay encrypted on flush; plaintext maps stay plaintext)")
	}
	if keys.Encrypts() {
		logger.Info().Str("recipient", keys.Recipient()).
			Msgf("snapshots: writes encrypt to %s (new maps and plaintext maps included)", keys.Recipient())
		if !keys.CanDecrypt() {
			logger.Warn().Msg("snapshots: recipient set without a key — this server encrypts what it writes but cannot read it back after a restart")
		}
	}
	if keys.RecipientMismatch() {
		logger.Warn().Str("recipient", keys.Recipient()).Str("identityRecipient", keys.IdentityRecipient()).
			Msg("snapshots: -snapshot-recipient differs from the key's own public key — flushes go to a key this server cannot open after a restart (fine while rotating, a lockout otherwise)")
	}
	if !keys.CanDecrypt() && !keys.Encrypts() {
		logger.Info().Msg("snapshots: no key; encrypted snapshots are skipped, flushes are plaintext")
	}

	// remember needs somewhere to persist: on a read-only dir the tool is left
	// unregistered rather than registered-and-failing.
	kind := *storeKind
	if kind == "" && *storePath != "" {
		kind = "sqlite"
	}
	if kind != "" && kind != "sqlite" && kind != "cells" {
		return nil, fmt.Errorf("-store %q: use sqlite or cells", kind)
	}
	if kind == "sqlite" && *storePath == "" {
		return nil, fmt.Errorf("-store sqlite needs -store-path")
	}
	if kind == "cells" && *storePath != "" {
		return nil, fmt.Errorf("-store cells keeps everything in the cluster: do not give -store-path")
	}
	if *shards {
		switch {
		case kind != "cells" || !*requireToken:
			return nil, fmt.Errorf("-shards needs -store cells and -require-token")
		case *meshTLS == "" || *meshSvc == "" || os.Getenv("POD_NAME") == "":
			return nil, fmt.Errorf("-shards needs -mesh-tls-dir, -mesh-service and the environment variable POD_NAME")
		case *tenantMaps != 0:
			return nil, fmt.Errorf("-shards needs -tenant-maps 0: tenants' maps are not shared among replicas yet")
		case *flushDirs != "" || *writable || *storeImport != "":
			return nil, fmt.Errorf("-shards does not go with -memory-flush-dir, -writable or -store-import: they keep state on one replica")
		}
		*memoryMap, *noImport = "", true
	}
	var store engine.NotesStore
	var cellNotes *cellstore.Notes
	var accessBackend tenantacc.Store
	var cellClient client.Client
	var cellNS string
	switch kind {
	case "sqlite":
		sn, err := engine.OpenSQLiteNotes(*storePath)
		if err != nil {
			return nil, fmt.Errorf("-store-path: %w", err)
		}
		closers = append(closers, func() { sn.Close() })
		store = sn
		as, err := tenantacc.OpenSQLite(*storePath)
		if err != nil {
			return nil, fmt.Errorf("access store: %w", err)
		}
		closers = append(closers, func() { as.Close() })
		accessBackend = as
		logger.Info().Str("path", *storePath).Msg("store: SQLite; notes maps persist as rows, not as files")
	case "cells":
		kc, ns, err := clusterClient(*storeNS)
		if err != nil {
			return nil, fmt.Errorf("-store cells: %w", err)
		}
		cellClient, cellNS = kc, ns
		notes := cellstore.NewNotes(kc, ns)
		store, cellNotes = notes, notes
		go tendNoteCells(ctx, notes, logger)
		accessBackend = cellstore.NewAccess(kc, ns)
		logger.Info().Str("namespace", ns).Msg("store: MemoryCells in Kubernetes; notes and access records live in etcd")
	}
	if store != nil {
		reg.SetNotesStore(store)
	}
	// Tenancy lives in the store: tenants, agents and grants are records an admin
	// changes while the server runs (ADR-069). It needs the SQLite file.
	var accessSvc *tenantacc.Service
	seedTenants, err := parseTenants(*tenantsFlag)
	if err != nil {
		return nil, err
	}
	seedFlush, err := parseFlushDirs(*flushDirs)
	if err != nil {
		return nil, err
	}
	if kind == "" && (len(seedTenants) > 0 || len(seedFlush) > 0 || *grantsFile != "" || *requireToken) {
		return nil, fmt.Errorf("-tenants, -memory-flush-dir, -agent-grants-file, and -require-token need a store (-store-path or -store cells): tenants and agents live in the store")
	}
	var hideTenants func(string) bool
	if accessBackend != nil {
		accessSvc = tenantacc.NewService(accessBackend)
		if err := accessSvc.Load(ctx); err != nil {
			return nil, fmt.Errorf("access store: %w", err)
		}
		if err := seedAccess(ctx, accessSvc, seedTenants, seedFlush, *grantsFile, logger); err != nil {
			return nil, err
		}
		// A fresh store (or one whose every admin has expired) gets an admin.
		// Its token is printed once, here, and only its hash is kept.
		firstTTL, err := tenantacc.ParseTTL(*tokenTTL)
		if err != nil {
			return nil, fmt.Errorf("-agent-token-ttl: %w", err)
		}
		tok, err := accessSvc.EnsureAdmin(ctx, firstTTL)
		if err != nil {
			return nil, fmt.Errorf("first admin: %w", err)
		}
		if tok != "" {
			fmt.Fprintf(os.Stderr, "\nX-Ray: no working admin agent, so agent %q was given a new token.\n"+
				"It is shown this once and is not stored anywhere (only its hash is):\n\n    %s\n\n"+
				"Use it on /mcp/admin or to sign in at /login, then create named agents with agent_create.\n\n",
				tenantacc.FirstAdminName, tok)
			logger.Warn().Str("agent", tenantacc.FirstAdminName).Msg("first admin created; its token was printed once on stderr")
		}
		// The UI's pages and live feed: in auth mode each request shows what its
		// agent's grants allow (pageVisibility). Without auth, a loopback server
		// is reachable only from its own machine and shows every map; one open
		// to the network with no sign-in hides every tenant's memory. The plain
		// /mcp hides it in every case.
		if !*requireToken && !localOpen {
			hideTenants = engine.TenantVisibility("")
		}
	}

	var memory mcpserver.Rememberer
	if *memoryMap != "" && (*writable || store != nil) {
		memory = reg
	}
	// The plain /mcp takes notes with a store only behind a credential or on
	// loopback: a store alone must not open writes to anyone who can reach a
	// public port (audit T5). -writable still opts in explicitly.
	plainMemory := memory
	if !*writable && !(*requireToken || accessCfg.Token != "" || localOpen) {
		plainMemory = nil
	}
	if memory != nil && plainMemory == nil {
		logger.Warn().Str("map", *memoryMap).Msg("remember is off on the plain /mcp: a public address with no token and no -writable (tenant endpoints keep it)")
	} else if memory != nil {
		logger.Info().Str("map", *memoryMap).Str("defaultTTL", mcpserver.FormatTTL(noteTTL)).Msgf("memory: notes map %q, default ttl %s", *memoryMap, mcpserver.FormatTTL(noteTTL))
	} else if *memoryMap != "" {
		logger.Info().Msg("remember disabled: snapshot dir is read-only (run with -writable to enable); recall still serves the notes map if it is shipped")
	}

	var matches []string
	if *snapDir != "" {
		if *writable {
			engine.RemoveLeftovers(*snapDir)
		}
		matches, err = filepath.Glob(filepath.Join(*snapDir, "*.graph.gob.gz"))
		if err != nil {
			return nil, fmt.Errorf("glob snapshots: %w", err)
		}
		if len(matches) == 0 && kind != "cells" {
			return nil, fmt.Errorf("no *.graph.gob.gz snapshots in %s — build them with `xray graph snapshot`", *snapDir)
		}
	}
	registered := 0
	for _, path := range matches {
		if err := reg.AddSnapshot(path); err != nil {
			// An encrypted map without the key is a configuration gap, not a
			// broken file: warn with the flag to pass and keep serving the rest.
			if errors.Is(err, engine.ErrSnapshotEncrypted) {
				logger.Warn().Err(err).Str("path", path).Msg("skip snapshot: encrypted and no matching -snapshot-key")
				continue
			}
			logger.Error().Err(err).Str("path", path).Msg("skip snapshot")
			continue
		}
		registered++
	}
	if store != nil && !*shards {
		// The store's maps replace any file of the same label; then the files
		// named for import are copied in once, if the store does not hold them.
		if err := reg.LoadStoredNotes(ctx); err != nil {
			return nil, err
		}
		if kind != "cells" { // there they come from a registry
			if err := reg.LoadOwnedMaps(ctx); err != nil {
				return nil, err
			}
		}
		imports := splitList(*storeImport)
		if len(imports) == 0 && *memoryMap != "" {
			imports = []string{*memoryMap}
		}
		if *storeImport == "-" {
			imports = nil
		}
		for _, label := range imports {
			if _, err := reg.ImportNotesFile(ctx, label); err != nil {
				return nil, err
			}
		}
		if dropped := reg.DropUnstoredTenantMaps(); len(dropped) > 0 {
			logger.Warn().Strs("maps", dropped).Msg("snapshot files under a tenant's label (mem.<tenant>, map.<tenant>/<name>) not served: a tenant's memory and maps live in the store (-store-import copies a memory in, xray graph push a map)")
		}
		if accessSvc != nil {
			// Memory and maps of a tenant that no longer exists (deleted on
			// another replica while a sync wrote it back) go now. The tenants are
			// read after the notes: a tenant is stored before its first note,
			// so a note whose tenant is missing here is one whose tenant went.
			if err := accessSvc.Load(ctx); err != nil {
				return nil, err
			}
			for _, l := range reg.Labels() {
				key, ok := engine.LabelTenant(l)
				if !ok {
					continue
				}
				if _, live := accessSvc.Tenant(ctx, key); live {
					continue
				}
				if err := reg.RemoveTenantMaps(ctx, key); err != nil {
					return nil, fmt.Errorf("remove the memory and maps of deleted tenant %q: %w", key, err)
				}
				logger.Warn().Str("map", l).Msg("memory and maps of a deleted tenant removed from the store")
			}
		}
		if registered == 0 {
			registered = len(reg.Labels())
		}
	}
	if registered == 0 && kind != "cells" {
		return nil, fmt.Errorf("no usable snapshots in %s (all failed fingerprint/format checks)", *snapDir)
	}

	// Snapshots are registered header-only (bodies load lazily on first use), so
	// steady-state footprint is just the routing vectors until a project is hit.
	runtime.GC()
	debug.FreeOSMemory()

	reg.StartSweeper(ctx)
	// Expired notes are also swept on every load of a notes map (so no reader
	// sees one); the timer is for a map nobody reads, so its file still shrinks.
	reg.StartMemorySweeper(ctx, time.Hour)
	if store != nil && !*shards {
		// Stored notes without a vector of this embedder (another model, or
		// stored before vectors carried a fingerprint) are embedded in the
		// background; a failed attempt is tried again a minute later.
		reg.StartNotesEmbedder(ctx, time.Minute)
		if kind != "cells" {
			reg.StartOwnedMapEmbedder(ctx, time.Minute)
		}
	}

	// Watch the snapshot dir so snapshots added/refreshed/removed at runtime (e.g.
	// a remounted OCI image-volume) are picked up without a restart.
	if *snapDir != "" {
		if err := reg.WatchDir(ctx, *snapDir); err != nil {
			logger.Warn().Err(err).Msg("snapshot dir watch disabled (added snapshots need a restart)")
		}
	}
	if cellClient != nil {
		mc := newMapCells(cellClient, cellNS, reg, *pullSecret, logger)
		go mc.run(ctx, *mapCellEvery)
	}

	sessions := httpguard.NewSessions(httpguard.SessionTTL)
	ready := func() bool { return true }
	var pages *shardPages
	mux := http.NewServeMux()
	// With tenancy on, the plain endpoint sees no tenant's memory.
	var plain mcpserver.Resolver = reg
	var sharedNotes func() bool
	if accessSvc != nil {
		plain = scopedResolver{Registry: reg, visible: engine.TenantVisibility("")}
		plainMemory = scopeMemory(plainMemory, engine.TenantVisibility(""))
		sharedNotes = func() bool { ts, err := accessSvc.Tenants(ctx); return err != nil || len(ts) > 0 }
	}
	mux.Handle("/mcp", mcpserver.NewReadOnly(mcpserver.Deps{Resolver: plain, Logger: logger, SkillsMap: *skillsMap, Memory: plainMemory, MemoryMap: *memoryMap, MemoryTTL: noteTTL, SharedNotes: sharedNotes}))
	if accessSvc != nil {
		router := newTenantRouter(accessSvc, reg, memory, *skillsMap, logger)
		// Local and open: no auth mode on a loopback address, so a client picks
		// its tenant by path and needs no token. Anywhere else a token is checked.
		router.open = localOpen
		if *shards {
			tc, err := mesh.LoadTLS(*meshTLS)
			if err != nil {
				return nil, fmt.Errorf("-mesh-tls-dir: %w", err)
			}
			cfg, err := ctrl.GetConfig()
			if err != nil {
				return nil, fmt.Errorf("-shards: %w", err)
			}
			pod := os.Getenv("POD_NAME")
			stop, err := joinShards(ctx, shardConfig{
				rest: cfg, namespace: cellNS, pod: pod, readers: *shardReaders,
				mesh:     mesh.New(mesh.Config{Self: pod, Address: *meshAddr, Port: *meshPort, ServiceDNS: *meshSvc, TLS: tc, Logger: logger}),
				sessions: sessions,
				limits:   limits.Limits{AtOnce: *limAtOnce, WritesPerMinute: *limWrites, Notes: *limNotes, Bytes: int64(*limMB) << 20},
			}, reg, accessSvc, cellNotes, router, logger)
			if err != nil {
				return nil, fmt.Errorf("-shards: %w", err)
			}
			closers = append(closers, stop)
			ready, pages = router.shards.rep.Ready, router.pages
			logger.Info().Str("pod", pod).Msg("shards: tenants are shared among the replicas")
		}
		router.maps = engine.MapLimits{MaxMaps: *tenantMaps, MaxBytes: int64(*tenantMapMB) << 20, MaxNodes: *tenantMapNodes}
		if kind == "cells" && !*shards {
			router.refs = tenantmaps.New(tenantmaps.Config{
				Registry: reg, Tenants: accessSvc, Store: cellNotes, Uploads: cellNotes, Fetch: mapregistry.NewClient(*mapLogins),
				Key: tenantKeys(*mapKeys), Limits: router.maps, Fingerprint: fp, Changed: router.forget, Logger: logger,
			})
			if err := router.refs.Sweep(ctx); err != nil {
				logger.Warn().Err(err).Msg("tenant maps: what deleted tenants left was not removed; tried again at the next start")
			}
			if *tenantMaps > 0 {
				go router.refs.Run(ctx, *mapCellEvery)
			}
		} else if *mapLogins != "" || *mapKeys != "" {
			return nil, fmt.Errorf("-map-credentials-dir and -map-keys-dir are for -store cells without -shards")
		}
		if router.open {
			logger.Info().Msg("tenancy: local and open, a tenant is chosen by its path with no token (loopback, no -require-token)")
		}
		var syncs *syncManager
		if !*noImport {
			syncs = &syncManager{reg: reg, svc: accessSvc, every: *syncEvery, logger: logger, running: map[string]*runningSync{}}
			go syncs.loop(ctx)
		}
		defTTL, err := tenantacc.ParseTTL(*tokenTTL)
		if err != nil {
			return nil, fmt.Errorf("-agent-token-ttl: %w", err)
		}
		hooks := tenantadmin.Hooks{
			DefaultTokenTTL: defTTL,
			DeleteMemory: func(ctx context.Context, tenant string) error {
				router.forget(tenant)
				if router.refs != nil {
					if err := router.refs.DeleteTenant(ctx, tenant); err != nil {
						return err
					}
				}
				return reg.RemoveTenantMaps(ctx, tenant)
			},
			Changed: func() {
				router.tenantsChanged()
				if syncs != nil {
					syncs.poke()
				}
			},
		}
		if router.refs != nil {
			hooks.CheckMapSources, hooks.MapKey = checkMapSources, router.refs.PublicKey
		}
		admin := tenantadmin.Handler(accessSvc, hooks)
		// Checks are served from memory; this notices a change another process made to the store.
		go accessSvc.Watch(ctx, 3*time.Second, func() {
			router.tenantsChanged()
			if syncs != nil {
				syncs.poke()
			}
		})
		mux.Handle("/mcp/t/", router)
		mux.Handle("/mcp/admin", admin)
		mux.Handle("/mcp/admin/", admin)
		ts, _ := accessSvc.Tenants(ctx)
		as, _ := accessSvc.Agents(ctx)
		logger.Info().Int("tenants", len(ts)).Int("agents", len(as)).Msg("tenancy: tenant endpoints at /mcp/t/<tenant>, admin tools at /mcp/admin")
		if len(as) == 0 {
			logger.Warn().Msg("tenancy: no agents yet, so no token opens a tenant or the admin endpoint; create the first admin with `xray graph agent-token -admin`")
		}
	}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	// /readyz is for a probe that decides whether to send requests here: a replica that
	// does not know yet who holds what would make them wait (-shards).
	mux.HandleFunc("/readyz", readyHandler(ready))
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, reg.StatusWhere(pageVisibility(r, hideTenants)))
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
		writeJSON(w, scrubMetrics(reg.Metrics(), pageVisibility(r, hideTenants)))
	})

	// GET /ui (+ /ui/*.js) — the browser graph view. Multi-project: the page reads
	// a project selector (populated from /projects) and passes ?project= to /graph
	// and /node, which resolve through the registry (loading/reviving as needed).
	uiHandler := ui.Handler()
	mux.Handle("/ui", uiHandler)
	mux.Handle("/ui/", uiHandler)

	// GET /ws — live hub.Frame stream (search hits + incremental graph
	// updates) so /ui can render a "graph in use" effect instead of polling.
	mux.HandleFunc("/ws", hub.ServeWSVisible(logger, func(r *http.Request) func(string) bool { return pageVisibility(r, hideTenants) }))

	// GET /projects — labels + residency for the UI's project selector.
	mux.HandleFunc("/projects", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, reg.ProjectListWhere(pageVisibility(r, hideTenants)))
	})

	// GET /graph?project=… — the selected project's whole-graph dump for the UI.
	mux.HandleFunc("/graph", func(w http.ResponseWriter, r *http.Request) {
		res, err := reg.ResolveMap(visibleCtx(r.Context(), pageVisibility(r, hideTenants)), r.URL.Query().Get("project"))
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
		out, err := mcpserver.SearchDirect(visibleCtx(r.Context(), pageVisibility(r, hideTenants)),
			mcpserver.Deps{Resolver: reg, Logger: logger},
			r.URL.Query().Get("project"), q, searchLimitParam(r),
			mcpserver.KindsForFilter(r.URL.Query().Get("kind")), index.Select{Attr: attr, Order: order}, r.URL.Query().Get("cutoff") == "gap")
		if err != nil {
			logger.Error().Err(err).Str("q", q).Msg("search failed")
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
		res, err := reg.ResolveByQN(visibleCtx(r.Context(), pageVisibility(r, hideTenants)), qn)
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

	totalNodes, totalEdges := reg.Totals()
	logger.Info().
		Str("addr", *addr).Int("snapshots", registered).
		Int("totalNodes", totalNodes).Int("totalEdges", totalEdges).
		Int("graphTTLMin", *graphTTLMin).Int("routeFanout", *fanout).
		Bool("writable", *writable).Str("skillsMap", *skillsMap).
		Str("memoryMap", *memoryMap).Bool("remember", plainMemory != nil).
		Msg("serving from snapshots; embedder used for queries only")

	var root http.Handler = mux
	if pages != nil {
		root = pages.wrap(mux)
	}
	if *requireToken {
		root = authOnly(accessSvc, sessions, root)
		logger.Info().Msg("auth mode: every route needs an agent token except /healthz")
	}
	return &snapshotServer{handler: httpguard.Wrap(capBody(root), accessCfg), addr: *addr, tls: tlsCfg, health: *healthAddr, ready: ready, reg: reg, logger: logger, close: closeAll}, nil
}

// maxRequestBytes caps a request body. An MCP call carries one tool call; the
// largest is a note, capped below it (mcpserver.MaxNoteBytes), so 1 MiB leaves
// room and stops one agent from feeding the server unbounded bodies (audit T9).
const maxRequestBytes = 1 << 20

func capBody(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil && !isMapUpload(r) {
			r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
		}
		h.ServeHTTP(w, r)
	})
}

// loopbackHost reports whether an -allowed-hosts entry (a host, with or without
// a port) names this machine only: localhost or a loopback address.
func loopbackHost(h string) bool {
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	}
	h = strings.Trim(h, "[]")
	if strings.EqualFold(h, "localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// tendNoteCells gives notes without a shard label theirs and removes the marks of
// forgotten notes when their time is over (ADR-073), once a minute for as long as
// the server runs: a replica of an older version can still write notes without the
// label. Every replica may do it at once: each write is conditional.
func tendNoteCells(ctx context.Context, notes *cellstore.Notes, logger zerolog.Logger) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		if n, err := notes.LabelShards(ctx); err != nil {
			logger.Warn().Err(err).Msg("notes: shard labels not written yet, tried again in a minute")
		} else if n > 0 {
			logger.Info().Int("notes", n).Msg("notes: shard labels added")
		}
		if _, err := notes.SweepMarks(ctx, time.Now()); err != nil {
			logger.Warn().Err(err).Msg("notes: marks of forgotten notes not removed yet, tried again in a minute")
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
