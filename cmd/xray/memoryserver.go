package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/go-logr/zerologr"
	corev1 "k8s.io/api/core/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	_ "k8s.io/client-go/plugin/pkg/client/auth"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/scheme"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	msengine "github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	msindex "github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	graphmcp "github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/viewer"
	"github.com/triageagent-dev/x-ray/v2/internal/embedclient"
	"github.com/triageagent-dev/x-ray/v2/internal/observability"
	"github.com/triageagent-dev/x-ray/v2/internal/version"
	"github.com/triageagent-dev/x-ray/v2/internal/webui"
	"github.com/triageagent-dev/x-ray/v2/internal/xray"
	"github.com/triageagent-dev/x-ray/v2/pkg/leaderlease"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore/index"
	"github.com/triageagent-dev/x-ray/v2/pkg/mesh"
)

// memoryServer is the memory server: its options and what it is made of. The parts are
// set up in the order of main.
type memoryServer struct {
	*options
	logger    zerolog.Logger
	otelToken *observability.BearerToken
	mcpToken  atomic.Value // the shared bearer of --mcp-token-secret, "" until the Secret is read

	memory  *xray.MemoryStore
	config  *xray.ConfigWatcher
	secrets *xray.SecretStore
	maps    *graphmcp.Deps // nil without --mental-maps-dir

	syncer   *xray.CellSyncer // nil without a cluster
	mesh     *mesh.Mesh       // nil without --mesh-tls-dir
	meshSelf string           // this replica's name on the mesh

	web *xray.Server
}

func newMemoryServer(o *options, logger zerolog.Logger) *memoryServer {
	s := &memoryServer{options: o, logger: logger, otelToken: &observability.BearerToken{}, secrets: xray.NewSecretStore()}
	s.mcpToken.Store("")
	if err := observability.ConfigureOTel(context.Background(), s.otelEndpoint, s.otelServiceName, s.otelProject, s.otelToken, s.logger); err != nil {
		log.Warn().Err(err).Msg("otel tracing init failed — continuing without tracing")
	}
	s.openMemory()
	s.config = xray.NewConfigWatcher(s.memory)
	// Code graph (ADR-045): when a snapshot dir is configured, load the per-project
	// graphs and expose their read functions as NATIVE in-process voice tools
	// (search_code etc. — direct calls, no MCP). CGO-free: snapshots carry parsed
	// nodes + cached vectors, so the embedder only embeds queries at search time.
	// NON-FATAL: a bad/mismatched snapshot dir logs and continues WITHOUT code
	// tools — it must never take down the server (and with it MCP auth).
	// Built BEFORE the k8s block so the CellSyncer can wire the registry as a
	// MapRegistrar before SeedAll / the first reconcile fires (else graph-carrying
	// cells present at startup would never register as maps).
	if s.memMapsDir != "" {
		if s.embedEndpoint == "" {
			log.Error().Msg("--mental-maps-dir set but --embedding-endpoint is empty; code-graph tools disabled")
		} else if deps := loadMemsnapGraph(s.memMapsDir, s.memMapsKeyFile, s.embedEndpoint, s.embedModel, s.embedDims, s.embedMaxInputChars, s.embedMaxInputTokens, s.memMapsRouteFanout, s.memMapsTTLMin, s.logger); deps != nil {
			s.maps = deps
		}
	}
	return s
}

// openMemory makes the store: semantic with Vertex AI or a gateway, by keywords if
// neither is set or can be reached.
func (s *memoryServer) openMemory() {
	if s.embedEndpoint != "" || s.gcpProject != "" {
		embedder, err := index.NewEmbedder(context.Background(), s.embedEndpoint, s.embedModel, s.gcpProject, s.gcpLocation, s.embedDims, s.embedMaxInputChars, log.Logger)
		if err != nil {
			log.Warn().Err(err).Msg("embedding init failed — using keyword memory")
			s.memory = xray.NewMemoryStore()
		} else {
			embedder.SetMaxInputTokens(s.embedMaxInputTokens)
			log.Info().Str("endpoint", embedclient.Display(s.embedEndpoint)).Str("project", s.gcpProject).Str("model", s.embedModel).Float64("score_gap", s.semanticScoreGap).Bool("lexical_shortcircuit", s.searchLexicalShortCircuit).Msg("HNSW semantic memory enabled")
			s.memory = xray.NewMemoryStoreWithEmbedder(embedder, s.logger)
			s.memory.SetSemanticScoreGap(float32(s.semanticScoreGap))
			s.memory.SetLexicalShortCircuit(s.searchLexicalShortCircuit)
		}
	} else {
		s.memory = xray.NewMemoryStore()
	}
	s.memory.SetEpisodicTTL(s.episodicTTL) // forget episodic memories older than this (ADR-020)
	s.memory.SetRecallShaping(s.searchRecallShaping)
	s.memory.SetWriteDedup(s.memoryWriteDedup)
}

// connectCluster follows the MemoryCells and Secrets of the namespace. Without a
// cluster the server keeps its memory to itself.
func (s *memoryServer) connectCluster() {
	k8sCfg, err := ctrl.GetConfig()
	if err != nil {
		s.logger.Warn().Err(err).Msg("no k8s config — Secret watch and MemoryCell sync disabled")
		return
	}
	// Build scheme: core k8s types (Secret) + MemoryCell CRD.
	sc, _ := (&scheme.Builder{GroupVersion: mcell.GroupVersion}).Build()
	_ = mcell.AddToScheme(sc)
	_ = clientgoscheme.AddToScheme(sc)

	mgr, mgrErr := ctrl.NewManager(k8sCfg, ctrl.Options{
		Scheme: sc,
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{s.namespace: {}},
			// managedFields are server-side-apply bookkeeping this process never
			// reads, and a large share of each cached object.
			DefaultTransform: cache.TransformStripManagedFields(),
		},
		// Disable built-in metrics and health servers — we run our own HTTP server.
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		LeaderElection:         false,
		Logger:                 zerologr.New(&s.logger),
	})
	if mgrErr != nil {
		s.logger.Warn().Err(mgrErr).Msg("controller-runtime manager init failed — k8s sync disabled")
		return
	}
	s.syncer = xray.NewCellSyncer(mgr.GetClient(), s.memory, s.logger)
	s.syncer.SetRegistryPullSecret(s.registryPullSecret)
	if s.leaderElect {
		s.electLeader(mgr, k8sCfg)
	}
	if s.meshTLSDir != "" {
		s.joinMesh()
	}

	// Let graph-carrying MemoryCells (Data["graph"], or Data["graphRef"] — a
	// digest-pinned OCI artifact the server pulls) register as in-memory maps
	// via the same registry the mounted snapshots use — no image-volume, no
	// restart. Deps.Resolver is the concrete *engine.Registry, which satisfies
	// MapRegistrar. Wired here — before SetupWithManager and SeedAll — so startup
	// and replayed cells register. No-op when the code graph is off.
	if s.maps != nil {
		if reg, ok := s.maps.Resolver.(xray.MapRegistrar); ok {
			s.syncer.SetMapRegistrar(reg)
			log.Info().Msg("graph-carrying MemoryCells will register as in-memory maps")
		}
	}

	// Register field indexes before the cache starts.
	if err := registerCellIndexes(mgr); err != nil {
		s.logger.Warn().Err(err).Msg("cell field index registration failed")
	}

	// Register the reconciler.
	if err := s.syncer.SetupWithManager(mgr); err != nil {
		s.logger.Warn().Err(err).Msg("CellSyncer controller setup failed")
	}

	s.watchCluster(mgr)
	s.persistSignIns()
	s.startCluster(mgr)
}

// electLeader has one replica do the work that must be done once.
func (s *memoryServer) electLeader(mgr ctrl.Manager, k8sCfg *rest.Config) {
	elector := leaderlease.New(leaderlease.Config{
		RestConfig: k8sCfg,
		Namespace:  s.namespace,
		Name:       s.leaderLeaseName,
		Logger:     s.logger,
	})
	// A replica that takes the lease writes back what the one before it
	// left undone (a cell without a stored vector), so it re-runs the
	// startup backfill, which skipped its writes while it was a follower.
	elector.SetCallbacks(func() {
		s.memory.FlushStats() // the leader writes the stats: write what has gathered
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		if err := s.syncer.SeedAll(ctx, s.namespace); err != nil {
			s.logger.Warn().Err(err).Msg("MemoryCell backfill on taking the lease failed")
		}
	}, nil)
	if err := mgr.Add(elector); err != nil {
		s.logger.Fatal().Err(err).Msg("leader election: add to manager failed")
	}
	s.syncer.SetLeader(elector.IsLeader)
	s.memory.SetLeader(elector.IsLeader)
	s.logger.Info().Str("lease", s.leaderLeaseName).Msg("leader election on — one replica runs the sweeps and cell write-backs")
}

// joinMesh shares counters, sign-ins and OAuth clients with the other replicas.
func (s *memoryServer) joinMesh() {
	tc, err := mesh.LoadTLS(s.meshTLSDir)
	if err != nil {
		s.logger.Fatal().Err(err).Msg("--mesh-tls-dir")
	}
	self := os.Getenv("POD_NAME")
	if self == "" {
		self, _ = os.Hostname()
	}
	s.meshSelf = self
	s.mesh = mesh.New(mesh.Config{Self: self, Address: s.meshAddress, Port: s.meshPort, ServiceDNS: s.meshService, TLS: tc, Logger: s.logger})
	s.memory.JoinMesh(s.mesh, self, s.logger)
	if !s.leaderElect {
		s.logger.Warn().Msg("the replica mesh is on without --leader-elect: every replica writes the stats to the cell")
	}
	s.logger.Info().Str("self", self).Str("service", s.meshService).Msg("replica mesh on — counters, token spend, logins, OAuth clients and codes are shared")
}

// watchCluster follows the configuration cell and the Secrets.
func (s *memoryServer) watchCluster(mgr ctrl.Manager) {
	// Dedicated informer for the system_configuration MemoryCell — isolated from
	// the general memory cache so voice config is never affected by List queries.
	if cellInf, cellInfErr := mgr.GetCache().GetInformer(context.Background(), &mcell.MemoryCell{}); cellInfErr == nil {
		cellInf.AddEventHandler(s.config.EventHandlerFuncs()) //nolint:errcheck
		s.logger.Info().Str("cr", xray.SystemConfigCRName).Msg("system_configuration watcher registered")
	} else {
		s.logger.Warn().Err(cellInfErr).Msg("system_configuration informer failed")
	}

	// Wire all Secrets into secretStore — used for MCP server token resolution.
	if secInf, secInfErr := mgr.GetCache().GetInformer(context.Background(), &corev1.Secret{}); secInfErr == nil {
		secInf.AddEventHandler(s.secrets.SecretEventHandlerFuncs()) //nolint:errcheck
		s.logger.Info().Msg("secret store watcher registered")
	} else {
		s.logger.Warn().Err(secInfErr).Msg("secret store informer failed")
	}

	s.watchToken(mgr, s.otelTokenSecret, "otel", s.otelToken.Set)
	s.watchToken(mgr, s.mcpTokenSecret, "mcp", func(token string) { s.mcpToken.Store(token) })
}

// watchToken calls set with the key "token" of the Secret name, now and on each change.
func (s *memoryServer) watchToken(mgr ctrl.Manager, name, what string, set func(string)) {
	if name == "" {
		return
	}
	informer, err := mgr.GetCache().GetInformer(context.Background(), &corev1.Secret{})
	if err != nil {
		s.logger.Warn().Err(err).Str("secret", name).Msg(what + " token watcher failed")
		return
	}
	load := func(obj any) {
		if sec, ok := obj.(*corev1.Secret); ok && sec.Namespace == s.namespace && sec.Name == name {
			set(string(sec.Data["token"]))
			s.logger.Info().Str("secret", name).Msg(what + " token loaded")
		}
	}
	informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{ //nolint:errcheck
		AddFunc:    load,
		UpdateFunc: func(_, obj any) { load(obj) },
	})
}

// persistSignIns keeps sessions and MCP clients over a restart.
func (s *memoryServer) persistSignIns() {
	// Set the session-persistence HMAC key BEFORE the manager starts. The
	// informer replays the existing system_configuration CR as an Add event
	// during WaitForCacheSync (below), which drives restoreSessions exactly
	// once. If the key were set after mgr.Start (as it was originally), that
	// one restore would run with an empty key, silently restore nothing, and
	// never fire again (the CR is unchanged) — so every restart logged users
	// out despite a valid row in the CR. The flush callback only marks stats
	// dirty; the actual CR write needs the writer wired below, which happens
	// before any flush can fire. See ADR-047.
	if key := sessionHMACKey(s.githubClientSecret, s.azureClientSecret, s.googleClientSecret, s.oidcClientSecret); key != nil {
		xray.SetSessionPersistence(key, s.memory.FlushStats)
		s.logger.Info().Msg("session persistence enabled — logins survive restart, shared across replicas")
	} else {
		s.logger.Warn().Msg("no OAuth client secret — session persistence disabled (logins lost on restart)")
	}

	// Persist MCP OAuth dynamic-client registrations to CR status (ADR-049),
	// also wired BEFORE mgr.Start for the same reason: the CR replays once
	// during cache-sync and that is when restoreOAuthClients must already have
	// its flush hook set. Without this, Claude Code's cached client_id is
	// unknown after a restart and /authorize returns "redirect_uri not
	// registered". The registrations are non-secret (client_id + redirect_uris).
	xray.SetOAuthClientPersistence(s.memory.FlushStats)
	s.logger.Info().Msg("MCP OAuth client persistence enabled — DCR registrations survive restart")
}

// startCluster starts the manager, waits for its cache, and starts the work that goes on
// in the background.
func (s *memoryServer) startCluster(mgr ctrl.Manager) {
	// Start the manager (cache + reconciler) in the background.
	mgrCtx, mgrCancel := context.WithCancel(context.Background())
	go func() {
		if err := mgr.Start(mgrCtx); err != nil {
			s.logger.Error().Err(err).Msg("controller-runtime manager exited")
		}
	}()

	// Block until the cache has a full initial list from the API server.
	// mgrCtx is the process lifetime — no artificial timeout; if the API server
	// is unreachable the pod stays unready and Kubernetes won't route traffic to it.
	if !mgr.GetCache().WaitForCacheSync(mgrCtx) {
		s.logger.Warn().Msg("cache sync interrupted — serving with partial data")
	}

	// Wire the cache reader so List/KeywordSearch use cache indexes.
	s.memory.SetCacheReader(mgr.GetCache(), s.namespace)
	// Wire the full client so flushStats can update CR status.
	s.memory.SetWriter(mgr.GetClient())
	s.logger.Info().Msg("cache reader wired — keyword search uses cache indexes")

	// Start the single debounced stats-flusher (ADR-047): the hot path
	// (search/voice/login) only marks stats dirty; this loop writes the CR at
	// most once per interval, and only when something changed. Replaces the
	// old per-request synchronous flush so search throughput is not gated on an
	// etcd round-trip and N replicas don't hammer one object. mgrCtx bounds it
	// to process lifetime and triggers a final flush on shutdown.
	s.memory.StartStatsFlusher(mgrCtx, 5*time.Second)

	// Forget mechanism (ADR-020): periodically delete episodic memories past
	// --episodic-ttl. No-op when the TTL is 0. Hourly is fine — read-time
	// filtering already hides expired memories instantly; this only reclaims
	// storage. mgrCtx bounds it to process lifetime.
	s.memory.StartEpisodicReaper(mgrCtx, s.syncer, time.Hour)

	// General retention sweep (decay by default): periodically delete any
	// memory item past its StaleAfter deadline, across all non-exempt kinds
	// — the general counterpart to the episodic-only reaper above. No-op
	// when --retention-sweep-interval is 0. mgrCtx bounds it to process
	// lifetime.
	s.syncer.StartRetentionSweep(mgrCtx, s.namespace, s.retentionSweepInterval)

	// Embedding backfill: give CRs that lack spec.embedding a vector and patch it back.
	// The cache now holds all items; this pass only calls the embedder for new/stripped CRs.
	go func() {
		if err := s.syncer.SeedAll(mgrCtx, s.namespace); err != nil {
			s.logger.Warn().Err(err).Msg("MemoryCell embedding backfill failed")
		}
	}()

	// Cancel manager on process exit.
	go func() {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
		<-ch
		mgrCancel()
	}()
}

// newWeb makes the HTTP server: the API, the UI, sign-in and, when they are configured,
// the maps, voice and MCP.
func (s *memoryServer) newWeb() {
	uiOrigins := splitAndTrim(s.uiCallbackOrigins)
	if len(uiOrigins) > 0 {
		s.logger.Info().Strs("origins", uiOrigins).Msg("cross-origin UI login hand-off enabled (?ui=)")
	}
	ghCfg := xray.GitHubOAuthConfig{
		ClientID:          s.githubClientID,
		ClientSecret:      s.githubClientSecret,
		Org:               s.githubOrg,
		Team:              s.githubTeam,
		PublicURL:         s.publicURL,
		UICallbackOrigins: uiOrigins,
	}
	azCfg := xray.AzureOAuthConfig{
		ClientID:          s.azureClientID,
		ClientSecret:      s.azureClientSecret,
		TenantID:          s.azureTenantID,
		PublicURL:         s.publicURL,
		UICallbackOrigins: uiOrigins,
	}
	// In dev mode CORS allows all origins; in prod lock to the configured public URL's origin.
	allowedOrigin := publicOrigin(s.publicURL)
	if s.dev {
		allowedOrigin = ""
	}
	s.web = xray.NewServer(s.logger, s.memory, s.uiAssets(), ghCfg, azCfg, allowedOrigin, s.maxRequestBytes, s.config,
		xray.WithGoogleOAuth(xray.GoogleOAuthConfig{
			ClientID:          s.googleClientID,
			ClientSecret:      s.googleClientSecret,
			Domain:            s.googleDomain,
			PublicURL:         s.publicURL,
			UICallbackOrigins: uiOrigins,
		}),
		xray.WithOIDCOAuth(xray.OIDCOAuthConfig{
			Issuer:            s.oidcIssuer,
			ClientID:          s.oidcClientID,
			ClientSecret:      s.oidcClientSecret,
			Group:             s.oidcGroup,
			GroupsClaim:       s.oidcGroupsClaim,
			Scopes:            s.oidcScopes,
			PublicURL:         s.publicURL,
			UICallbackOrigins: uiOrigins,
		}),
		xray.WithBasePath(xray.BasePath(s.publicURL)))
	if s.mesh != nil {
		s.web.JoinMesh(s.mesh, s.meshSelf) // a sign-in may complete on any replica
	}

	// The maps loaded by --mental-maps-dir (and any carried in MemoryCells) get a
	// browser graph page at /v1/maps/, behind the same sign-in as the API.
	if s.maps != nil {
		if maps, ok := s.maps.Resolver.(viewer.Maps); ok {
			s.web.SetMaps(viewer.Handler(s.web.MapsPrefix(), maps, *s.maps, version.Version))
			log.Info().Str("path", s.web.MapsPrefix()).Msg("mental maps graph page enabled")
		}
	}
	if s.gcpProject != "" || s.geminiAPIKey != "" {
		s.enableVoice(allowedOrigin)
	}
	if s.mcpOAuth {
		s.enableMCP()
	}
}

// uiAssets is the web UI, nil when there is none to serve.
//
// The web UI is part of the binary when it was built with one ("make ui" stages
// the export for //go:embed), and --ui=false serves the API alone. A binary
// built without the export has no UI to serve, which is not an error.
func (s *memoryServer) uiAssets() fs.FS {
	var uiFS fs.FS
	if s.webUI {
		if assets, ok := webui.Assets(); ok {
			uiFS = assets
			if base := xray.BasePath(s.publicURL); !webui.BuiltFor(assets, base) {
				s.logger.Warn().Str("base_path", base).Msg("the embedded UI was built for another base path, so its pages will not load: build it with make build BASE_PATH=<the --public-url path>")
			}
			s.logger.Info().Msg("web UI embedded: serving it at /")
		} else {
			s.logger.Info().Msg("this binary was built without the web UI (make ui); serving the API only")
		}
	}
	return uiFS
}

func (s *memoryServer) enableVoice(allowedOrigin string) {
	voiceLoc := s.voiceLocation
	if voiceLoc == "" {
		voiceLoc = s.gcpLocation
	}
	vm := xray.NewVoiceManager(s.memory, s.config, s.secrets, s.syncer, s.namespace, s.gcpProject, voiceLoc, s.geminiAPIKey, s.voiceModel, s.voiceName, s.userDailyAudioTokenLimit, s.voiceMaxOutputTokens, s.headroomLimit, s.affectiveDialog, s.proactiveAudio, s.voiceSessionResumption, s.voiceContextTriggerTokens, s.voiceContextTargetTokens, allowedOrigin, s.maxConcurrentVoice, s.logger)
	vm.SetMemMaps(s.maps) // native code-graph voice tools (ADR-045); no-op when nil
	s.web.SetVoiceManager(vm)
	log.Info().Msg("voice (Gemini Live) enabled at /v1/voice")
}

// enableMCP serves MCP with OAuth: an OAuth 2.1 authorization server beside the MCP resource
// endpoint on the main server. The endpoint accepts X-Ray-issued JWTs and, when
// configured, the static --mcp-token-secret as a full-scope fallback.
func (s *memoryServer) enableMCP() {
	issuer := s.publicURL
	if issuer == "" {
		issuer = "http://localhost" + s.httpAddr // dev default
	}
	resourceURL := s.mcpResourceURL
	if resourceURL == "" {
		resourceURL = strings.TrimRight(issuer, "/") + "/mcp"
	}
	// Derive the MCP JWT signing key from the same OAuth client secrets as the
	// session HMAC key (ADR-050), so every replica converges on one key and
	// cross-replica token validation works. nil seed (no secret) ⇒ random
	// per-process key, single-replica only.
	mcpSeed := xray.MCPSigningSeed(s.githubClientSecret, s.azureClientSecret, s.googleClientSecret, s.oidcClientSecret)
	mcpAuth, err := xray.NewMCPAuthorizer(issuer, resourceURL, s.mcpTokenTTL, s.dev, nil, mcpSeed, s.logger)
	if err != nil {
		log.Fatal().Err(err).Msg("MCP authorizer init failed")
	}
	// MCP is admin-only unless --mcp-member-access is set: gate OAuth token issuance on the live writeAllowedUsers
	// allowlist (userHashes) from the system_configuration CR — same source the
	// voice write-gate uses. Empty list ⇒ deny all (fail-closed); the static
	// --mcp-token-secret bearer remains the out-of-band full-access admin path.
	mcpAuth.SetAllowFn(func() []string { return s.config.Get().WriteAllowedUsers })
	if s.mesh != nil {
		mcpAuth.JoinMesh(s.mesh)
	}
	mcpAuth.SetMemberAccess(s.mcpMemberAccess)
	if s.mcpStaticClientID != "" || s.mcpStaticClientRedirects != "" {
		if err := mcpAuth.SetStaticClient(s.mcpStaticClientID, splitAndTrim(s.mcpStaticClientRedirects)); err != nil {
			log.Fatal().Err(err).Msg("--mcp-static-client-id / --mcp-static-client-redirect-uris")
		}
		s.logger.Info().Str("client_id", s.mcpStaticClientID).Msg("pre-registered MCP client")
	}
	mcpHandler := xray.NewMCPServer(s.memory, s.logger, func() string { return s.mcpToken.Load().(string) }, mcpAuth, s.syncer, s.namespace, s.maps, s.mcpListMemoryMaxLimit, s.mcpSearchMemoryMaxLimit, s.mcpRecentMemoryMaxLimit)
	s.web.SetMCPAuth(mcpAuth, mcpHandler)
	log.Info().Str("issuer", issuer).Str("resource", resourceURL).Bool("dev", s.dev).Msg("MCP OAuth enabled at /mcp (+ /.well-known, /authorize, /token)")
}

// run serves until the process is told to stop.
func (s *memoryServer) run() {
	if s.mesh != nil {
		go func() {
			if err := s.mesh.Start(context.Background()); err != nil {
				s.logger.Error().Err(err).Msg("replica mesh stopped")
			}
		}()
		go s.memory.RunMesh(context.Background(), s.mesh)
	}

	httpServer := &http.Server{
		Addr:        s.httpAddr,
		Handler:     s.web.Handler(),
		IdleTimeout: 120 * time.Second,
		// ReadTimeout and WriteTimeout intentionally unset — WebSocket connections
		// hijack the underlying TCP conn and manage their own timeouts; HTTP-level
		// timeouts fire on quiet voice sessions and drop the connection mid-session.
	}

	// MCP is served on the main server under /mcp when --mcp-oauth is on.
	if s.mcpAddr != "" && !s.mcpOAuth {
		s.listenMCP()
	}
	if s.metricsAddr != "" {
		s.listenMetrics()
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-quit
		log.Info().Msg("shutting down")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		httpServer.Shutdown(ctx) //nolint:errcheck
	}()

	log.Info().Str("addr", s.httpAddr).Msg("xray server ready")
	if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal().Err(err).Msg("server failed")
	}
}

// listenMCP serves MCP on an address of its own, with the shared token only.
func (s *memoryServer) listenMCP() {
	mcpServer := &http.Server{
		Addr:        s.mcpAddr,
		Handler:     xray.NewMCPServer(s.memory, s.logger, func() string { return s.mcpToken.Load().(string) }, nil, s.syncer, s.namespace, s.maps, s.mcpListMemoryMaxLimit, s.mcpSearchMemoryMaxLimit, s.mcpRecentMemoryMaxLimit),
		ReadTimeout: 30 * time.Second,
	}
	go func() {
		log.Info().Str("addr", s.mcpAddr).Msg("xray MCP server ready")
		if err := mcpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error().Err(err).Msg("xray MCP server failed")
		}
	}()
}

func (s *memoryServer) listenMetrics() {
	metricsHandler, err := observability.ConfigureMetrics(s.logger)
	if err != nil {
		log.Error().Err(err).Msg("metrics init failed — /metrics disabled")
	} else {
		mux := http.NewServeMux()
		mux.Handle("/metrics", metricsHandler)
		metricsServer := &http.Server{Addr: s.metricsAddr, Handler: mux, ReadTimeout: 30 * time.Second}
		go func() {
			log.Info().Str("addr", s.metricsAddr).Msg("Prometheus metrics server ready at /metrics")
			if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Error().Err(err).Msg("metrics server failed")
			}
		}()
	}
}

// registerCellIndexes adds field indexes to the manager cache for MemoryCell.
// Must be called before mgr.Start().
func registerCellIndexes(mgr ctrl.Manager) error {
	ctx := context.Background()
	idx := mgr.GetFieldIndexer()

	fields := map[string]func(*mcell.MemoryCell) string{
		"spec.kind":    func(c *mcell.MemoryCell) string { return c.Spec.Kind },
		"spec.subject": func(c *mcell.MemoryCell) string { return c.Spec.Subject },
		"spec.status":  func(c *mcell.MemoryCell) string { return c.Spec.Status },
		"spec.id":      func(c *mcell.MemoryCell) string { return c.Spec.ID },
	}
	for field, extract := range fields {
		f := extract // capture
		if err := idx.IndexField(ctx, &mcell.MemoryCell{}, field,
			func(obj client.Object) []string {
				return []string{f(obj.(*mcell.MemoryCell))}
			}); err != nil {
			return err
		}
	}
	return nil
}

// loadMemsnapGraph builds the read-only code-graph registry from a snapshot dir and
// returns graphmcp.Deps for the NATIVE voice tools (no MCP). Returns nil (and logs)
// on any failure — the caller continues without code tools, so a snapshot problem
// can never crash the server. Snapshots are rebuilt offline by the CGO build of this binary.
func loadMemsnapGraph(dir, keyFile, embedEndpoint, embedModel string, embedDims, embedMaxInputChars, embedMaxInputTokens, fanout, ttlMin int, logger zerolog.Logger) *graphmcp.Deps {
	emb, err := msindex.NewEmbedder(context.Background(), embedEndpoint, embedModel, embedDims, embedMaxInputChars, logger)
	if err != nil {
		log.Error().Err(err).Msg("code-graph embedder init failed; code tools disabled")
		return nil
	}
	emb.SetMaxInputTokens(embedMaxInputTokens)
	fp := msengine.EmbedFingerprint{Model: embedModel, Dims: embedDims, MaxInputChars: embedMaxInputChars, MaxInputTokens: embedMaxInputTokens}
	reg := msengine.NewRegistry(emb, fp, fanout, time.Duration(ttlMin)*time.Minute, false, logger)
	if keyFile == "" {
		keyFile = os.Getenv("XRAY_SNAPSHOT_KEY")
	}
	if keyFile != "" {
		keys, err := msengine.LoadSnapshotKeys(keyFile, "")
		if err != nil {
			log.Error().Err(err).Msg("snapshot key unreadable; code-graph tools disabled")
			return nil
		}
		reg.SetSnapshotKeys(keys)
	}

	// Find snapshots at the top level AND one level down. Per-repo image-volumes
	// (ADR-045) each mount at /snapshots/<repo>/, so a flat top-level glob would
	// miss them; a single packed image lands them at the top level. Cover both.
	var matches []string
	if err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return nil // skip unreadable entries; don't abort the whole walk
		}
		if !d.IsDir() && strings.HasSuffix(p, ".graph.gob.gz") {
			matches = append(matches, p)
		}
		return nil
	}); err != nil {
		log.Error().Err(err).Str("dir", dir).Msg("code-graph walk failed; code tools disabled")
		return nil
	}
	registered := 0
	for _, path := range matches {
		if err := reg.AddSnapshot(path); err != nil {
			log.Error().Err(err).Str("path", path).Msg("skip code-graph snapshot (fingerprint/format)")
			continue
		}
		registered++
	}
	// Zero file snapshots is NOT fatal: maps can also arrive at runtime carried in
	// MemoryCells (Data["graph"] → CellSyncer.AddSnapshotBytes). Keep the registry
	// alive so those can register. Only a hard walk failure disables the feature
	// (handled above). When files were found but ALL rejected, that's a fingerprint/
	// format mismatch worth flagging — but still non-fatal.
	if registered == 0 {
		if len(matches) > 0 {
			log.Warn().Str("dir", dir).Int("found", len(matches)).
				Msg("all file snapshots rejected (fingerprint/format?) — registry kept for MemoryCell-carried maps only")
		} else {
			log.Info().Str("dir", dir).Msg("no file snapshots — registry ready for MemoryCell-carried maps")
		}
	}
	reg.StartSweeper(context.Background())
	// Watch the snapshot dir for file-dropped maps only when it exists. With OCI
	// map mounts removed (maps arrive via MemoryCells), the dir is often absent —
	// watching it would just log a misleading "no such file or directory" warning.
	// Cell-carried maps reload via the CellSyncer, not this watcher, so skipping it
	// costs nothing here.
	if _, statErr := os.Stat(dir); statErr == nil {
		if err := reg.WatchDir(context.Background(), dir); err != nil {
			log.Warn().Err(err).Msg("code-graph dir watch disabled (added snapshots need a restart)")
		}
	} else {
		log.Info().Str("dir", dir).Msg("code-graph dir absent — file-drop watch skipped (MemoryCell-carried maps unaffected)")
	}
	nodes, edges := reg.Totals()
	log.Info().Int("snapshots", registered).Int("nodes", nodes).Int("edges", edges).Msg("code graph loaded (native voice tools)")
	return &graphmcp.Deps{Resolver: reg, Logger: logger}
}

// sessionHMACKey derives the key used to hash session tokens before they are
// persisted to CR status (ADR-047). It is SHA-256 over the configured OAuth
// client secret(s): stable across restarts and identical across replicas (both
// read the same Secret), so a token hashed on one pod validates on another, yet
// it never exposes the client secret itself. Returns nil when no secret is set —
// the caller then leaves sessions in-memory only.
func sessionHMACKey(secrets ...string) []byte {
	h := sha256.New()
	any := false
	for _, s := range secrets {
		if s == "" {
			continue
		}
		any = true
		h.Write([]byte(s))
		h.Write([]byte{0}) // domain-separate the inputs
	}
	if !any {
		return nil
	}
	// Bind the digest to this purpose so it can't collide with another use of the
	// same secret material.
	h.Write([]byte("xray-session-hmac-v1"))
	return h.Sum(nil)
}

// splitAndTrim turns a comma-separated flag value into a slice, dropping empty
// entries so a trailing comma or a blank Helm value yields nil rather than a
// list containing "" — which resolveUIOrigin would otherwise have to special-case.
func splitAndTrim(csv string) []string {
	var out []string
	for _, p := range strings.Split(csv, ",") {
		if v := strings.TrimSpace(p); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// isLoopbackAddr reports whether a listen address binds only the loopback
// interface. An empty host (":8080") and the unspecified addresses bind all of
// them.
func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// checkStaticClientFlags refuses the pre-registered client flags without
// --mcp-oauth, where they would otherwise be ignored without a word.
func checkStaticClientFlags(mcpOAuth bool, clientID, redirectURIs string) error {
	if !mcpOAuth && (clientID != "" || redirectURIs != "") {
		return errors.New("--mcp-static-client-id and --mcp-static-client-redirect-uris take effect only with --mcp-oauth")
	}
	return nil
}

// publicOrigin is the scheme and host of the public URL, which is all a browser
// sends as Origin; the path the server is mounted under is not part of it.
func publicOrigin(publicURL string) string {
	u, err := url.Parse(publicURL)
	if err != nil || u.Host == "" {
		return publicURL
	}
	return u.Scheme + "://" + u.Host
}
