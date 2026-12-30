package main

import (
	"flag"
	"os"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"github.com/triageagent-dev/x-ray/v2/internal/xray"
	"github.com/triageagent-dev/x-ray/v2/pkg/leaderlease"
)

// options are the flags of the memory server, `xray` without a subcommand.
type options struct {
	httpAddr                  string
	mcpAddr                   string
	metricsAddr               string
	mcpTokenSecret            string
	logLevel                  string
	namespace                 string
	embedEndpoint             string
	embedModel                string
	embedDims                 int
	embedMaxInputChars        int
	embedMaxInputTokens       int
	semanticScoreGap          float64
	searchLexicalShortCircuit bool
	searchRecallShaping       bool
	memoryWriteDedup          bool
	memMapsDir                string
	webUI                     bool
	memMapsKeyFile            string
	memMapsRouteFanout        int
	memMapsTTLMin             int
	gcpProject                string
	gcpLocation               string
	voiceLocation             string
	geminiAPIKey              string
	voiceModel                string
	voiceName                 string
	userDailyAudioTokenLimit  int64
	voiceMaxOutputTokens      int
	headroomLimit             int
	affectiveDialog           bool
	proactiveAudio            bool
	voiceSessionResumption    bool
	voiceContextTriggerTokens int
	voiceContextTargetTokens  int
	maxConcurrentVoice        int
	maxRequestBytes           int64
	mcpListMemoryMaxLimit     int
	mcpSearchMemoryMaxLimit   int
	mcpRecentMemoryMaxLimit   int
	otelEndpoint              string
	otelTokenSecret           string
	registryPullSecret        string
	otelProject               string
	otelServiceName           string
	githubClientID            string
	githubClientSecret        string
	githubOrg                 string
	githubTeam                string
	publicURL                 string
	uiCallbackOrigins         string
	azureClientID             string
	azureClientSecret         string
	azureTenantID             string
	googleClientID            string
	googleClientSecret        string
	googleDomain              string
	oidcIssuer                string
	oidcClientID              string
	oidcClientSecret          string
	oidcGroup                 string
	oidcGroupsClaim           string
	oidcScopes                string
	accessUsers               string
	accessAdmins              string
	dev                       bool
	allowAnyUser              bool
	mcpOAuth                  bool
	mcpResourceURL            string
	mcpTokenTTL               time.Duration
	mcpStaticClientID         string
	mcpStaticClientRedirects  string
	mcpMemberAccess           bool
	episodicTTL               time.Duration
	retentionSweepInterval    time.Duration
	leaderElect               bool
	leaderLeaseName           string
	meshTLSDir                string
	meshAddress               string
	meshPort                  int
	meshService               string
	trustedProxyHops          int
}

// parseOptions reads the flags, and the OAuth credentials from the environment.
func parseOptions() *options {
	o := &options{}
	flag.StringVar(&o.httpAddr, "http-address", ":8080", "HTTP server listen address")
	flag.StringVar(&o.mcpAddr, "mcp-address", ":8083", "MCP server listen address (empty to disable)")
	flag.StringVar(&o.metricsAddr, "metrics-address", ":9090", "Prometheus /metrics listen address (empty to disable)")
	flag.StringVar(&o.mcpTokenSecret, "mcp-token-secret", "", "k8s Secret name containing MCP Bearer token (key: token)")
	flag.StringVar(&o.logLevel, "log-level", "info", "Log level (trace, debug, info, warn, error)")
	flag.StringVar(&o.namespace, "namespace", "xray", "Kubernetes namespace")
	flag.StringVar(&o.embedEndpoint, "embedding-endpoint", "", "OpenAI-compatible embedding endpoint (enables semantic memory); credentials: env EMBEDDING_API_KEY (sent as a Bearer token) and EMBEDDING_HEADERS (name=value,…)")
	flag.StringVar(&o.embedModel, "embedding-model", "gemini-embedding-001", "Embedding model name")
	flag.IntVar(&o.embedDims, "embedding-dims", 128, "Reduced output dimensionality (Vertex AI native, or gateway via OpenAI \"dimensions\" param for MRL models; 0 = model default)")
	flag.IntVar(&o.embedMaxInputChars, "embedding-max-input-chars", 0, "Hard cap on embed input length in chars before the API call (0 = default 8000, ~2000 tokens). Set below the model's token window × ~4 for small-context gateway/sidecar models; bytes per token vary with the text, so this is a bound, and --embedding-max-input-tokens is the fit.")
	flag.IntVar(&o.embedMaxInputTokens, "embedding-max-input-tokens", 0, "The gateway model's input window in tokens (0 = unknown); an input over it is cut to the longest prefix that fits, counted by the endpoint's own tokenizer (llama.cpp POST /tokenize). nomic-embed-text-v2-moe reads 512.")
	flag.Float64Var(&o.semanticScoreGap, "semantic-score-gap", 0, "Semantic relevance cutoff: drop results more than this absolute cosine gap below the top hit (0, the default, disables the cutoff; 0.02 was the previous default)")
	flag.BoolVar(&o.searchRecallShaping, "search-recall-shaping", true, "Collapse near-duplicate facts in Search results and re-rank by state (an active watch_item first, a mild recency decay); false returns the fused order unchanged")
	flag.BoolVar(&o.memoryWriteDedup, "memory-write-dedup", true, "Land an upsert that restates a stable_fact, operational_pattern, watch_item or hypothesis on the cell it repeats instead of minting a second one")
	flag.BoolVar(&o.searchLexicalShortCircuit, "search-lexical-shortcircuit", false, "Let a full-coverage keyword hit short-circuit Search and skip semantic retrieval (previous behaviour); default false always fuses keyword and semantic results by RRF")
	flag.StringVar(&o.memMapsDir, "mental-maps-dir", "", "Directory of *.graph.gob.gz mental maps (code, service, or other graphs) to serve as NATIVE voice tools (search_graph etc.; ADR-045; empty = off). Requires --embedding-endpoint; --embedding-dims/--embedding-max-input-chars/--embedding-max-input-tokens must match the maps' fingerprint.")
	flag.IntVar(&o.memMapsRouteFanout, "mental-maps-route-fanout", 1, "Number of maps a semantic (no explicit map) graph search consults")
	flag.StringVar(&o.memMapsKeyFile, "mental-maps-snapshot-key", "", "age identity file (from `xray graph keygen`) that opens encrypted snapshots in --mental-maps-dir; a map read encrypted stays encrypted when flushed. Default $XRAY_SNAPSHOT_KEY")
	flag.IntVar(&o.memMapsTTLMin, "mental-maps-ttl-min", 0, "Evict a map's in-memory graph after this many idle MINUTES (0 = never; reloads from the .gob on next use)")
	flag.StringVar(&o.gcpProject, "gcp-project", "", "GCP project for Vertex AI embeddings (alternative to --embedding-endpoint)")
	flag.StringVar(&o.gcpLocation, "gcp-location", "europe-west4", "GCP location for Vertex AI embeddings (and for voice, unless --voice-location is set)")
	flag.StringVar(&o.voiceLocation, "voice-location", "", "GCP location for Gemini Live voice on Vertex AI (default: --gcp-location). gemini-3.8-live is served only on the multi-regions eu and us")
	flag.StringVar(&o.geminiAPIKey, "gemini-api-key", "", "Google AI API key for Gemini Live voice (alternative to --gcp-project)")
	flag.StringVar(&o.voiceModel, "voice-model", "gemini-3.8-live", "Gemini Live model name (baseline; CR system_configuration.voiceModel overrides per session)")
	flag.StringVar(&o.voiceName, "voice-name", "Kore", "Gemini prebuilt voice name")
	flag.Int64Var(&o.userDailyAudioTokenLimit, "user-daily-audio-token-limit", 500000, "Max Gemini Live AUDIO tokens (audio-in + audio-out) an authenticated user may spend per UTC day (0 = unlimited; CR maxUserDailyAudioTokens overrides). Audio is ~all of voice cost and equals the Live Audio billing SKUs. See ADR-042")
	flag.IntVar(&o.maxConcurrentVoice, "max-concurrent-voice", 20, "Cap on simultaneous voice sessions across all users (0 = unlimited)")
	flag.IntVar(&o.voiceMaxOutputTokens, "voice-max-output-tokens", 8192, "Per-turn Gemini Live output token cap so a runaway/adversarial turn fails fast instead of draining the daily quota (0 = unlimited). See AUDIT F-6")
	flag.IntVar(&o.headroomLimit, "headroom-content-limit", 0, "Max chars per search-result item content after markdown-noise stripping; bounds LLM context cost (0 = disabled; CR maxItemContentChars overrides). See ADR-038")
	flag.BoolVar(&o.affectiveDialog, "voice-affective-dialog", false, "Enable Gemini Live affective dialog: model detects emotional tone and adapts responses (native-audio only)")
	flag.BoolVar(&o.proactiveAudio, "voice-proactive-audio", false, "Enable Gemini Live proactive audio: model may stay silent on out-of-context/background speech (native-audio only)")
	flag.BoolVar(&o.voiceSessionResumption, "voice-session-resumption", false, "Resume the Gemini Live session with its latest resumption handle on a GoAway or a dropped connection, keeping the browser connected (CR sessionResumption overrides). See ADR-039")
	flag.IntVar(&o.voiceContextTriggerTokens, "voice-context-trigger-tokens", 0, "Gemini Live sliding-window context compression: once a voice session's context passes this many tokens the oldest turns are dropped (5000-128000; 0 = off; CR contextTriggerTokens overrides). See ADR-039")
	flag.IntVar(&o.voiceContextTargetTokens, "voice-context-target-tokens", 0, "Size the context window is cut to when compression runs, below --voice-context-trigger-tokens (0 = the server's default, half the trigger; CR contextTargetTokens overrides). See ADR-039")
	flag.Int64Var(&o.maxRequestBytes, "max-request-bytes", 1<<20, "Max request body size in bytes for non-WebSocket endpoints (0 = unlimited)")
	flag.IntVar(&o.mcpListMemoryMaxLimit, "mcp-list-memory-max-limit", xray.DefaultMCPListMemoryMaxLimit, "Hard ceiling on list_memory's limit param, regardless of what the MCP caller requests. See ADR-051")
	flag.IntVar(&o.mcpSearchMemoryMaxLimit, "mcp-search-memory-max-limit", xray.DefaultMCPSearchMemoryMaxLimit, "Hard ceiling on search_memory's limit param, regardless of what the MCP caller requests. See ADR-051")
	flag.IntVar(&o.mcpRecentMemoryMaxLimit, "mcp-recent-memory-max-limit", xray.DefaultMCPRecentMemoryMaxLimit, "Hard ceiling on recent_memory's limit param, regardless of what the MCP caller requests. See ADR-051")
	flag.StringVar(&o.otelEndpoint, "otel-endpoint", "", "OTLP gRPC endpoint for tracing (empty = disabled)")
	flag.StringVar(&o.registryPullSecret, "registry-pull-secret", "", "k8s dockerconfigjson Secret (in --namespace) with the registry credentials for pulling a mental_map cell's graphRef artifact; empty = the process's docker config (anonymous in a pod)")
	flag.StringVar(&o.otelTokenSecret, "otel-token-secret", "", "k8s Secret name containing the bearer token for the OTLP endpoint (key: token)")
	flag.StringVar(&o.otelProject, "otel-project", "", "openinference.project.name attribute sent with every span")
	flag.StringVar(&o.otelServiceName, "otel-service-name", "xray", "service.name attribute sent with every span; give each instance its own to tell them apart")
	flag.StringVar(&o.githubClientID, "github-client-id", "", "GitHub OAuth App client ID")
	flag.StringVar(&o.githubClientSecret, "github-client-secret", "", "GitHub OAuth App client secret")
	flag.StringVar(&o.githubOrg, "github-org", "", "Required GitHub org for access")
	flag.StringVar(&o.githubTeam, "github-team", "", "Optional GitHub team slug within org")
	flag.StringVar(&o.publicURL, "public-url", "", "Externally reachable base URL for OAuth callbacks (e.g. https://xray.example.com)")
	flag.StringVar(&o.uiCallbackOrigins, "ui-callback-origins", "", "Comma-separated origins a login may hand the session token to via ?ui=<origin>, for a UI served from a DIFFERENT host than this server (e.g. https://ui.example.com,http://localhost:8080). Empty (default) disables the hand-off: logins always land on this server's own \"/\" and authenticate by cookie. Each entry is matched as an exact scheme+host+port; anything unlisted is ignored, so this can never become an open redirect for a freshly minted token.")
	flag.StringVar(&o.azureClientID, "azure-client-id", "", "Azure AD OAuth app client ID")
	flag.StringVar(&o.azureClientSecret, "azure-client-secret", "", "Azure AD OAuth app client secret")
	flag.StringVar(&o.azureTenantID, "azure-tenant-id", "", "Azure AD tenant ID")
	flag.StringVar(&o.googleClientID, "google-client-id", "", "Google OAuth client ID")
	flag.StringVar(&o.googleClientSecret, "google-client-secret", "", "Google OAuth client secret")
	flag.StringVar(&o.googleDomain, "google-domain", "", "Required Google Workspace domain (the ID token's hd claim) for access")
	flag.StringVar(&o.oidcIssuer, "oidc-issuer", "", "OIDC issuer URL (Authentik, Keycloak, Dex, …), https except on localhost; endpoints come from discovery")
	flag.StringVar(&o.oidcClientID, "oidc-client-id", "", "OIDC client ID")
	flag.StringVar(&o.oidcClientSecret, "oidc-client-secret", "", "OIDC client secret")
	flag.StringVar(&o.oidcGroup, "oidc-group", "", "Required OIDC group for access (the ID token's groups claim)")
	flag.StringVar(&o.oidcGroupsClaim, "oidc-groups-claim", "", "ID token claim that holds group names (default groups); a dotted path such as realm_access.roles reads a nested claim")
	flag.StringVar(&o.oidcScopes, "oidc-scopes", "", "Extra OIDC authorize scopes, space- or comma-separated (openid profile email are always requested; add groups if the issuer needs that scope to put groups on the ID token)")
	flag.StringVar(&o.accessUsers, "access-users", "", "Comma-separated principals that may sign in, with any provider: google:<address> (in --google-domain), google:*@<domain> (every account of --google-domain), github:<numeric user id>, azure:<Entra object id>, oidc:<sub>. With this or --access-admins set, only listed principals sign in; with neither, anyone the provider admits")
	flag.StringVar(&o.accessAdmins, "access-admins", "", "Comma-separated principals, in the same forms as --access-users except google:*@<domain>, granted the admin interface (MCP token, voice writes); they may also sign in")
	flag.BoolVar(&o.webUI, "ui", true, "Serve the embedded web UI at / (when this binary was built with one)")
	flag.BoolVar(&o.dev, "dev", false, "Dev mode: disable auth requirement and allow all CORS origins")
	flag.BoolVar(&o.allowAnyUser, "allow-any-user", false, "Let any GitHub account (no --github-org), any Entra account (no --azure-tenant-id), any Google account (no --google-domain) or any OIDC account (no --oidc-group) sign in. Without it the server refuses to start with a provider and no restriction")
	flag.BoolVar(&o.mcpOAuth, "mcp-oauth", false, "Enable the co-located OAuth 2.1 authorization server for MCP (RFC 9728 discovery + /authorize + /token, mounted on the main server)")
	flag.StringVar(&o.mcpResourceURL, "mcp-resource-url", "", "MCP resource URL advertised in OAuth metadata (default: <public-url>/mcp)")
	flag.DurationVar(&o.mcpTokenTTL, "mcp-token-ttl", 15*time.Minute, "Lifetime of issued MCP access tokens")
	flag.StringVar(&o.mcpStaticClientID, "mcp-static-client-id", "", "Client ID of a pre-registered public MCP client (one that posts the code to its own https callback), with --mcp-oauth")
	flag.StringVar(&o.mcpStaticClientRedirects, "mcp-static-client-redirect-uris", "", "Comma-separated redirect URIs of --mcp-static-client-id, matched exactly")
	flag.BoolVar(&o.leaderElect, "leader-elect", false, "Elect one replica, with a Kubernetes Lease, to do the work that must run once: the sweeps that delete expired memory and the cell writes a reconcile makes back. Every replica serves requests either way. Set it when running more than one replica (needs the leases permission, ADR-068); with one replica it changes nothing")
	flag.StringVar(&o.meshTLSDir, "mesh-tls-dir", "", "Directory holding ca.crt, tls.crt and tls.key: turns on the replica mesh, over which replicas share their counters, daily token spend, logins, OAuth client registrations and authorization codes (ADR-068). Empty = each replica counts alone")
	flag.StringVar(&o.meshAddress, "mesh-address", ":8085", "Listen address of the replica mesh (with --mesh-tls-dir)")
	flag.IntVar(&o.meshPort, "mesh-port", 8085, "Port the other replicas listen on, for dialing the addresses --mesh-service resolves to")
	flag.StringVar(&o.meshService, "mesh-service", "", "DNS name of the headless Service over the replicas, e.g. xray-mesh.<namespace>.svc (with --mesh-tls-dir)")
	flag.StringVar(&o.leaderLeaseName, "leader-lease-name", leaderlease.DefaultLeaseName, "Name of the Lease --leader-elect campaigns for, in --namespace")
	flag.BoolVar(&o.mcpMemberAccess, "mcp-member-access", false, "With --mcp-oauth, let a signed-in non-admin use MCP: read shared memory and keep their own private notes (ADR 067)")
	flag.DurationVar(&o.episodicTTL, "episodic-ttl", 7*24*time.Hour, "Max age of an episodic session memory before it is forgotten — dropped from get_recent_memory and deleted by the reaper (0 = never forget). See ADR-020")
	flag.DurationVar(&o.retentionSweepInterval, "retention-sweep-interval", time.Hour, "How often the general retention sweep runs, hard-deleting memory items past their StaleAfter deadline (0 = disabled). Durable/config kinds (system_configuration, system_identity, policy, mental_map/map-carrying cells) and episodic memories (owned by --episodic-ttl instead) are exempt regardless of StaleAfter; an item with no StaleAfter set never expires.")
	flag.IntVar(&o.trustedProxyHops, "trusted-proxy-hops", 0, "Number of trusted reverse proxies in front of the server (e.g. 1 for a single ingress/LB that appends the client IP). Controls how X-Forwarded-For is read for rate-limit keying: only this many entries from the right are trusted; 0 (default) ignores XFF and keys on the TCP peer address, which cannot be spoofed.")
	flag.Parse()

	// Each OAuth credential defaults to its env var when the flag is unset.
	// Passing a secret as --flag=$(VAR) interpolates the literal into argv, where
	// it leaks via /proc/<pid>/cmdline and `ps`; the chart injects these as env
	// vars from a k8s Secret and omits the flags. An explicit flag still wins.
	envDefault := func(flag *string, key string) {
		if *flag == "" {
			*flag = os.Getenv(key)
		}
	}
	envDefault(&o.githubClientID, "GITHUB_CLIENT_ID")
	envDefault(&o.githubClientSecret, "GITHUB_CLIENT_SECRET")
	envDefault(&o.azureClientID, "AZURE_CLIENT_ID")
	envDefault(&o.azureClientSecret, "AZURE_CLIENT_SECRET")
	envDefault(&o.azureTenantID, "AZURE_TENANT_ID")
	envDefault(&o.googleClientID, "GOOGLE_CLIENT_ID")
	envDefault(&o.googleClientSecret, "GOOGLE_CLIENT_SECRET")
	envDefault(&o.googleDomain, "GOOGLE_DOMAIN")
	envDefault(&o.oidcIssuer, "OIDC_ISSUER")
	envDefault(&o.oidcClientID, "OIDC_CLIENT_ID")
	envDefault(&o.oidcClientSecret, "OIDC_CLIENT_SECRET")
	envDefault(&o.oidcGroup, "OIDC_GROUP")
	envDefault(&o.oidcGroupsClaim, "OIDC_GROUPS_CLAIM")
	envDefault(&o.oidcScopes, "OIDC_SCOPES")
	if o.oidcGroupsClaim == "" {
		o.oidcGroupsClaim = "groups"
	}
	envDefault(&o.accessUsers, "ACCESS_USERS")
	envDefault(&o.accessAdmins, "ACCESS_ADMINS")
	return o
}

func setUpLogging(level string) {
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnixMs
	log.Logger = log.Output(zerolog.ConsoleWriter{
		Out:        os.Stderr,
		TimeFormat: "15:04:05.000",
	}).With().Timestamp().Logger()
	switch level {
	case "trace":
		zerolog.SetGlobalLevel(zerolog.TraceLevel)
	case "debug":
		zerolog.SetGlobalLevel(zerolog.DebugLevel)
	case "warn":
		zerolog.SetGlobalLevel(zerolog.WarnLevel)
	case "error":
		zerolog.SetGlobalLevel(zerolog.ErrorLevel)
	default:
		zerolog.SetGlobalLevel(zerolog.InfoLevel)
	}
}

// check ends the process when the options do not go together or would leave the server
// open by accident.
func (o *options) check() {
	// Production safety checks — fatal unless --dev is set.
	if !o.dev {
		if o.githubClientID == "" && o.azureClientID == "" && o.googleClientID == "" && o.oidcClientID == "" {
			log.Fatal().Msg("no OAuth provider configured — set --github-client-id, --azure-client-id, --google-client-id or --oidc-client-id, or pass --dev for local development")
		}
		if o.mcpAddr != "" && o.mcpTokenSecret == "" {
			log.Fatal().Msg("--mcp-address requires --mcp-token-secret in production — pass --dev to skip")
		}
		// Without --public-url the CORS origin falls back to "*" and the voice
		// WebSocket origin check is disabled (see newWeb). Fail closed.
		if o.publicURL == "" {
			log.Fatal().Msg("--public-url is required in production — it scopes CORS and the voice WebSocket origin check; pass --dev for local development")
		}
	}

	// --dev means sign-in is off. Together with a provider the server would run two
	// authorisation models at once (MCP and CORS follow the flag, the API follows
	// the provider), so the combination is refused.
	if o.dev && (o.githubClientID != "" || o.azureClientID != "" || o.googleClientID != "" || o.oidcClientID != "") {
		log.Fatal().Msg("--dev turns sign-in off and cannot be combined with --github-client-id, --azure-client-id, --google-client-id or --oidc-client-id")
	}
	if err := checkStaticClientFlags(o.mcpOAuth, o.mcpStaticClientID, o.mcpStaticClientRedirects); err != nil {
		log.Fatal().Err(err).Msg("invalid --mcp-static-client-id / --mcp-static-client-redirect-uris")
	}
	if o.dev && !isLoopbackAddr(o.httpAddr) {
		log.Warn().Str("addr", o.httpAddr).Msg("--dev with sign-in off is listening beyond loopback: anyone who can reach it can read and write memory")
	}
	o.checkSignIn()
}

// checkSignIn sets who may sign in.
func (o *options) checkSignIn() {
	// A provider without an org or tenant admits every account of that provider.
	// That is a choice to make out loud, not a default.
	if o.githubClientID != "" && o.githubOrg == "" {
		if !o.allowAnyUser {
			log.Fatal().Msg("github sign-in needs --github-org (any GitHub account would otherwise get a session); pass --allow-any-user to admit everyone")
		}
		log.Warn().Msg("github OAuth without --github-org: any GitHub user can log in (--allow-any-user)")
	}
	if o.azureClientID != "" && o.azureTenantID == "" {
		if !o.allowAnyUser {
			log.Fatal().Msg("entra sign-in needs --azure-tenant-id (any Entra account would otherwise get a session); pass --allow-any-user to admit everyone")
		}
		log.Warn().Msg("azure OAuth without --azure-tenant-id: any Entra user can log in (--allow-any-user)")
	}
	accessGrants, err := xray.NewAccessGrants(o.accessUsers, o.accessAdmins, o.googleDomain)
	if err != nil {
		log.Fatal().Err(err).Msg("--access-users / --access-admins")
	}
	if err := accessGrants.RequireProviders(o.googleClientID != "", o.githubClientID != "", o.azureClientID != "", o.oidcClientID != ""); err != nil {
		log.Fatal().Err(err).Msg("--access-users / --access-admins")
	}
	if nu, na := accessGrants.Counts(); nu+na > 0 {
		log.Info().Int("users", nu).Int("admins", na).Msg("access lists set")
	}
	xray.SetAccessGrants(accessGrants)
	if o.googleClientID != "" && o.googleDomain == "" {
		if !o.allowAnyUser {
			log.Fatal().Msg("google sign-in needs --google-domain (any Google account would otherwise get a session); pass --allow-any-user to admit everyone")
		}
		log.Warn().Msg("google OAuth without --google-domain: any Google user can log in (--allow-any-user)")
	}
	if o.oidcClientID != "" {
		if o.oidcIssuer == "" || o.oidcClientSecret == "" {
			log.Fatal().Msg("OIDC sign-in needs --oidc-issuer and --oidc-client-secret")
		}
		if err := xray.CheckOIDCIssuer(o.oidcIssuer); err != nil {
			log.Fatal().Err(err).Msg("invalid --oidc-issuer")
		}
		if o.oidcGroup == "" {
			if !o.allowAnyUser {
				log.Fatal().Msg("OIDC sign-in needs --oidc-group (any account of that issuer would otherwise get a session); pass --allow-any-user to admit everyone")
			}
			log.Warn().Msg("OIDC without --oidc-group: any account of the issuer can log in (--allow-any-user)")
		}
	}
}
