package main

import (
	"flag"
	"time"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
)

// snapshotOptions are the flags of `xray graph serve-snapshots`.
type snapshotOptions struct {
	snapDir            string
	addr               string
	tlsDir             string
	tlsClient          bool
	healthAddr         string
	graphTTLMin        int
	fanout             int
	writable           bool
	endpoint           string
	model              string
	dims               int
	maxInputChars      int
	maxInputTokens     int
	skillsMap          string
	memoryMap          string
	memoryTTL          string
	storePath          string
	storeKind          string
	storeNS            string
	storeImport        string
	tenantsFlag        string
	grantsFile         string
	requireToken       bool
	pullSecret         string
	mapCellEvery       time.Duration
	tokenTTL           string
	syncEvery          time.Duration
	noImport           bool
	flushDirs          string
	tenantMaps         int
	tenantMapMB        int
	tenantMapNodes     int
	logLevel           string
	keyPath, recipient string
	sign               accessFlags
}

func parseSnapshotOptions(argv []string) *snapshotOptions {
	o := &snapshotOptions{}
	fs := flag.NewFlagSet("serve-snapshots", flag.ExitOnError)
	fs.StringVar(&o.snapDir, "snapshot-dir", "", "directory of <label>.graph.gob.gz snapshots to serve (required)")
	fs.StringVar(&o.addr, "addr", "127.0.0.1:8085", "MCP HTTP listen address; loopback by default — give a host (\":8085\" for every interface, as the container does) to expose it, and set -auth-token-file when you do")
	fs.StringVar(&o.tlsDir, "tls-dir", "", "serve HTTPS with tls.crt and tls.key of this folder (a mounted cert-manager Secret); a renewed certificate is picked up without a restart. Empty = plain HTTP")
	fs.BoolVar(&o.tlsClient, "tls-require-client-cert", false, "with -tls-dir: refuse a caller without a certificate signed by ca.crt of that folder (mutual TLS). Agent tokens are checked as before")
	fs.StringVar(&o.healthAddr, "health-addr", "", "a second listener, plain HTTP, that answers /healthz and nothing else, for a probe that cannot use the main one")
	fs.IntVar(&o.graphTTLMin, "graph-ttl-min", 0, "evict a project's in-memory graph after this many idle MINUTES (0 = never; reloads from snapshot on next use)")
	fs.IntVar(&o.fanout, "route-fanout", 1, "number of projects a semantic (no explicit project) search consults")
	fs.BoolVar(&o.writable, "writable", false, "treat -snapshot-dir as READ-WRITE: update_code_graph edits the worked copy and flushes back to the .gob.gz on eviction/shutdown. Default false (read-only): the dir is assumed immutable (e.g. an OCI image volume), update_code_graph is refused, and no flush is attempted")
	fs.StringVar(&o.endpoint, "embedding-endpoint", "http://localhost:8090", "OpenAI-compatible /v1/embeddings endpoint (llama.cpp) — used for QUERY embedding only")
	fs.StringVar(&o.model, "embedding-model", "nomic", "embedding model name (must match the snapshots' fingerprint)")
	fs.IntVar(&o.dims, "embedding-dims", 256, "embedding output dimensions (must match the snapshots' fingerprint)")
	fs.IntVar(&o.maxInputChars, "embedding-max-input-chars", 8192, "hard char cap on input before embedding (must match the snapshots' fingerprint)")
	fs.IntVar(&o.maxInputTokens, "embedding-max-input-tokens", 0, "the model's input window in tokens (0 = unknown; must match the snapshots' fingerprint); an input over it is cut to the longest prefix that fits, counted by the endpoint's own tokenizer (llama.cpp POST /tokenize). nomic-embed-text-v2-moe reads 512.")
	fs.StringVar(&o.skillsMap, "skills-map", "skills", "map label backing list_skills/get_skill (one Doc node per SKILL.md); empty disables both tools")
	fs.StringVar(&o.memoryMap, "memory-map", "session", "map label that remember writes into by default; created on first use; empty disables the tool (needs -writable)")
	fs.StringVar(&o.memoryTTL, "memory-ttl", mcpserver.FormatTTL(mcpserver.DefaultMemoryTTL), "how long a note lives when remember names no ttl: a duration (7d, 24h, 90m) or never; expired notes are swept on read and hourly")
	fs.StringVar(&o.storePath, "store-path", "", "keep notes maps (the -memory-map, and every tenant's memory) in this SQLite file instead of rewriting their .graph.gob.gz on each note (ADR-071). Notes still serve from memory; the file is read once at start. Empty = notes live in -snapshot-dir as before")
	fs.StringVar(&o.storeKind, "store", "", "where notes, tenants and agents live: sqlite (the file of -store-path, the default when it is set) or cells (MemoryCell objects in Kubernetes, in etcd, through the in-cluster config or the kubeconfig; no file, so maps come read-only from an OCI image volume as -snapshot-dir)")
	fs.StringVar(&o.storeNS, "store-namespace", "", "namespace of the cells with -store cells (default: this pod's namespace, else xray)")
	fs.StringVar(&o.storeImport, "store-import", "", "comma list of notes maps to copy from their .graph.gob.gz into -store-path on first start (default: the -memory-map; a lone dash means none). The files are read, never changed")
	fs.StringVar(&o.tenantsFlag, "tenants", "", "comma list of tenants to create at start if missing (needs a store: -store-path or -store cells). Tenants are normally created while the server runs, with the admin endpoint /mcp/admin; this only seeds the store (ADR-069)")
	fs.StringVar(&o.grantsFile, "agent-grants-file", "", "import the agents of an earlier grants file (JSON: name, sha256 of the token, tenants) into the store at start, skipping any agent that exists. Agents are normally created with the admin endpoint or `xray graph agent-token`")
	fs.BoolVar(&o.requireToken, "require-token", false, "auth mode: no route, MCP or UI, answers without an agent's bearer token except /healthz (needs a store: -store-path or -store cells). The plain /mcp and the UI need an agent granted every tenant; /mcp/t/<tenant> and /mcp/admin need a token here and are then checked against the tenant grant and the admin flag. A browser signs in at /login (the token in a POST body, never a URL; the cookie holds a session id)")
	fs.StringVar(&o.pullSecret, "registry-pull-secret", "", "with -store cells: a dockerconfigjson Secret in the store's namespace with the credentials for pulling a mental_map cell's graphRef artifact; empty = anonymous")
	fs.DurationVar(&o.mapCellEvery, "map-cells-interval", 30*time.Second, "with -store cells: how often mental_map cells (inline graph or graphRef) are read to add, update and remove maps")
	fs.StringVar(&o.tokenTTL, "agent-token-ttl", "90d", "how long a new agent token lasts when its creator names no ttl: 90d, 24h, or never. Existing tokens keep the expiry they have")
	fs.DurationVar(&o.syncEvery, "memory-sync-interval", 10*time.Second, "how often a tenant's memory directory (-memory-flush-dir) is read for files that are new or were edited outside X-Ray; 0 reads it once at start (ADR-070)")
	fs.BoolVar(&o.noImport, "no-memory-import", false, "do not read the memory directory into the map at start or on a timer; the map and the files then only change through remember and forget")
	fs.StringVar(&o.flushDirs, "memory-flush-dir", "", "tenant=dir[,tenant=dir]: set where a tenant's memories are written as Claude Code's Markdown files, creating the tenant if missing (needs a store: -store-path or -store cells). The same can be set with the admin endpoint (ADR-070)")
	fs.IntVar(&o.tenantMaps, "tenant-maps", 10, "how many maps of its own a tenant may add with `xray graph push` (needs a store); 0 takes none (ADR-072)")
	fs.IntVar(&o.tenantMapMB, "tenant-map-mb", 16, "the largest map upload of a tenant, in MiB as sent (compressed)")
	fs.IntVar(&o.tenantMapNodes, "tenant-map-nodes", 20000, "the most nodes in one map of a tenant; each is embedded here, with -embedding-endpoint")
	fs.StringVar(&o.logLevel, "log-level", "info", "debug|info|warn|error")
	keyPath := snapshotKeyFlag(fs)
	recipient := snapshotRecipientFlag(fs)
	o.sign = registerAccessFlags(fs)
	_ = fs.Parse(argv)
	o.keyPath, o.recipient = *keyPath, *recipient
	return o
}
