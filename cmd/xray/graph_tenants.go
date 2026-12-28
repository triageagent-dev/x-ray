package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantmaps"
	"github.com/triageagent-dev/x-ray/v2/internal/memfiles"
)

// scopedResolver is the registry as one caller sees it: the maps its visibility
// rule accepts. The rule rides in the context, where the registry applies it to
// a named map, a qualified name and semantic routing alike.
type scopedResolver struct {
	*engine.Registry
	visible func(label string) bool
	tenant  string                      // the caller's own, whose maps answer to their short names; "" for none
	missing func(mapName string) string // why a map of the tenant is not served, "" for one it does not have; may be nil
}

func (s scopedResolver) Resolve(ctx context.Context, mapName, query string) ([]mcpserver.Resolved, error) {
	if s.tenant != "" && mapName != "" {
		if label, ok := s.Registry.OwnedMapEntry(s.tenant, mapName); ok {
			mapName = label
		} else if s.missing != nil {
			if why := s.missing(mapName); why != "" {
				return nil, fmt.Errorf("your map %q is not served now: %s", mapName, why)
			}
		}
	}
	return s.Registry.Resolve(engine.WithLabelFilter(ctx, s.visible), mapName, query)
}

func (s scopedResolver) ResolveByQN(ctx context.Context, qn string) (mcpserver.Resolved, error) {
	return s.Registry.ResolveByQN(engine.WithLabelFilter(ctx, s.visible), qn)
}

// Labels names only the maps this caller may see: the tool descriptions list
// them, so another tenant's memory map must not appear there.
func (s scopedResolver) Labels() []string {
	return s.Registry.LabelsVisible(engine.WithLabelFilter(context.Background(), s.visible))
}

// Metrics drops the per-map counters of maps this caller may not see.
func (s scopedResolver) Metrics() map[string]any {
	return scrubMetrics(s.Registry.Metrics(), s.visible)
}

// scopedMemory is the note store as one caller sees it. Remember and forget
// name a map in their errors ("no map named …; registered maps: …"), so the
// caller's visibility rule rides in the context there too, or a tenant whose
// memory map does not exist yet would be told every other tenant's map.
type scopedMemory struct {
	mcpserver.Rememberer
	visible func(label string) bool
}

func (s scopedMemory) Remember(ctx context.Context, label string, n mcpserver.Note) (mcpserver.Remembered, error) {
	return s.Rememberer.Remember(engine.WithLabelFilter(ctx, s.visible), label, n)
}

func (s scopedMemory) Forget(ctx context.Context, label, qn string) (mcpserver.Forgotten, error) {
	return s.Rememberer.Forget(engine.WithLabelFilter(ctx, s.visible), label, qn)
}

func (s scopedMemory) ForgetKey(ctx context.Context, label, key string) (mcpserver.Forgotten, error) {
	return s.Rememberer.ForgetKey(engine.WithLabelFilter(ctx, s.visible), label, key)
}

// scopeMemory wraps m in visible; a nil store stays nil, so "memory is not
// enabled" still answers when there is none.
func scopeMemory(m mcpserver.Rememberer, visible func(string) bool) mcpserver.Rememberer {
	if m == nil || visible == nil {
		return m
	}
	return scopedMemory{Rememberer: m, visible: visible}
}

// parseTenants reads -tenants: a comma list of tenant keys.
func parseTenants(s string) ([]string, error) {
	seen := map[string]bool{}
	var out []string
	for _, t := range splitList(s) {
		if !access.ValidTenantKey(t) {
			return nil, fmt.Errorf("-tenants: %q is not a tenant key: lowercase letters, digits, '.', '_' and '-', starting with a letter or digit", t)
		}
		if seen[t] {
			return nil, fmt.Errorf("-tenants: %q is listed twice", t)
		}
		seen[t] = true
		out = append(out, t)
	}
	return out, nil
}

// parseFlushDirs reads -memory-flush-dir: tenant=dir pairs.
func parseFlushDirs(s string) (map[string]string, error) {
	out := map[string]string{}
	for _, pair := range splitList(s) {
		t, dir, ok := strings.Cut(pair, "=")
		t, dir = strings.TrimSpace(t), strings.TrimSpace(dir)
		if !ok || t == "" {
			return nil, fmt.Errorf("-memory-flush-dir: %q must be tenant=dir (tenant= clears it)", pair)
		}
		if !access.ValidTenantKey(t) {
			return nil, fmt.Errorf("-memory-flush-dir: %q is not a tenant key", t)
		}
		if dir != "" && !filepath.IsAbs(dir) {
			return nil, fmt.Errorf("-memory-flush-dir: %q is not an absolute path", dir)
		}
		if _, dup := out[t]; dup {
			return nil, fmt.Errorf("-memory-flush-dir: tenant %q is listed twice", t)
		}
		if dir != "" {
			dir = filepath.Clean(dir)
		}
		out[t] = dir
	}
	return out, nil
}

// seedAccess puts what the start-up flags name into the store. It adds and
// never removes, and running it twice changes nothing.
func seedAccess(ctx context.Context, svc *access.Service, tenants []string, flush map[string]string, grantsFile string, logger zerolog.Logger) error {
	for _, t := range tenants {
		if err := svc.EnsureTenant(ctx, t, ""); err != nil {
			return err
		}
	}
	// All flush directories at once: the overlap check sees the final set.
	if err := svc.SeedFlushDirs(ctx, flush); err != nil {
		return fmt.Errorf("-memory-flush-dir: %w", err)
	}
	if err := svc.FlushDirOverlap(); err != nil {
		// A store from before overlaps were refused: say so, keep serving.
		logger.Warn().Err(err).Msg("tenants share memory through their flush directories")
	}
	if grantsFile == "" {
		return nil
	}
	b, err := os.ReadFile(grantsFile)
	if err != nil {
		return fmt.Errorf("-agent-grants-file: %w", err)
	}
	var d struct {
		Agents []struct {
			Name    string   `json:"name"`
			SHA256  string   `json:"sha256"`
			Tenants []string `json:"tenants"`
		} `json:"agents"`
	}
	if err := json.Unmarshal(b, &d); err != nil {
		return fmt.Errorf("-agent-grants-file: %w", err)
	}
	for _, a := range d.Agents {
		added, err := svc.ImportAgent(ctx, a.Name, a.SHA256, a.Tenants)
		if err != nil {
			return fmt.Errorf("-agent-grants-file: %w", err)
		}
		if added {
			logger.Info().Str("agent", a.Name).Strs("tenants", a.Tenants).Msg("agent imported from the grants file")
		}
	}
	return nil
}

// tenantRouter serves /mcp/t/<tenant> for every tenant in the store. A tenant
// created after start is served at once: the handler for it is built on first
// use, and the store says whether the tenant exists and who may use it.
type tenantRouter struct {
	svc       *access.Service
	reg       *engine.Registry
	memory    mcpserver.Rememberer
	skillsMap string
	logger    zerolog.Logger

	// open serves a tenant by its path alone, with no token: a local server
	// on loopback with no auth mode, where any local process could read the
	// store anyway (ADR-069, the local column).
	open bool

	maps engine.MapLimits    // what a tenant may keep of its own maps
	refs *tenantmaps.Manager // set when these come from a registry (-store cells, ADR-074); nil: they are uploaded

	shards *shardRouter // set when several replicas share the tenants (ADR-073)
	pages  *shardPages  // the UI's part of that

	mu        sync.Mutex
	handlers  map[string]cachedHandler
	uploading map[string]bool // tenants with a map upload being read
}

type cachedHandler struct {
	flushDir string
	h        http.Handler
}

func newTenantRouter(svc *access.Service, reg *engine.Registry, memory mcpserver.Rememberer, skillsMap string, logger zerolog.Logger) *tenantRouter {
	return &tenantRouter{svc: svc, reg: reg, memory: memory, skillsMap: skillsMap, logger: logger, handlers: map[string]cachedHandler{}}
}

func (t *tenantRouter) forget(tenant string) {
	t.mu.Lock()
	delete(t.handlers, tenant)
	t.mu.Unlock()
}

func (t *tenantRouter) forgetAll() {
	t.mu.Lock()
	t.handlers = map[string]cachedHandler{}
	t.mu.Unlock()
}

// tenantsChanged follows a change of the tenants' records: a map whose source is gone
// stops being served now.
func (t *tenantRouter) tenantsChanged() {
	t.forgetAll()
	if t.refs != nil {
		t.refs.Recheck()
	}
}

func (t *tenantRouter) handlerFor(tenant access.Tenant) http.Handler {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.handlers[tenant.Key]; ok && c.flushDir == tenant.FlushDir {
		return c.h
	}
	var missing func(string) string
	if t.refs != nil {
		missing = func(name string) string { return t.refs.Missing(tenant.Key, name) }
	}
	var sink mcpserver.MemoryFileSink
	if tenant.FlushDir != "" {
		sink = memfiles.WriterFor(tenant.FlushDir)
	}
	h := mcpserver.NewReadOnly(mcpserver.Deps{
		Resolver:    scopedResolver{Registry: t.reg, visible: engine.TenantVisibility(tenant.Key), tenant: tenant.Key, missing: missing},
		Logger:      t.logger,
		SkillsMap:   t.skillsMap,
		Memory:      scopeMemory(t.memory, engine.TenantVisibility(tenant.Key)),
		MemoryMap:   engine.TenantMapLabel(tenant.Key),
		MemoryFiles: &mcpserver.MemoryFiles{Sink: sink},
		// A tenant's agent does not re-index the shared maps (audit T4), except
		// on a local open server: there the plain /mcp already offers
		// update_code_graph to every local process with no token, so leaving it
		// out here protects nothing and only keeps an agent's maps stale.
		NoUpdate: !t.open,
	})
	t.handlers[tenant.Key] = cachedHandler{flushDir: tenant.FlushDir, h: h}
	return h
}

func (t *tenantRouter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/mcp/t/"), "/")
	_, mapName, isMaps := tenantMapsPath(r.URL.Path)
	granted, admin := t.open, t.open // a local open server trusts its machine
	if !t.open {
		// The token is checked before the path, so the answer to a failed sign-in
		// does not depend on the tenant: no token, or a wrong or expired one, is
		// 401 with the same challenge authOnly sends in front of this router, on
		// every tenant path (RFC 6750 section 3.1), and a client knows to sign in again.
		agent, ok := t.svc.Authenticate(r.Context(), httpguard.BearerToken(r))
		if !ok {
			w.Header().Set("WWW-Authenticate", `Bearer realm="x-ray"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		admin = agent.Admin
		granted = agent.Allows(key) || (admin && isMaps && t.refs != nil) // an admin adds maps, and reads no memory for it
	}
	var tenant access.Tenant
	known := access.ValidTenantKey(key)
	if known {
		tenant, known = t.svc.Tenant(r.Context(), key)
	}
	if !known || !granted {
		// A signed-in caller gets one 404 for a tenant that does not exist and one
		// it may not use, so a valid token learns no tenant name (ADR-069, decision 7).
		http.NotFound(w, r)
		return
	}
	if isMaps {
		if t.refs != nil {
			t.serveMapRefs(w, r, tenant, mapName, admin)
		} else {
			t.serveMaps(w, r, tenant, mapName)
		}
		return
	}
	if t.shards != nil {
		t.shards.serve(w, r, tenant, httpguard.BearerToken(r))
		return
	}
	t.handlerFor(tenant).ServeHTTP(w, r)
}

// syncManager runs the memory-directory sync (ADR-070) for every tenant that
// has a flush directory, starting it when a tenant gets one and stopping it
// when the directory is cleared or the tenant is deleted.
type syncManager struct {
	reg    *engine.Registry
	svc    *access.Service
	every  time.Duration
	logger zerolog.Logger

	mu      sync.Mutex
	running map[string]*runningSync
	wake    chan struct{}
}

type runningSync struct {
	dir    string
	cancel context.CancelFunc
}

func (m *syncManager) poke() {
	m.mu.Lock()
	ch := m.wake
	m.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (m *syncManager) loop(ctx context.Context) {
	m.mu.Lock()
	m.wake = make(chan struct{}, 1)
	wake := m.wake
	m.mu.Unlock()
	for {
		m.reconcile(ctx)
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-time.After(10 * time.Second): // catches a change another process made to the store
		}
	}
}

func (m *syncManager) reconcile(ctx context.Context) {
	tenants, err := m.svc.Tenants(ctx)
	if err != nil {
		m.logger.Warn().Err(err).Msg("memory sync: reading the tenants failed")
		return
	}
	want := map[string]string{}
	live := map[string]bool{}
	for _, t := range tenants {
		live[t.Key] = true
		if t.FlushDir != "" {
			want[t.Key] = t.FlushDir
		}
	}
	// A tenant deleted by another process or replica: stop serving its memory
	// here. Only the registry entry goes; the store's rows are removed at the
	// next start, when the tenants and notes are read in a safe order.
	for _, l := range m.reg.Labels() {
		if key, ok := engine.LabelTenant(l); ok && !live[key] {
			m.reg.ForgetMap(l)
			m.logger.Info().Str("map", l).Msg("memory or map of a deleted tenant no longer served")
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, r := range m.running {
		if dir, ok := want[key]; !ok || dir != r.dir {
			r.cancel()
			delete(m.running, key)
			m.logger.Info().Str("tenant", key).Msg("memory sync stopped")
		}
	}
	for key, dir := range want {
		if _, ok := m.running[key]; ok {
			continue
		}
		cctx, cancel := context.WithCancel(ctx)
		m.running[key] = &runningSync{dir: dir, cancel: cancel}
		key := key
		ms := &memorySync{reg: m.reg, tenant: key, dir: dir, sink: memfiles.WriterFor(dir), logger: m.logger,
			alive: func() bool { _, ok := m.svc.Tenant(context.Background(), key); return ok }}
		go ms.run(cctx, m.every)
	}
}

// runAgentToken is `xray graph agent-token`: create an agent in the store, or
// delete one. It is how the first admin is made; after that an admin agent does
// the rest through /mcp/admin.
func runAgentToken(argv []string) error {
	fs := flag.NewFlagSet("agent-token", flag.ExitOnError)
	store := fs.String("store-path", "", "the SQLite file the server uses (required)")
	name := fs.String("name", "", "agent name, e.g. admin (required)")
	tenants := fs.String("tenants", "", "comma list of tenants the agent may use, or * (required to create); they must exist, except *")
	admin := fs.Bool("admin", false, "let the agent use the admin endpoint /mcp/admin")
	ttl := fs.String("ttl", "90d", "how long the token lasts: 90d, 24h, or never")
	del := fs.Bool("delete", false, "delete the agent instead of creating it")
	_ = fs.Parse(argv)
	if *store == "" || *name == "" {
		return fmt.Errorf("-store-path and -name are required")
	}
	st, err := access.OpenSQLite(*store)
	if err != nil {
		return err
	}
	defer st.Close()
	svc := access.NewService(st)
	ctx := context.Background()
	if err := svc.Load(ctx); err != nil {
		return err
	}
	if *del {
		if err := svc.DeleteAgent(ctx, *name); err != nil {
			return err
		}
		fmt.Printf("deleted %s\n", *name)
		return nil
	}
	d, err := access.ParseTTL(*ttl)
	if err != nil {
		return err
	}
	tok, err := svc.CreateAgent(ctx, *name, splitList(*tenants), *admin, d)
	if err != nil {
		return err
	}
	fmt.Println(tok)
	fmt.Fprintf(os.Stderr, "token for %s printed once; the store keeps only its hash\n", *name)
	return nil
}

// visibleCtx applies a visibility rule to a request's context; nil leaves it open.
func visibleCtx(ctx context.Context, visible func(string) bool) context.Context {
	if visible == nil {
		return ctx
	}
	return engine.WithLabelFilter(ctx, visible)
}

// scrubMetrics drops the maps visible rejects from the per-map counters, so the
// open /metrics page does not name a tenant. nil visible changes nothing.
func scrubMetrics(m map[string]any, visible func(string) bool) map[string]any {
	if visible == nil {
		return m
	}
	b, err := json.Marshal(m)
	if err != nil {
		return m
	}
	var out map[string]any
	if json.Unmarshal(b, &out) != nil {
		return m
	}
	if maps, ok := out["maps"].(map[string]any); ok {
		for label := range maps {
			if !visible(label) {
				delete(maps, label)
			}
		}
	}
	return out
}

// clusterClient is a Kubernetes client for the MemoryCell objects, from the
// in-cluster config or the kubeconfig, and the namespace they live in.
func clusterClient(ns string) (client.Client, string, error) {
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return nil, "", err
	}
	sc := runtime.NewScheme()
	if err := mcell.AddToScheme(sc); err != nil {
		return nil, "", err
	}
	c, err := client.New(cfg, client.Options{Scheme: sc})
	if err != nil {
		return nil, "", err
	}
	if ns == "" {
		ns = os.Getenv("POD_NAMESPACE")
	}
	if ns == "" {
		if b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
			ns = strings.TrimSpace(string(b))
		}
	}
	if ns == "" {
		ns = "xray"
	}
	return c, ns, nil
}
