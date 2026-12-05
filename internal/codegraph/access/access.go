// Package access keeps who may use which tenant: the tenants, the agents (with
// the hash of their token) and the grants between them (ADR-069). It lives in
// the server, not in its command line: an admin creates a tenant or an agent
// while the server runs, and every request sees the change. The store is
// SQLite on a local server; a cluster keeps the same records in a cell.
package access

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// Tenant is one isolated memory. Its memory is the map mem.<Key>.
type Tenant struct {
	Key       string    `json:"key"`
	Name      string    `json:"name,omitempty"`
	FlushDir  string    `json:"flush_dir,omitempty"` // where its memories are written as Claude Code's Markdown files; empty = none
	CreatedAt time.Time `json:"created_at"`
}

// Agent is a principal: a coding agent or any MCP client. Hash is the SHA-256
// of its token; the token itself is never stored.
type Agent struct {
	Name      string    `json:"name"`
	Hash      string    `json:"-"`
	Tenants   []string  `json:"tenants"` // tenant keys, or "*" for all
	Admin     bool      `json:"admin"`   // may use the admin endpoint
	CreatedAt time.Time `json:"created_at"`
	// ExpiresAt is when the token stops working; the zero time means it does not expire.
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

// Expired reports whether the token is past its expiry at now.
func (a Agent) Expired(now time.Time) bool { return !a.ExpiresAt.IsZero() && !now.Before(a.ExpiresAt) }

// ParseTTL reads a token lifetime: "never" (or "0") is 0, meaning no expiry; otherwise
// a duration such as 24h or 90m, or days as 30d. An empty string is an error here:
// the caller decides what silence means.
func ParseTTL(s string) (time.Duration, error) {
	s = strings.TrimSpace(strings.ToLower(s))
	switch s {
	case "never", "0":
		return 0, nil
	case "":
		return 0, fmt.Errorf("a ttl is empty")
	}
	if strings.HasSuffix(s, "d") {
		var n int
		if _, err := fmt.Sscanf(strings.TrimSuffix(s, "d"), "%d", &n); err != nil || n <= 0 || fmt.Sprint(n)+"d" != s {
			return 0, fmt.Errorf("ttl %q: days look like 30d", s)
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < time.Minute {
		return 0, fmt.Errorf("ttl %q: use never, 30d, 24h or 90m (at least a minute)", s)
	}
	return d, nil
}

// Store persists the records. Version changes on every write, by any process,
// so a Service notices a change made elsewhere (the admin CLI, a replica).
type Store interface {
	Version(ctx context.Context) (int64, error)
	Tenants(ctx context.Context) ([]Tenant, error)
	PutTenant(ctx context.Context, t Tenant) error
	// DeleteTenant removes the tenant and every grant of it.
	DeleteTenant(ctx context.Context, key string) error
	Agents(ctx context.Context) ([]Agent, error)
	PutAgent(ctx context.Context, a Agent) error
	// UpdateAgent reads the agent from the store, applies f and writes it back
	// as one step that fails rather than overwrite a concurrent change. It is
	// how a replica changes one field without writing back its own stale copy
	// of the others (the token hash above all).
	UpdateAgent(ctx context.Context, name string, f func(*Agent)) error
	DeleteAgent(ctx context.Context, name string) error
	Close() error
}

// firstAdminTokens is a Store that remembers the first-admin tokens it gave
// out. A store several replicas share (cells) needs it: each replica's
// last-admin guard counts its own copy, so two replicas can each delete one of
// the last two admins. FirstAdminTokenUsed reports whether a token with this
// hash was given out; MarkFirstAdminToken records that it was.
type firstAdminTokens interface {
	FirstAdminTokenUsed(ctx context.Context, hash string) (bool, error)
	MarkFirstAdminToken(ctx context.Context, hash string) error
}

var (
	tenantRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
	agentRE  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)
)

// ValidTenantKey reports whether s can be a tenant key.
func ValidTenantKey(s string) bool { return tenantRE.MatchString(s) }

// Service serves every check from memory. The records are loaded once, kept
// in process, and written through to the store when an admin changes them; no
// request touches the store. A change another process makes to the store (the
// admin command) is picked up by Watch within its interval.
type Service struct {
	store Store

	mu      sync.RWMutex
	version int64
	loaded  bool
	tenants map[string]Tenant
	agents  map[string]Agent // by name
	byHash  map[string]string

	now func() time.Time // the clock; tests set it
}

// NewService wraps a store. Call Load before use.
func NewService(s Store) *Service { return &Service{store: s, now: time.Now} }

// Load reads every record from the store into memory.
func (s *Service) Load(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reloadLocked(ctx)
}

// reloadLocked replaces the in-memory records with the store's. Caller holds s.mu.
func (s *Service) reloadLocked(ctx context.Context) error {
	v, err := s.store.Version(ctx)
	if err != nil {
		return err
	}
	ts, err := s.store.Tenants(ctx)
	if err != nil {
		return err
	}
	as, err := s.store.Agents(ctx)
	if err != nil {
		return err
	}
	s.tenants = make(map[string]Tenant, len(ts))
	for _, t := range ts {
		s.tenants[t.Key] = t
	}
	s.agents = make(map[string]Agent, len(as))
	s.byHash = make(map[string]string, len(as))
	for _, a := range as {
		s.agents[a.Name] = a
		s.byHash[a.Hash] = a.Name
	}
	s.version, s.loaded = v, true
	return nil
}

func (s *Service) reloadDeferred(ctx context.Context) { _ = s.reloadLocked(ctx) }

// Watch polls the store's version every interval and reloads when another
// process changed it, then calls changed (which may be nil). It returns when
// ctx is done. Changes made through this Service never wait for it.
func (s *Service) Watch(ctx context.Context, every time.Duration, changed func()) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			v, err := s.store.Version(ctx)
			if err != nil {
				continue
			}
			s.mu.Lock()
			moved := v != s.version
			if moved {
				_ = s.reloadLocked(ctx)
			}
			s.mu.Unlock()
			if moved && changed != nil {
				changed()
			}
		}
	}
}

// Tenant returns the tenant with key.
func (s *Service) Tenant(_ context.Context, key string) (Tenant, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tenants[key]
	return t, ok
}

// Tenants lists every tenant, by key.
func (s *Service) Tenants(_ context.Context) ([]Tenant, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Tenant, 0, len(s.tenants))
	for _, t := range s.tenants {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

// Agents lists every agent, by name.
func (s *Service) Agents(_ context.Context) ([]Agent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Agent, 0, len(s.agents))
	for _, a := range s.agents {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Authenticate returns the agent a bearer token belongs to. It hashes the token
// and looks the hash up in memory. The lookup is a map access, not a constant-time
// compare: the stored value is a SHA-256 of 256 random bits, so a caller who
// controls only the token cannot steer the hash and learns nothing from timing.
func (s *Service) Authenticate(ctx context.Context, bearer string) (Agent, bool) {
	if bearer == "" {
		return Agent{}, false
	}
	return s.ByHash(ctx, HashToken(bearer))
}

// ByHash returns the agent whose current token has this hash, unless it has
// expired. A browser session keeps the hash, never the token, and is checked
// through this on every request, so rotating or deleting the agent ends it.
func (s *Service) ByHash(_ context.Context, want string) (Agent, bool) {
	if want == "" {
		return Agent{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	name, ok := s.byHash[want]
	if !ok {
		return Agent{}, false
	}
	a := s.agents[name]
	if a.Expired(s.now()) {
		return Agent{}, false
	}
	return a, true
}

// Allows reports whether the agent may use the tenant.
func (a Agent) Allows(tenant string) bool {
	for _, t := range a.Tenants {
		if t == "*" || t == tenant {
			return true
		}
	}
	return false
}

func newToken() (token, hash string, err error) {
	raw := make([]byte, 32)
	if _, err = rand.Read(raw); err != nil {
		return "", "", err
	}
	token = "xat_" + base64.RawURLEncoding.EncodeToString(raw)
	sum := sha256.Sum256([]byte(token))
	return token, hex.EncodeToString(sum[:]), nil
}

// tokenFor is the given token with its hash, or a new random one when none is given.
func tokenFor(given string) (token, hash string, err error) {
	if given == "" {
		return newToken()
	}
	return given, HashToken(given), nil
}

// HashToken is the stored form of a token.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// CreateTenant adds a tenant. It refuses a key that exists; use UpdateTenant to change one.
func (s *Service) CreateTenant(ctx context.Context, key, name, flushDir string) (Tenant, error) {
	if !tenantRE.MatchString(key) {
		return Tenant{}, fmt.Errorf("tenant %q is not a key: lowercase letters, digits, '.', '_' and '-', starting with a letter or digit, up to 63 characters", key)
	}
	if err := checkFlushDir(flushDir); err != nil {
		return Tenant{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if _, ok := s.tenants[key]; ok {
		return Tenant{}, fmt.Errorf("tenant %q already exists", key)
	}
	t := Tenant{Key: key, Name: strings.TrimSpace(name), FlushDir: flushDir, CreatedAt: time.Now().UTC()}
	if err := s.store.PutTenant(ctx, t); err != nil {
		return Tenant{}, err
	}
	return t, nil
}

// EnsureTenant creates the tenant when it is missing and, when flushDir is
// given, sets it. It is how start-up flags seed the store: running it twice
// changes nothing.
func (s *Service) EnsureTenant(ctx context.Context, key, flushDir string) error {
	if !tenantRE.MatchString(key) {
		return fmt.Errorf("tenant %q is not a key", key)
	}
	if err := checkFlushDir(flushDir); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	t, ok := s.tenants[key]
	if !ok {
		t = Tenant{Key: key, CreatedAt: time.Now().UTC()}
	}
	if ok && (flushDir == "" || t.FlushDir == flushDir) {
		return nil
	}
	if flushDir != "" {
		t.FlushDir = flushDir
	}
	return s.store.PutTenant(ctx, t)
}

// SetFlushDir sets or clears (empty) where a tenant's memories are written as files.
func (s *Service) SetFlushDir(ctx context.Context, key, dir string) error {
	if err := checkFlushDir(dir); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	t, ok := s.tenants[key]
	if !ok {
		return fmt.Errorf("no tenant %q", key)
	}
	t.FlushDir = dir
	return s.store.PutTenant(ctx, t)
}

func checkFlushDir(dir string) error {
	if dir == "" {
		return nil
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return fmt.Errorf("flush_dir %q must be a clean absolute path", dir)
	}
	return nil
}

// DeleteTenant removes the tenant and every grant of it.
func (s *Service) DeleteTenant(ctx context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if _, ok := s.tenants[key]; !ok {
		return fmt.Errorf("no tenant %q", key)
	}
	return s.store.DeleteTenant(ctx, key)
}

func (s *Service) checkTenants(tenants []string) error {
	for _, t := range tenants {
		if t == "*" {
			continue
		}
		if _, ok := s.tenants[t]; !ok {
			return fmt.Errorf("no tenant %q: create it first", t)
		}
	}
	return nil
}

// CreateAgent adds an agent and returns its token, which is shown once. The
// tenants must exist ("*" is all of them). A ttl above zero makes the token
// expire that long from now; zero means it does not expire.
func (s *Service) CreateAgent(ctx context.Context, name string, tenants []string, admin bool, ttl time.Duration) (string, error) {
	return s.createAgent(ctx, name, tenants, admin, ttl, "")
}

// createAgent is CreateAgent with an optional token the caller already holds;
// empty means a random one.
func (s *Service) createAgent(ctx context.Context, name string, tenants []string, admin bool, ttl time.Duration, given string) (string, error) {
	if !agentRE.MatchString(name) {
		return "", fmt.Errorf("agent %q is not a name: letters, digits, '.', '_' and '-'", name)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if _, ok := s.agents[name]; ok {
		return "", fmt.Errorf("agent %q already exists; rotate its token or delete it first", name)
	}
	if err := s.checkTenants(tenants); err != nil {
		return "", err
	}
	tok, h, err := tokenFor(given)
	if err != nil {
		return "", err
	}
	a := Agent{Name: name, Hash: h, Tenants: dedupe(tenants), Admin: admin, CreatedAt: s.now().UTC(), ExpiresAt: s.expiry(ttl)}
	if err := s.store.PutAgent(ctx, a); err != nil {
		return "", err
	}
	return tok, nil
}

// RotateAgent gives the agent a new token and invalidates the old one. The new
// token expires after ttl, or never when ttl is zero.
func (s *Service) RotateAgent(ctx context.Context, name string, ttl time.Duration) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	tok, h, err := newToken()
	if err != nil {
		return "", err
	}
	exp := s.expiry(ttl)
	if err := s.store.UpdateAgent(ctx, name, func(a *Agent) { a.Hash, a.ExpiresAt = h, exp }); err != nil {
		return "", err
	}
	return tok, nil
}

func (s *Service) expiry(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return s.now().UTC().Add(ttl)
}

// SetExpiry changes when the agent's current token expires, without changing the
// token. A ttl of zero removes the expiry; a ttl above zero expires it that long from now.
func (s *Service) SetExpiry(ctx context.Context, name string, ttl time.Duration) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	exp := s.expiry(ttl)
	return exp, s.store.UpdateAgent(ctx, name, func(a *Agent) { a.ExpiresAt = exp })
}

// Grant adds or removes (revoke) a tenant on an agent.
func (s *Service) Grant(ctx context.Context, name, tenant string, revoke bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if !revoke {
		if err := s.checkTenants([]string{tenant}); err != nil {
			return err
		}
	}
	return s.store.UpdateAgent(ctx, name, func(a *Agent) {
		if !revoke {
			a.Tenants = dedupe(append(append([]string{}, a.Tenants...), tenant))
			return
		}
		var keep []string
		for _, t := range a.Tenants {
			if t != tenant {
				keep = append(keep, t)
			}
		}
		a.Tenants = keep
	})
}

// DeleteAgent removes an agent. The last admin cannot be removed: nobody would
// be left to administer.
func (s *Service) DeleteAgent(ctx context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	a, ok := s.agents[name]
	if !ok {
		return fmt.Errorf("no agent %q", name)
	}
	if a.Admin {
		admins := 0
		for _, o := range s.agents {
			if o.Admin {
				admins++
			}
		}
		if admins <= 1 {
			return fmt.Errorf("agent %q is the last admin; create another admin first", name)
		}
	}
	return s.store.DeleteAgent(ctx, name)
}

// FirstAdminName is the agent a fresh store's admin is created as.
const FirstAdminName = "admin"

// EnsureAdmin gives a store with no usable admin one. When some admin agent
// exists and has not expired it does nothing and returns "". Otherwise it
// creates the agent "admin" (or issues it a new token if it exists), with
// every tenant and the given token lifetime, and returns the token: the
// caller shows it once. Only its hash is kept, here as everywhere.
func (s *Service) EnsureAdmin(ctx context.Context, ttl time.Duration) (string, error) {
	return s.EnsureAdminWithToken(ctx, ttl, "")
}

// EnsureAdminWithToken is EnsureAdmin for an operator-supplied token (a mounted
// Secret) instead of a random one, and returns the token when it gave one, ""
// when it changed nothing. It acts only when the store has no working admin, so
// a token rotated through the tools is never undone by a restart. It fails
// closed: when agent admin exists and its token is not the supplied one (it was
// rotated away), the supplied token is not put back and an error is returned.
// A store shared by replicas remembers every supplied token it gave out, so one
// is never given out again once rotated or deleted away, even when no admin
// record is left (see firstAdminTokens).
func (s *Service) EnsureAdminWithToken(ctx context.Context, ttl time.Duration, given string) (string, error) {
	tok, err := s.ensureAdminWithToken(ctx, ttl, given)
	if err == nil || given == "" {
		return tok, err
	}
	// Replicas of a fresh install start from the same file at once, so another
	// one may have created admin from it after this one loaded the store. Read
	// the store again and decide once more: an admin holding the file's token is
	// then a working admin, and a token rotated away is still refused.
	if rerr := s.Load(ctx); rerr != nil {
		return tok, err
	}
	return s.ensureAdminWithToken(ctx, ttl, given)
}

func (s *Service) ensureAdminWithToken(ctx context.Context, ttl time.Duration, given string) (string, error) {
	rec, _ := s.store.(firstAdminTokens)
	if given != "" && rec != nil {
		if err := s.markFirstAdminTokenIfHeld(ctx, rec, HashToken(given)); err != nil {
			return "", fmt.Errorf("first-admin token: %w", err)
		}
	}
	s.mu.Lock()
	now := s.now()
	for _, a := range s.agents {
		if a.Admin && !a.Expired(now) {
			s.mu.Unlock()
			return "", nil
		}
	}
	a, exists := s.agents[FirstAdminName]
	anyAdmin := false
	for _, o := range s.agents {
		anyAdmin = anyAdmin || o.Admin
	}
	s.mu.Unlock()
	// With a file, admin is created or renewed only from it: from an empty store
	// (no admin record at all) with a token never given out before, or while
	// admin still holds the file's token. Any other store without a working
	// admin had its admin rotated or deleted away.
	if given != "" && !(exists && a.Admin && HashToken(given) == a.Hash) {
		used := false
		if !anyAdmin && rec != nil {
			var err error
			if used, err = rec.FirstAdminTokenUsed(ctx, HashToken(given)); err != nil {
				return "", fmt.Errorf("first-admin token: %w", err)
			}
		}
		if anyAdmin || used {
			return "", fmt.Errorf("no working admin, and agent %q does not hold the first-admin token any more (rotated or deleted away): as cluster admin, delete the agent records of the admins from the store (cells: label xray.triageagent.dev/store=agent; SQLite: the admin=1 rows of access_agents) and replace the Secret with a new token, then restart", FirstAdminName)
		}
	}
	if !exists {
		tok, err := s.createAgent(ctx, FirstAdminName, []string{"*"}, true, ttl, given)
		if err != nil || given == "" || rec == nil {
			return tok, err
		}
		if err := rec.MarkFirstAdminToken(ctx, HashToken(given)); err != nil {
			return "", fmt.Errorf("first admin: record the token as given out: %w", err)
		}
		return tok, nil
	}
	if !a.Admin {
		return "", fmt.Errorf("no admin agent exists and the name %q belongs to an agent that is not one; create an admin with `xray graph agent-token -store-path <file> -name <other-name> -tenants '*' -admin` (SQLite store only)", FirstAdminName)
	}
	if given == "" {
		return s.RotateAgent(ctx, FirstAdminName, ttl)
	}
	// The same credential, expired and never rotated away: renew it.
	if _, err := s.SetExpiry(ctx, FirstAdminName, ttl); err != nil {
		return "", err
	}
	return given, nil
}

// markFirstAdminTokenIfHeld records a supplied token as given out while an
// agent holds it, which covers a start that created the admin but failed to
// record the token.
func (s *Service) markFirstAdminTokenIfHeld(ctx context.Context, rec firstAdminTokens, hash string) error {
	s.mu.RLock()
	_, held := s.byHash[hash]
	s.mu.RUnlock()
	if !held {
		return nil
	}
	used, err := rec.FirstAdminTokenUsed(ctx, hash)
	if err != nil || used {
		return err
	}
	return rec.MarkFirstAdminToken(ctx, hash)
}

// ImportAgent adds an agent that already has a token hash, unless one of that
// name exists. It is how an earlier grants file moves into the store.
func (s *Service) ImportAgent(ctx context.Context, name, hash string, tenants []string) (bool, error) {
	if !agentRE.MatchString(name) || len(hash) != 64 {
		return false, fmt.Errorf("agent %q needs a name and a sha256 hash", name)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.reloadDeferred(ctx)
	if _, ok := s.agents[name]; ok {
		return false, nil
	}
	for _, t := range tenants {
		if t != "*" {
			if _, ok := s.tenants[t]; !ok {
				if err := s.store.PutTenant(ctx, Tenant{Key: t, CreatedAt: time.Now().UTC()}); err != nil {
					return false, err
				}
				s.tenants[t] = Tenant{Key: t}
			}
		}
	}
	return true, s.store.PutAgent(ctx, Agent{Name: name, Hash: hash, Tenants: dedupe(tenants), CreatedAt: time.Now().UTC()})
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, t := range in {
		if t != "" && !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	sort.Strings(out)
	return out
}
