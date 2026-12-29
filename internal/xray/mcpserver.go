package xray

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/server"
	"github.com/rs/zerolog"

	msnap "github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
)

// writeScopeTools require scopeWrite; everything else requires scopeRead.
var writeScopeTools = map[string]bool{
	"upsert_memory":      true,
	"delete_memory":      true,
	"refute_memory":      true,
	"consolidate_memory": true,
	"expire_memory":      true,
	"supersede_memory":   true,
}

// memberWriteTools are the write tools a token holding scopeWriteOwn may call.
// consolidate_memory is not among them: it writes shared cells.
var memberWriteTools = map[string]bool{
	"upsert_memory":    true,
	"delete_memory":    true,
	"refute_memory":    true,
	"expire_memory":    true,
	"supersede_memory": true,
}

type memberOwnerKey struct{}

// withMemberOwner binds a request to one owner hash: a member token never acts
// on another person's private cells, whatever subject the caller passes (ADR 067).
func withMemberOwner(ctx context.Context, ownerHash string) context.Context {
	return context.WithValue(ctx, memberOwnerKey{}, ownerHash)
}

// memberOwner returns the owner hash of an owner-bound request.
func memberOwner(ctx context.Context) (string, bool) {
	h, ok := ctx.Value(memberOwnerKey{}).(string)
	return h, ok
}

// boundSubject is the subject a read uses: an owner-bound caller's non-empty
// subject becomes their own hash, an empty one stays empty (shared cells only).
func boundSubject(ctx context.Context, subject string) string {
	if owner, ok := memberOwner(ctx); ok && subject != "" {
		return owner
	}
	return subject
}

// memberPrivateLimit caps the private cells, in any status, one member may hold.
// Only delete_memory frees room: expired and superseded cells still count.
const memberPrivateLimit = 1000

// ownsPrivate reports whether it is a private cell owned by owner.
func ownsPrivate(it *MemoryItem, owner string) bool {
	return it != nil && isPrivateScope(it.Scope) && it.Subject == owner
}

const (
	errMembersPrivateOnly = `{"error":"members can write private notes only"}`
	errMemberSharedTarget = `{"error":"forbidden","reason":"members can change their own private notes only"}`
)

// DefaultMCPListMemoryMaxLimit / DefaultMCPSearchMemoryMaxLimit are the
// fallback hard result-count ceilings for list_memory/search_memory when the
// caller (main.go) doesn't override them via --mcp-list-memory-max-limit /
// --mcp-search-memory-max-limit. Applied regardless of what limit the MCP
// caller requests — a misbehaving or adversarial client (the limit is fully
// caller-controlled otherwise) cannot force a full-store dump (ADR-051).
const (
	DefaultMCPListMemoryMaxLimit   = 20
	DefaultMCPSearchMemoryMaxLimit = 10
	DefaultMCPRecentMemoryMaxLimit = 20
)

// fullKindVocabulary documents every ADR-020 memory kind for MCP tool
// descriptions — not just the 5 kinds X-Ray's own content happens to
// use, so external agents know the SRE-flavored kinds are
// valid too.
const fullKindVocabulary = "stable_fact, recent_change, system_identity, event, note, active_concern, operational_pattern, watch_item, hypothesis, unknown"

// NewMCPServer returns an HTTP handler exposing memory tools.
// syncer and namespace are optional: if syncer is non-nil, upsert/delete also
// persist changes to AwarenessMemoryCell CRs in the cluster.
// listMemoryMaxLimit/searchMemoryMaxLimit/recentMemoryMaxLimit are hard
// result-count ceilings for list_memory/search_memory/recent_memory
// (ADR-051); pass <= 0 to use the Default* constants.
//
// Authentication accepts two credential types, tried in order:
//  1. an X-Ray-issued OAuth JWT (when auth != nil) — carries per-user scopes;
//  2. the static shared Bearer secret from getToken() — treated as full scope.
//
// At least one must be configured; otherwise the endpoint fails closed (503).
func NewMCPServer(memory *MemoryStore, logger zerolog.Logger, getToken func() string, auth *mcpAuthorizer, syncer *CellSyncer, namespace string, memMapsDeps *msnap.Deps, listMemoryMaxLimit, searchMemoryMaxLimit, recentMemoryMaxLimit int) http.Handler {
	t := &memoryTools{memory: memory, logger: logger, syncer: syncer, namespace: namespace,
		listMax: listMemoryMaxLimit, searchMax: searchMemoryMaxLimit, recentMax: recentMemoryMaxLimit}
	if t.listMax <= 0 {
		t.listMax = DefaultMCPListMemoryMaxLimit
	}
	if t.searchMax <= 0 {
		t.searchMax = DefaultMCPSearchMemoryMaxLimit
	}
	if t.recentMax <= 0 {
		t.recentMax = DefaultMCPRecentMemoryMaxLimit
	}
	s := server.NewMCPServer("xray-mcp", "1.0.0")
	t.getMemory(s)
	t.fetchMemory(s)
	t.recentMemory(s)
	t.listMemory(s)
	t.searchMemory(s)
	t.upsertMemory(s)
	t.refuteMemory(s)
	t.consolidateMemory(s)
	t.expireMemory(s)
	t.supersedeMemory(s)
	t.getMemoryContext(s)
	t.deleteMemory(s)
	logger.Info().Msg("mcp: memory tools registered on /mcp (get_memory, list_memory, search_memory, fetch_memory, recent_memory, upsert_memory, delete_memory, refute_memory, consolidate_memory, expire_memory, supersede_memory, get_memory_context)")

	// Code graph (ADR-046): when a snapshot is configured, expose its six read
	// tools (search_graph, search_graph_docs, get_graph_node,
	// get_graph_impact, get_graph_stats) on this same auth-gated /mcp endpoint, so
	// external agents reach memory + code through one credential. All read-scope;
	// update_code_graph is not registered (the binary is CGO-free, no parser).
	if memMapsDeps != nil {
		msnap.RegisterReadTools(s, *memMapsDeps)
		logger.Info().Msg("mcp: recall read tools registered on /mcp (search_graph, search_graph_docs, get_graph_node, get_graph_impact, get_graph_stats)")
	}

	// Throttle MCP calls per client IP — tool calls drive memory writes and
	// (via search) embedding spend. Generous burst, ~5 req/s sustained.
	return &mcpGate{token: getToken, auth: auth, logger: logger, limiter: newKeyedRateLimiter(200*time.Millisecond, 20),
		next: server.NewStreamableHTTPServer(s)}
}

// mcpGate lets a caller with a credential through to the tools its scopes allow.
type mcpGate struct {
	token   func() string  // the static shared secret, "" for none
	auth    *mcpAuthorizer // nil without OAuth
	logger  zerolog.Logger
	limiter *keyedRateLimiter
	next    http.Handler
}

func (g *mcpGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	staticTok := g.token()
	// Fail closed: with NEITHER an OAuth signing key NOR a static secret
	// configured, the endpoint must never serve — it exposes memory
	// write/delete.
	if g.auth == nil && staticTok == "" {
		g.logger.Warn().Msg("mcp request rejected: no credential configured (fail-closed)")
		http.Error(w, `{"error":"mcp auth not configured"}`, http.StatusServiceUnavailable)
		return
	}

	cred := bearerToken(r)
	var scopes []string
	var sub string
	authed := false
	// A write is human when the credential names a person (an OAuth JWT with
	// a subject), derived otherwise: the shared secret identifies nobody.
	origin := OriginDerived
	// 1. OAuth JWT (per-user scopes).
	if g.auth != nil && cred != "" {
		if s, sc, ok := g.auth.validateMCPToken(cred); ok {
			sub, scopes, authed = s, sc, true
			if sub != "" {
				origin = OriginHuman
			}
		}
	}
	// 2. Static shared secret (full scope). Constant-time compare.
	if !authed && staticTok != "" && cred != "" &&
		subtle.ConstantTimeCompare([]byte(cred), []byte(staticTok)) == 1 {
		scopes, authed = allMCPScopes, true
	}
	if !authed {
		challenge(w, g.auth)
		return
	}

	// Per-tool scope enforcement. Peek at the JSON-RPC body to find a
	// tools/call name; non-call requests (initialize, tools/list) need only
	// read scope. Body is restored for the downstream handler.
	tool, body := peekToolCall(r)
	need := scopeRead
	allowed := hasScope(scopes, need)
	if writeScopeTools[tool] {
		need = scopeWrite
		allowed = hasScope(scopes, scopeWrite) || (memberWriteTools[tool] && hasScope(scopes, scopeWriteOwn))
	}
	// A token without the full write scope is a member's: it is bound to its
	// own hash. A bound token that names no subject has no owner: refuse it.
	bound := !hasScope(scopes, scopeWrite)
	if bound && sub == "" {
		allowed = false
	}
	// Turning --mcp-member-access off cuts member tokens already issued.
	if bound && hasScope(scopes, scopeWriteOwn) && (g.auth == nil || !g.auth.memberAccess) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"error":"member access is off"}`)) //nolint:errcheck
		return
	}
	if !allowed {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"error":"insufficient_scope","scope":"` + need + `"}`)) //nolint:errcheck
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r = r.WithContext(withWriteOrigin(r.Context(), origin))
	if bound {
		r = r.WithContext(withMemberOwner(r.Context(), stableUserID(sub)))
	}

	if !g.limiter.allow(clientIP(r.Header.Get("X-Forwarded-For"), r.Header.Get("X-Real-IP"), r.RemoteAddr)) {
		http.Error(w, `{"error":"rate limited"}`, http.StatusTooManyRequests)
		return
	}
	g.next.ServeHTTP(w, r)
}

// bearerToken extracts the credential from an Authorization: Bearer header.
// The scheme is case-insensitive per RFC 6750/7235.
func bearerToken(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	if len(auth) < 8 || !strings.EqualFold(auth[:7], "Bearer ") {
		return ""
	}
	return auth[7:]
}

// challenge writes a 401. When OAuth is configured it includes the RFC 9728
// WWW-Authenticate pointer so MCP clients can discover the authorization server;
// otherwise it keeps the bare 401 used by static-secret-only deployments.
func challenge(w http.ResponseWriter, auth *mcpAuthorizer) {
	if auth != nil {
		w.Header().Set("WWW-Authenticate",
			`Bearer realm="mcp", resource_metadata="`+auth.issuer+
				`/.well-known/oauth-protected-resource", scope="`+
				strings.Join(auth.advertisedScopes(), " ")+`"`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	w.Write([]byte(`{"error":"unauthorized"}`)) //nolint:errcheck
}

// peekToolCall reads the request body and, if it is a tools/call request,
// returns the tool name. It always returns the full body so the caller can
// restore r.Body for the downstream handler.
func peekToolCall(r *http.Request) (tool string, body []byte) {
	if r.Body == nil {
		return "", nil
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return "", body
	}
	var rpc struct {
		Method string `json:"method"`
		Params struct {
			Name string `json:"name"`
		} `json:"params"`
	}
	if json.Unmarshal(body, &rpc) == nil && rpc.Method == "tools/call" {
		return rpc.Params.Name, body
	}
	return "", body
}

// stringList reads a JSON array argument as strings, skipping non-strings. It
// returns nil when the argument is absent or not an array.
func stringList(v any) []string {
	raw, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, e := range raw {
		if s, ok := e.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// errJSON renders an MCP tool error body.
func errJSON(msg string) string {
	b, _ := json.Marshal(map[string]string{"error": msg})
	return string(b)
}

// contextRow is one cell of a get_memory_context answer, shared by the MCP tool
// and the voice tool of the same name.
type contextRow struct {
	ID         string  `json:"id"`
	Kind       string  `json:"kind"`
	Subject    string  `json:"subject,omitempty"`
	Title      string  `json:"title"`
	Content    string  `json:"content"`
	Confidence string  `json:"confidence,omitempty"`
	IsAnchor   bool    `json:"is_anchor,omitempty"`
	Score      float32 `json:"score,omitempty"`
	Truncated  bool    `json:"truncated,omitempty"`
}

// contextRows lists the anchor cells, then the activated ones by relevance, with
// the ids and kinds of all of them for the hit event.
func contextRows(anchors []*MemoryItem, activated []ScoredItem) (rows []contextRow, ids, kinds []string) {
	for _, it := range anchors {
		rows = append(rows, contextRow{ID: it.ID, Kind: it.Kind, Subject: it.Subject, Title: it.Title, Content: it.Content, Confidence: it.Confidence, IsAnchor: true})
		ids, kinds = append(ids, it.ID), append(kinds, it.Kind)
	}
	for _, a := range activated {
		it := a.Item
		rows = append(rows, contextRow{ID: it.ID, Kind: it.Kind, Subject: it.Subject, Title: it.Title, Content: it.Content, Confidence: it.Confidence, Score: a.Score})
		ids, kinds = append(ids, it.ID), append(kinds, it.Kind)
	}
	return rows, ids, kinds
}
