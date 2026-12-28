// Package tenantadmin is the MCP endpoint an admin agent uses to create
// tenants and agents while the server runs (ADR-069). It needs an admin
// agent's token, and it only ever writes to the access store; the tenants'
// memories are reached through their own endpoints.
package tenantadmin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
	"net/http"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
)

// Hooks connect a change to the rest of the server.
type Hooks struct {
	// DeleteMemory removes a deleted tenant's memory map. Nil leaves it.
	DeleteMemory func(ctx context.Context, tenant string) error
	// DefaultTokenTTL is how long a new token lasts when the caller names no ttl.
	// Zero means a token with no ttl never expires.
	DefaultTokenTTL time.Duration
	// Changed runs after any change, so the server can start or stop what a
	// tenant needs (reading its memory directory).
	Changed func()
	// CheckMapSources returns the sources as they are stored, or says what is wrong.
	// Nil leaves the tool out: the server takes no maps from a registry (ADR-074).
	CheckMapSources func([]access.MapSource) ([]access.MapSource, error)
	// MapKey is the public key that maps for the tenant are encrypted with, "" for none.
	MapKey func(tenant string) string
}

// Handler serves the admin tools at whatever path it is mounted. A request
// without an admin agent's bearer token is refused before any tool runs.
func Handler(svc *access.Service, h Hooks) http.Handler {
	s := server.NewMCPServer("x-ray-admin", "0.1.0")
	changed := func() {
		if h.Changed != nil {
			h.Changed()
		}
	}
	text := func(v any) (*mcp.CallToolResult, error) {
		b, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		return mcp.NewToolResultText(string(b)), nil
	}
	fail := func(err error) (*mcp.CallToolResult, error) { return mcp.NewToolResultError(err.Error()), nil }
	str := func(req mcp.CallToolRequest, k string) string {
		v, _ := req.GetArguments()[k].(string)
		return strings.TrimSpace(v)
	}
	// ttl reads the optional ttl argument: absent means the server default, "never" no expiry.
	ttl := func(req mcp.CallToolRequest) (time.Duration, error) {
		if str(req, "ttl") == "" {
			return h.DefaultTokenTTL, nil
		}
		return access.ParseTTL(str(req, "ttl"))
	}
	expiryOf := func(a access.Agent) any {
		if a.ExpiresAt.IsZero() {
			return "never"
		}
		return a.ExpiresAt.Format(time.RFC3339)
	}
	list := func(req mcp.CallToolRequest, k string) []string {
		var out []string
		for _, p := range strings.Split(str(req, k), ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		return out
	}

	s.AddTool(mcp.NewTool("tenant_list",
		mcp.WithDescription("List the tenants: key, name, the directory its memories are written to (flush_dir, empty when none) and when it was created."),
		mcp.WithToolAnnotation(mcp.ToolAnnotation{ReadOnlyHint: ptr(true)}),
	), func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		ts, err := svc.Tenants(ctx)
		if err != nil {
			return fail(err)
		}
		return text(map[string]any{"count": len(ts), "tenants": ts})
	})

	s.AddTool(mcp.NewTool("tenant_create",
		mcp.WithDescription("Create a tenant: an isolated memory, reached at /mcp/t/<tenant> by the agents granted it. The key is lowercase letters, digits, '.', '_' and '-'. It takes effect at once; nothing restarts."),
		mcp.WithString("tenant", mcp.Description("The tenant key, e.g. acme"), mcp.Required()),
		mcp.WithString("name", mcp.Description("A display name")),
		mcp.WithString("flush_dir", mcp.Description("Optional absolute path of the folder holding Claude Code's project directories; the tenant's memories are then written there as Markdown files and read back. Leave empty for a tenant that has no files (a server in a cluster).")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		key := str(req, "tenant")
		// Another replica may have created it a moment ago: its memory must stay.
		if err := svc.Load(ctx); err != nil {
			return fail(err)
		}
		if _, ok := svc.Tenant(ctx, key); ok {
			return fail(fmt.Errorf("tenant %q already exists", key))
		}
		// What is stored under the key of a new tenant is left from a deleted one, and
		// is not the new one's to read. It goes before the tenant exists, so that
		// nothing of the new one can be there yet, and a failure leaves no tenant.
		if h.DeleteMemory != nil {
			if err := h.DeleteMemory(ctx, key); err != nil {
				return fail(fmt.Errorf("tenant %q not created: the memory left from a deleted tenant of that key was not removed: %w", key, err))
			}
		}
		t, err := svc.CreateTenant(ctx, key, str(req, "name"), str(req, "flush_dir"))
		if err != nil {
			return fail(err)
		}
		changed()
		return text(map[string]any{"created": t, "endpoint": "/mcp/t/" + t.Key})
	})

	s.AddTool(mcp.NewTool("tenant_set_flush_dir",
		mcp.WithDescription("Set, or clear with an empty value, the folder a tenant's memories are written to as Markdown files."),
		mcp.WithString("tenant", mcp.Description("The tenant key"), mcp.Required()),
		mcp.WithString("flush_dir", mcp.Description("Absolute path, or empty to stop writing files")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if err := svc.SetFlushDir(ctx, str(req, "tenant"), str(req, "flush_dir")); err != nil {
			return fail(err)
		}
		changed()
		return text(map[string]any{"tenant": str(req, "tenant"), "flush_dir": str(req, "flush_dir")})
	})

	if h.CheckMapSources != nil {
		s.AddTool(mcp.NewTool("tenant_set_map_sources",
			mcp.WithDescription("Set the registry repositories a tenant's maps may come from. The list replaces the one before; an empty one allows none, and maps that are no longer allowed stop being served at once. An admin, or the tenant's agents where tenant_adds is true, then add maps with `xray graph push`."),
			mcp.WithString("tenant", mcp.Description("The tenant key"), mcp.Required()),
			mcp.WithArray("sources", mcp.Description("The sources"), mcp.Required(), mcp.Items(map[string]any{
				"type": "object", "required": []string{"repository"}, "additionalProperties": false,
				"properties": map[string]any{
					"repository":  map[string]any{"type": "string", "description": "Host and path, e.g. ghcr.io/acme/maps. It allows that repository and those below it."},
					"credential":  map[string]any{"type": "string", "description": "The login the server uses there: the name of a docker config in -map-credentials-dir without .json, or `workload` for the server's own cloud identity. Empty: no login."},
					"encrypted":   map[string]any{"type": "boolean", "description": "Take only maps encrypted for this tenant. Use it where tenants share a repository."},
					"tenant_adds": map[string]any{"type": "boolean", "description": "Let the tenant's agents add and remove maps. Otherwise only an admin does."},
				},
			})),
		), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			key := str(req, "tenant")
			raw, ok := req.GetArguments()["sources"].([]any)
			if !ok {
				return fail(fmt.Errorf("sources must be a list"))
			}
			b, err := json.Marshal(raw)
			if err != nil {
				return fail(err)
			}
			var in []access.MapSource
			d := json.NewDecoder(bytes.NewReader(b))
			d.DisallowUnknownFields() // a misspelt "encrypted" must not be taken for false
			if err := d.Decode(&in); err != nil {
				return fail(fmt.Errorf("sources: %w", err))
			}
			sources, err := h.CheckMapSources(in)
			if err != nil {
				return fail(err)
			}
			if err := svc.SetMapSources(ctx, key, sources); err != nil {
				return fail(err)
			}
			changed()
			out := map[string]any{"tenant": key, "map_sources": sources}
			if h.MapKey != nil {
				if k := h.MapKey(key); k != "" {
					out["key"] = k
				} else {
					out["note"] = "this tenant has no key in -map-keys-dir, so it cannot have encrypted maps"
				}
			}
			return text(out)
		})
	}

	s.AddTool(mcp.NewTool("tenant_delete",
		mcp.WithDescription("Delete a tenant: its grants and its memory map are removed. The Markdown files already written to its flush_dir are not touched. This cannot be undone; confirm must repeat the tenant key."),
		mcp.WithString("tenant", mcp.Description("The tenant key"), mcp.Required()),
		mcp.WithString("confirm", mcp.Description("The same tenant key, to confirm"), mcp.Required()),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		key := str(req, "tenant")
		if key == "" || str(req, "confirm") != key {
			return fail(fmt.Errorf("confirm must repeat the tenant key %q", key))
		}
		if err := svc.DeleteTenant(ctx, key); err != nil {
			return fail(err)
		}
		if h.DeleteMemory != nil {
			if err := h.DeleteMemory(ctx, key); err != nil {
				changed()
				return fail(fmt.Errorf("tenant %q is deleted but its memory map was not removed: %w", key, err))
			}
		}
		changed()
		return text(map[string]any{"deleted": key})
	})

	s.AddTool(mcp.NewTool("agent_list",
		mcp.WithDescription("List the agents: name, the tenants each may use, whether it is an admin, when it was created, and when its token expires (expires_at, \"never\" when it does not; expired is true once it has). Tokens are never shown."),
		mcp.WithToolAnnotation(mcp.ToolAnnotation{ReadOnlyHint: ptr(true)}),
	), func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		as, err := svc.Agents(ctx)
		if err != nil {
			return fail(err)
		}
		now := time.Now()
		out := make([]map[string]any, 0, len(as))
		for _, a := range as {
			out = append(out, map[string]any{"name": a.Name, "tenants": a.Tenants, "admin": a.Admin, "created_at": a.CreatedAt, "expires_at": expiryOf(a), "expired": a.Expired(now)})
		}
		return text(map[string]any{"count": len(out), "agents": out})
	})

	s.AddTool(mcp.NewTool("agent_create",
		mcp.WithDescription("Create an agent and return its bearer token, shown once and never again. The agent may use the tenants listed (they must exist; * means all). Give the token to the agent as 'Authorization: Bearer <token>' on /mcp/t/<tenant>."),
		mcp.WithString("agent", mcp.Description("The agent name, e.g. antigravity"), mcp.Required()),
		mcp.WithString("tenants", mcp.Description("Comma-separated tenant keys, or *"), mcp.Required()),
		mcp.WithBoolean("admin", mcp.Description("Let this agent use the admin endpoint too (default false)")),
		mcp.WithString("ttl", mcp.Description("How long the token lasts: 30d, 24h, 90m, or never. Empty uses the server's default.")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		admin, _ := req.GetArguments()["admin"].(bool)
		d, err := ttl(req)
		if err != nil {
			return fail(err)
		}
		tok, err := svc.CreateAgent(ctx, str(req, "agent"), list(req, "tenants"), admin, d)
		if err != nil {
			return fail(err)
		}
		return text(map[string]any{"agent": str(req, "agent"), "token": tok, "expires": expiryString(d), "note": "shown once; X-Ray keeps only its hash"})
	})

	s.AddTool(mcp.NewTool("agent_grant",
		mcp.WithDescription("Let an agent use a tenant."),
		mcp.WithString("agent", mcp.Description("The agent name"), mcp.Required()),
		mcp.WithString("tenant", mcp.Description("The tenant key (it must exist)"), mcp.Required()),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if err := svc.Grant(ctx, str(req, "agent"), str(req, "tenant"), false); err != nil {
			return fail(err)
		}
		return text(map[string]any{"agent": str(req, "agent"), "granted": str(req, "tenant")})
	})

	s.AddTool(mcp.NewTool("agent_revoke_grant",
		mcp.WithDescription("Stop an agent using a tenant. It takes effect on the agent's next request."),
		mcp.WithString("agent", mcp.Description("The agent name"), mcp.Required()),
		mcp.WithString("tenant", mcp.Description("The tenant key"), mcp.Required()),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if err := svc.Grant(ctx, str(req, "agent"), str(req, "tenant"), true); err != nil {
			return fail(err)
		}
		return text(map[string]any{"agent": str(req, "agent"), "revoked": str(req, "tenant")})
	})

	s.AddTool(mcp.NewTool("agent_rotate",
		mcp.WithDescription("Give an agent a new token; the old one stops working at once. The new token is shown once."),
		mcp.WithString("agent", mcp.Description("The agent name"), mcp.Required()),
		mcp.WithString("ttl", mcp.Description("How long the new token lasts: 30d, 24h, 90m, or never. Empty uses the server's default.")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		d, err := ttl(req)
		if err != nil {
			return fail(err)
		}
		tok, err := svc.RotateAgent(ctx, str(req, "agent"), d)
		if err != nil {
			return fail(err)
		}
		return text(map[string]any{"agent": str(req, "agent"), "token": tok, "expires": expiryString(d), "note": "shown once; X-Ray keeps only its hash"})
	})

	s.AddTool(mcp.NewTool("agent_set_ttl",
		mcp.WithDescription("Change when an agent's current token expires, without changing the token: 30d, 24h or 90m from now, or never. To end a token now, delete the agent or rotate it."),
		mcp.WithString("agent", mcp.Description("The agent name"), mcp.Required()),
		mcp.WithString("ttl", mcp.Description("30d, 24h, 90m, or never"), mcp.Required()),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		d, err := access.ParseTTL(str(req, "ttl"))
		if err != nil {
			return fail(err)
		}
		at, err := svc.SetExpiry(ctx, str(req, "agent"), d)
		if err != nil {
			return fail(err)
		}
		exp := "never"
		if !at.IsZero() {
			exp = at.Format(time.RFC3339)
		}
		return text(map[string]any{"agent": str(req, "agent"), "expires": exp})
	})

	s.AddTool(mcp.NewTool("agent_delete",
		mcp.WithDescription("Delete an agent; its token stops working at once. The last admin cannot be deleted."),
		mcp.WithString("agent", mcp.Description("The agent name"), mcp.Required()),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if err := svc.DeleteAgent(ctx, str(req, "agent")); err != nil {
			return fail(err)
		}
		return text(map[string]any{"deleted": str(req, "agent")})
	})

	inner := server.NewStreamableHTTPServer(s)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := httpguard.BearerToken(r)
		a, ok := svc.Authenticate(r.Context(), tok)
		if !ok || !a.Admin {
			w.Header().Set("WWW-Authenticate", `Bearer realm="x-ray-admin"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		inner.ServeHTTP(w, r)
	})
}

func ptr[T any](v T) *T { return &v }

func expiryString(d time.Duration) string {
	if d <= 0 {
		return "never"
	}
	return time.Now().UTC().Add(d).Format(time.RFC3339)
}
