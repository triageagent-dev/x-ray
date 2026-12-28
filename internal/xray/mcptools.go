package xray

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/rs/zerolog"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/pkg/memstore"
)

// memoryTools are the memory tools of the MCP server, one method each.
type memoryTools struct {
	memory    *MemoryStore
	logger    zerolog.Logger
	syncer    *CellSyncer // nil without a cluster
	namespace string

	listMax, searchMax, recentMax int // ceilings of the tools' limit argument
}

// persist writes items to their cells in the background.
func (t *memoryTools) persist(items []*MemoryItem) {
	if t.syncer == nil {
		return
	}
	go func() {
		for _, it := range items {
			if err := t.syncer.Persist(context.Background(), it, t.namespace); err != nil {
				t.logger.Warn().Err(err).Str("id", it.ID).Msg("persist cell CR failed")
			}
		}
	}()
}

// remove deletes the item's cell in the background.
func (t *memoryTools) remove(id string) {
	if t.syncer == nil {
		return
	}
	go func() {
		if err := t.syncer.Remove(context.Background(), id, t.namespace); err != nil {
			t.logger.Warn().Err(err).Str("id", id).Msg("remove cell CR failed")
		}
	}()
}

// getMemory registers get_memory: orientation snapshot: counts by kind and the memory summary
// text. No items returned. Same shape as the voice tool of the same name
// (ADR-051).
func (t *memoryTools) getMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("get_memory",
		mcp.WithDescription("Get an orientation summary of stored memory: item counts by kind and the memory summary text. Call this for a quick overview before deciding whether to list or search."),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		items := t.memory.AllItems("")
		if owner, ok := memberOwner(ctx); ok {
			// shared cells plus the caller's own private ones, never another's
			items = append(items, t.memory.List("", scopePrivate, owner, 0)...)
		}
		counts := map[string]int{}
		for _, it := range items {
			counts[it.Kind]++
		}
		b, _ := json.Marshal(map[string]any{
			"total":   len(items),
			"by_kind": counts,
		})
		t.logger.Debug().Int("total", len(items)).Msg("mcp get_memory")
		return mcp.NewToolResultText(string(b)), nil
	})
}

// fetchMemory registers fetch_memory: exact retrieval of one or more items by id, in the order
// requested (ADR-051). Replaces get_memory_context's id-mode (the
// subject-listing mode folds into list_memory, redundant otherwise) and
// voice's get_pinned_items (batched fetch of several known ids). A missing
// id or a private item whose subject doesn't match the caller's supplied
// subject is silently omitted from the result, not an error — so one bad
// id in a batch doesn't fail the whole call, and ownership isn't leaked by
// an error message that confirms existence.
func (t *memoryTools) fetchMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("fetch_memory",
		mcp.WithDescription("Fetch the full content of one or more memory items by ID, in the order given. Use this when you already know the exact id(s) — from a prior list_memory/search_memory result, or a caller-tracked set (e.g. pinned items). A missing id or a private item you don't own is simply absent from the result, not an error."),
		mcp.WithArray("ids", mcp.Description("Item IDs to fetch"), mcp.Required()),
		mcp.WithString("subject", mcp.Description("Your own subject — required to fetch a private item you own; omitted or mismatched private items are skipped")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		subject, _ := args["subject"].(string)
		subject = boundSubject(ctx, subject)
		_, bound := memberOwner(ctx)
		var ids []string
		if raw, ok := args["ids"].([]any); ok {
			for _, v := range raw {
				if s, ok := v.(string); ok && s != "" {
					ids = append(ids, s)
				}
			}
		}
		items := make([]*MemoryItem, 0, len(ids))
		for _, id := range ids {
			it := t.memory.GetItem(id)
			if it == nil {
				continue
			}
			if isPrivateScope(it.Scope) && (it.Subject != subject || (bound && subject == "")) {
				continue
			}
			items = append(items, it)
		}
		t.logger.Debug().Int("requested", len(ids)).Int("found", len(items)).Msg("mcp fetch_memory")
		b, _ := json.MarshalIndent(map[string]any{"count": len(items), "items": items}, "", "  ")
		return mcp.NewToolResultText(string(b)), nil
	})
}

// recentMemory registers recent_memory: episodic items, newest-first by creation time (ADR-051).
// A genuinely different shape from list_memory (ordering matters, kind is
// implicitly episodic), not just a filter variant. Replaces voice's
// get_recent_memory; now available on MCP too.
func (t *memoryTools) recentMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("recent_memory",
		mcp.WithDescription("Recall the most recent episodic memories (what happened in past sessions/conversations), newest first. Call this early when continuing a prior session or asked 'where were we'."),
		mcp.WithString("subject", mcp.Description("Your own subject — episodic memories are private, scoped to whoever wrote them")),
		mcp.WithNumber("limit", mcp.Description(fmt.Sprintf("How many recent memories to return (default %d, hard-capped at %d)", t.recentMax, t.recentMax))),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		subject, _ := args["subject"].(string)
		subject = boundSubject(ctx, subject)
		limit := t.recentMax
		if l, ok := args["limit"].(float64); ok && l > 0 {
			limit = int(l)
		}
		if limit > t.recentMax {
			limit = t.recentMax
		}
		items := t.memory.ListRecent("episodic", scopePrivate, subject, limit)
		type row struct {
			ID        string `json:"id"`
			Title     string `json:"title"`
			Content   string `json:"content"`
			CreatedAt string `json:"created_at"`
		}
		rows := make([]row, 0, len(items))
		for _, it := range items {
			rows = append(rows, row{ID: it.ID, Title: it.Title, Content: it.Content, CreatedAt: it.CreatedAt.UTC().Format(time.RFC3339)})
		}
		t.logger.Debug().Str("subject", subject).Int("results", len(rows)).Msg("mcp recent_memory")
		b, _ := json.Marshal(map[string]any{"count": len(rows), "items": rows})
		return mcp.NewToolResultText(string(b)), nil
	})
}

func (t *memoryTools) listMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("list_memory",
		mcp.WithDescription("Browse memory items by structural filter (kind/subject), unranked. Supports kind-only and scope-only queries (e.g. scope=private with a subject). system_configuration is always excluded. For a private multi-tenant working set, pass subject as your own stable agent/user name — items written with the same subject and scope=private are only visible to callers who pass that subject."),
		mcp.WithString("kind", mcp.Description("Filter by kind: "+fullKindVocabulary)),
		mcp.WithString("subject", mcp.Description("Optional subject filter — pass your own name for private/working memory scoped to you")),
		mcp.WithNumber("limit", mcp.Description(fmt.Sprintf("Max results (default %d, hard-capped at %d)", t.listMax, t.listMax))),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		kind, _ := args["kind"].(string)
		subject, _ := args["subject"].(string)
		subject = boundSubject(ctx, subject)
		if msg := ValidateSearchKind(kind); msg != "" {
			return mcp.NewToolResultText(errJSON(msg)), nil
		}
		limit := t.listMax
		if l, ok := args["limit"].(float64); ok && l > 0 {
			limit = int(l)
		}
		if limit > t.listMax {
			limit = t.listMax
		}
		items := t.memory.FilterItems(subject, kind)
		if _, bound := memberOwner(ctx); bound && subject == "" {
			// an empty subject is the shared view: no private cell at all
			shared := items[:0]
			for _, it := range items {
				if !isPrivateItem(it.Kind, it.Scope) {
					shared = append(shared, it)
				}
			}
			items = shared
		}
		if len(items) > limit {
			items = items[:limit]
		}
		t.logger.Debug().Str("subject", subject).Str("kind", kind).Int("results", len(items)).Msg("mcp list_memory")
		b, _ := json.MarshalIndent(map[string]any{"subject": subject, "kind": kind, "count": len(items), "items": items}, "", "  ")
		return mcp.NewToolResultText(string(b)), nil
	})
}

// searchMemory registers search_memory: search the memory store by query. Named to match the voice
// tool of the same name.
func (t *memoryTools) searchMemory(s *server.MCPServer) {
	searchMemory := func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		query, _ := args["query"].(string)
		subject, _ := args["subject"].(string)
		subject = boundSubject(ctx, subject)
		kind, _ := args["kind"].(string)
		// Private cells are tenant-isolated by subject (ADR-028/037): the store
		// hides them whenever subject is empty, so an unscoped search returns only
		// public knowledge. Setting subject scopes to one owner's cells.
		if msg := ValidateSearchKind(kind); msg != "" {
			return mcp.NewToolResultText(errJSON(msg)), nil
		}
		limit := t.searchMax
		if l, ok := args["limit"].(float64); ok && l > 0 {
			limit = int(l)
		}
		if limit > t.searchMax {
			limit = t.searchMax
		}
		items := t.memory.Search(ctx, query, kind, subject, limit)
		// A recall lights the recalled cells and their region in a connected UI
		// (a hit event). Only shared items are named: the stream reaches every
		// client, and a private item's id is not theirs to see.
		hitIDs, hitKinds := make([]string, 0, len(items)), make([]string, 0, len(items))
		for _, it := range items {
			if !isPrivateItem(it.Kind, it.Scope) {
				hitIDs, hitKinds = append(hitIDs, it.ID), append(hitKinds, it.Kind)
			}
		}
		if len(hitIDs) > 0 {
			t.memory.PublishHit(hitIDs, kind, hitKinds)
		}
		t.logger.Debug().Str("subject", subject).Str("query", query).Str("kind", kind).Int("results", len(items)).Msg("mcp search_memory")
		rendered := annotateEventTimes(items)
		b, _ := json.MarshalIndent(map[string]any{"query": query, "subject": subject, "count": len(rendered), "items": rendered}, "", "  ")
		return mcp.NewToolResultText(string(b)), nil
	}
	searchMemoryOpts := []mcp.ToolOption{
		mcp.WithDescription("Search the memory store by relevance to a query. Leave subject empty to search shared (public) knowledge across all subjects. Private cells (scope=private, e.g. personal notes or another agent's private working memory) are tenant-isolated and only returned when you set subject to their owner — pass your own stable agent/user name to reach your own private items."),
		mcp.WithString("query", mcp.Description("Search query"), mcp.Required()),
		mcp.WithString("subject", mcp.Description("Optional subject filter; REQUIRED to retrieve a private cell (set it to the owner)")),
		mcp.WithString("kind", mcp.Description("Filter by kind: "+fullKindVocabulary)),
		mcp.WithNumber("limit", mcp.Description(fmt.Sprintf("Max results (default %d, hard-capped at %d)", t.searchMax, t.searchMax))),
	}
	s.AddTool(mcp.NewTool("search_memory", searchMemoryOpts...), searchMemory)
}

func (t *memoryTools) upsertMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("upsert_memory",
		mcp.WithDescription("Create or update a memory item. Pass id to update an existing item; omit to create new. For private, per-agent working memory shared across your own sessions, use scope=private with a stable subject (e.g. your agent's own name) — only callers passing that same subject can read it back via list_memory/search_memory."),
		mcp.WithString("id", mcp.Description("Existing item ID to update; omit to create a new item")),
		mcp.WithString("kind", mcp.Description("One of: "+fullKindVocabulary), mcp.Required()),
		mcp.WithString("scope", mcp.Description("Scope: 'public' (shared knowledge, visible to everyone including the X-Ray UI) or 'private' (isolated to subject — pass a stable subject like an agent's own name for private working memory)"), mcp.Required()),
		mcp.WithString("title", mcp.Description("Short title for the item"), mcp.Required()),
		mcp.WithString("content", mcp.Description("Full content/body in Markdown. Supports **bold**, _italic_, [links](url), ![images](url), headings, lists, blockquotes, code blocks."), mcp.Required()),
		mcp.WithString("subject", mcp.Description("Author or subject tag")),
		mcp.WithString("confidence", mcp.Description("Confidence level: high, medium, low")),
		mcp.WithString("event_date", mcp.Description("When this item happened: RFC3339 timestamp or a bare YYYY-MM-DD date (e.g. 2026-06-15T09:00:00Z or 2026-06-15). Rendered back to readers as an event_time annotation on search results.")),
		mcp.WithArray("tags", mcp.Description("Optional list of string tags")),
		mcp.WithArray("evidence_refs", mcp.Description("Optional ids of the cells or events this item was drawn from. refute_memory follows them: a model-written cell that cites a refuted one is retired with it.")),
		mcp.WithString("image_data", mcp.Description("Base64-encoded image bytes for Data[\"image\"] (thumbnail)")),
		mcp.WithString("image_mime", mcp.Description("MIME type of image_data, e.g. image/jpeg (default image/jpeg)")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		id, _ := args["id"].(string)
		kind, _ := args["kind"].(string)
		scope, _ := args["scope"].(string)
		title, _ := args["title"].(string)
		content, _ := args["content"].(string)
		subject, _ := args["subject"].(string)
		confidence, _ := args["confidence"].(string)
		eventDate, _ := args["event_date"].(string)
		imageData, _ := args["image_data"].(string)
		imageMime, _ := args["image_mime"].(string)
		tags := stringList(args["tags"])
		evidence := stringList(args["evidence_refs"])
		if owner, ok := memberOwner(ctx); ok {
			// A member writes private notes of their own: scope defaults to
			// private, shared is refused, the owner is the caller.
			if scope == "" {
				scope = scopePrivate
			}
			if scope != scopePrivate {
				return mcp.NewToolResultText(errMembersPrivateOnly), nil
			}
			subject = owner
			// A member cannot pick an id: it must name the member's own private
			// cell. A missing id and someone else's cell answer the same, so the
			// call is no oracle for which ids exist (ADR-067).
			if id != "" {
				if !ownsPrivate(t.memory.GetItem(id), owner) {
					return mcp.NewToolResultText(`{"error":"not found"}`), nil
				}
			} else if t.memory.CountPrivateOwned(owner) >= memberPrivateLimit {
				return mcp.NewToolResultText(`{"error":"private note limit reached"}`), nil
			}
		}
		if msg := ValidateWrite(kind, confidence); msg != "" {
			return mcp.NewToolResultText(errJSON(msg)), nil
		}
		// A private cell must have an owner — reject an ownerless private write,
		// which would otherwise be unreachable and (if the guard regressed) leak.
		if scope == scopePrivate && subject == "" {
			return mcp.NewToolResultText(`{"error":"subject is required when scope=private"}`), nil
		}
		// event_date is optional but, once given, must be a format
		// eventTimeAnnotation can render back out on read (RFC3339 or a bare
		// YYYY-MM-DD date) — reject anything else now rather than storing a
		// value that silently never annotates.
		if eventDate != "" {
			if _, ok := memstore.ParseEventDate(eventDate); !ok {
				return mcp.NewToolResultText(`{"error":"event_date must be RFC3339 (e.g. 2026-06-15T09:00:00Z) or YYYY-MM-DD"}`), nil
			}
		}
		var data map[string]mcell.DataEntry
		if imageData != "" {
			if imageMime == "" {
				imageMime = "image/jpeg"
			}
			data = map[string]mcell.DataEntry{
				"image": {Bytes: imageData, Mime: imageMime},
			}
		} else if id != "" {
			// Preserve existing data (e.g. image) when not supplying new image_data.
			if existing := t.memory.GetItem(id); existing != nil && existing.Data != nil {
				data = existing.Data
			}
		}
		var opts []UpsertOption
		if evidence != nil {
			opts = append(opts, WithEvidenceRefs(evidence))
		}
		result, errMsg := t.memory.Upsert(ctx, id, kind, scope, title, content, subject, confidence, eventDate, data, tags, opts...)
		if errMsg != "" {
			b, _ := json.Marshal(map[string]string{"error": errMsg})
			return mcp.NewToolResultText(string(b)), nil
		}
		t.logger.Info().Str("id", result.ID).Str("status", result.Status).Str("kind", kind).Str("title", title).Msg("mcp upsert_memory")
		if result.Item != nil {
			t.persist([]*MemoryItem{result.Item})
		}
		out := map[string]any{"id": result.ID, "status": result.Status, "kind": kind, "title": title}
		if result.Status == "merged" {
			out["merged_into"] = result.ID
		}
		b, _ := json.Marshal(out)
		return mcp.NewToolResultText(string(b)), nil
	})
}

func (t *memoryTools) refuteMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("refute_memory",
		mcp.WithDescription("Refute a memory item that is wrong, not merely out of date: it is retired (status stale), the reason and evidence are recorded on the cell (data.refuted), and every active model-written cell that cites it, by evidence ref or link, one hop away, is retired with it. A private item can only be refuted by passing the subject that owns it."),
		mcp.WithString("id", mcp.Description("Memory item ID"), mcp.Required()),
		mcp.WithString("reason", mcp.Description("Why the item is wrong"), mcp.Required()),
		mcp.WithArray("evidence", mcp.Description("Evidence that refutes it: event ids or cell ids")),
		mcp.WithString("subject", mcp.Description("Required to refute a private item — must match the item's own subject")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		id, _ := args["id"].(string)
		reason, _ := args["reason"].(string)
		subject, _ := args["subject"].(string)
		owner, bound := memberOwner(ctx)
		if bound {
			subject = owner
		}
		if strings.TrimSpace(reason) == "" {
			return mcp.NewToolResultText(`{"error":"reason is required"}`), nil
		}
		item := t.memory.GetItem(id)
		if item == nil || (isPrivateScope(item.Scope) && item.Subject != subject) {
			return mcp.NewToolResultText(`{"error":"not found"}`), nil
		}
		if bound && !isPrivateScope(item.Scope) {
			return mcp.NewToolResultText(errMemberSharedTarget), nil
		}
		var changed []*MemoryItem
		if bound {
			// no cascade: a member's refutation never reaches a cell they do not own
			changed, _ = t.memory.RefuteOnly(ctx, id, reason, stringList(args["evidence"]))
		} else {
			changed, _ = t.memory.Refute(ctx, id, reason, stringList(args["evidence"]))
		}
		t.persist(changed)
		cascaded := make([]string, 0, len(changed))
		for _, c := range changed[min(1, len(changed)):] {
			cascaded = append(cascaded, c.ID)
		}
		t.logger.Info().Str("id", id).Int("cascaded", len(cascaded)).Msg("mcp refute_memory")
		b, _ := json.Marshal(map[string]any{"id": id, "status": "stale", "cascaded": cascaded})
		return mcp.NewToolResultText(string(b)), nil
	})
}

func (t *memoryTools) consolidateMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("consolidate_memory",
		mcp.WithDescription("Find near-duplicate stable_fact, operational_pattern, watch_item and hypothesis cells (public ones, optionally of one subject) and report the clusters: which cell to keep and which restatements it absorbs. Reports only unless apply=true, which retires the restatements (status superseded) and lists them on the keeper's supersedes."),
		mcp.WithString("subject", mcp.Description("Optional subject to restrict the sweep to")),
		mcp.WithBoolean("apply", mcp.Description("Retire the duplicates (default false: report only)")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		subject, _ := args["subject"].(string)
		apply, _ := args["apply"].(bool)
		report, changed := t.memory.ConsolidateMemory(subject, apply)
		t.persist(changed)
		t.logger.Info().Int("groups", len(report.Groups)).Bool("apply", apply).Msg("mcp consolidate_memory")
		b, _ := json.MarshalIndent(report, "", "  ")
		return mcp.NewToolResultText(string(b)), nil
	})
}

func (t *memoryTools) expireMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("expire_memory",
		mcp.WithDescription("Retire a memory item that is out of date: it is kept with status stale and no longer appears in search or lists. Use refute_memory instead when the item is wrong. A private item can only be expired by passing the subject that owns it."),
		mcp.WithString("id", mcp.Description("Memory item ID"), mcp.Required()),
		mcp.WithString("subject", mcp.Description("Required to expire a private item — must match the item's own subject")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		id, _ := args["id"].(string)
		subject, _ := args["subject"].(string)
		owner, bound := memberOwner(ctx)
		if bound {
			subject = owner
		}
		item := t.memory.GetItem(id)
		if item == nil || (isPrivateScope(item.Scope) && item.Subject != subject) {
			return mcp.NewToolResultText(`{"error":"not found"}`), nil
		}
		if bound && !isPrivateScope(item.Scope) {
			return mcp.NewToolResultText(errMemberSharedTarget), nil
		}
		t.persist([]*MemoryItem{t.memory.Expire(id)})
		t.logger.Info().Str("id", id).Msg("mcp expire_memory")
		b, _ := json.Marshal(map[string]any{"id": id, "status": "stale"})
		return mcp.NewToolResultText(string(b)), nil
	})
}

func (t *memoryTools) supersedeMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("supersede_memory",
		mcp.WithDescription("Replace a memory item with a new one: the replacement is written and lists the old id in supersedes, and the old item is retired (status superseded). Use when new evidence invalidates an item. A model-written replacement cannot supersede a human-written item."),
		mcp.WithString("old_id", mcp.Description("ID of the item to supersede"), mcp.Required()),
		mcp.WithString("new_id", mcp.Description("Optional ID for the replacement; generated when omitted")),
		mcp.WithString("kind", mcp.Description("One of: "+fullKindVocabulary), mcp.Required()),
		mcp.WithString("scope", mcp.Description("'public' or 'private'"), mcp.Required()),
		mcp.WithString("title", mcp.Description("Short title"), mcp.Required()),
		mcp.WithString("content", mcp.Description("Content of the replacement, in Markdown"), mcp.Required()),
		mcp.WithString("subject", mcp.Description("Author or subject tag; required for a private replacement, and to supersede a private item")),
		mcp.WithString("confidence", mcp.Description("Confidence level: high, medium, low")),
		mcp.WithArray("tags", mcp.Description("Optional list of string tags")),
		mcp.WithArray("evidence_refs", mcp.Description("Optional ids of the cells or events the replacement was drawn from")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		str := func(k string) string { v, _ := args[k].(string); return v }
		oldID, kind, scope, subject, confidence := str("old_id"), str("kind"), str("scope"), str("subject"), str("confidence")
		owner, bound := memberOwner(ctx)
		if bound {
			if scope == "" {
				scope = scopePrivate
			}
			if scope != scopePrivate {
				return mcp.NewToolResultText(errMembersPrivateOnly), nil
			}
			subject = owner
			if nid := str("new_id"); nid != "" && !ownsPrivate(t.memory.GetItem(nid), owner) {
				return mcp.NewToolResultText(errJSON("not found")), nil
			}
			if nid := str("new_id"); nid == "" && t.memory.CountPrivateOwned(owner) >= memberPrivateLimit {
				return mcp.NewToolResultText(errJSON("private note limit reached")), nil
			}
		}
		if msg := ValidateWrite(kind, confidence); msg != "" {
			return mcp.NewToolResultText(errJSON(msg)), nil
		}
		if scope == scopePrivate && subject == "" {
			return mcp.NewToolResultText(errJSON("subject is required when scope=private")), nil
		}
		old := t.memory.GetItem(oldID)
		if old == nil || (isPrivateScope(old.Scope) && old.Subject != subject) {
			return mcp.NewToolResultText(errJSON("not found")), nil
		}
		if bound && !isPrivateScope(old.Scope) {
			return mcp.NewToolResultText(errMemberSharedTarget), nil
		}
		var opts []UpsertOption
		if ev := stringList(args["evidence_refs"]); ev != nil {
			opts = append(opts, WithEvidenceRefs(ev))
		}
		changed, errMsg := t.memory.Supersede(ctx, oldID, str("new_id"), kind, scope, str("title"), str("content"), subject, confidence, stringList(args["tags"]), opts...)
		if errMsg != "" {
			return mcp.NewToolResultText(errJSON(errMsg)), nil
		}
		t.persist(changed)
		t.logger.Info().Str("old", oldID).Str("new", changed[0].ID).Msg("mcp supersede_memory")
		b, _ := json.Marshal(map[string]any{"id": changed[0].ID, "superseded": oldID, "status": "created"})
		return mcp.NewToolResultText(string(b)), nil
	})
}

func (t *memoryTools) getMemoryContext(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("get_memory_context",
		mcp.WithDescription("Retrieve the cells around an anchor by following their links: starts from the cells that match the anchor, follows ThoughtLink edges with decaying activation, and returns the anchor cells and the activated neighbourhood by relevance. More focused than list_memory when investigating one subject. Only shared (public) cells take part."),
		mcp.WithString("anchor", mcp.Description("A cell ID, a subject, or part of a title to start from"), mcp.Required()),
		mcp.WithNumber("max_depth", mcp.Description("Link hops to follow (default 3, at most 8)")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		anchor, _ := args["anchor"].(string)
		depth := 3
		if d, ok := args["max_depth"].(float64); ok && d > 0 {
			depth = int(d)
		}
		anchors, activated := t.memory.Context(anchor, depth)
		if len(anchors) == 0 {
			b, _ := json.Marshal(map[string]any{"anchor": anchor, "items": []any{}, "message": "no cells matched anchor"})
			return mcp.NewToolResultText(string(b)), nil
		}
		rows, ids, kinds := contextRows(anchors, activated)
		t.memory.PublishHit(ids, "", kinds)
		t.logger.Debug().Str("anchor", anchor).Int("anchors", len(anchors)).Int("activated", len(activated)).Msg("mcp get_memory_context")
		b, _ := json.MarshalIndent(map[string]any{"anchor": anchor, "count": len(rows), "items": rows}, "", "  ")
		return mcp.NewToolResultText(string(b)), nil
	})
}

func (t *memoryTools) deleteMemory(s *server.MCPServer) {
	s.AddTool(mcp.NewTool("delete_memory",
		mcp.WithDescription("Delete a memory item by ID. A private item (scope=private) can only be deleted by passing the subject that owns it — matching the tenant-isolation rule used by list_memory/search_memory/upsert_memory."),
		mcp.WithString("id", mcp.Description("Memory item ID to delete"), mcp.Required()),
		mcp.WithString("subject", mcp.Description("Required to delete a private item — must match the item's own subject")),
	), func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		id, _ := args["id"].(string)
		subject, _ := args["subject"].(string)
		owner, bound := memberOwner(ctx)
		if bound {
			subject = owner
		}
		item := t.memory.GetItem(id)
		if item == nil || (bound && isPrivateScope(item.Scope) && item.Subject != subject) {
			// for a member, another person's cell answers like a missing one
			return mcp.NewToolResultText(`{"error":"not found","id":"` + id + `"}`), nil
		}
		if bound && !isPrivateScope(item.Scope) {
			return mcp.NewToolResultText(errMemberSharedTarget), nil
		}
		// A private item is only deletable by the subject that owns it — the same
		// tenant-isolation rule search_memory/list_memory/upsert_memory apply
		// (ADR-028/037/051). MCP has no implicit caller identity (unlike voice's
		// userHash), so the caller must pass subject explicitly.
		if isPrivateScope(item.Scope) && item.Subject != subject {
			return mcp.NewToolResultText(`{"error":"forbidden","reason":"private item belongs to another subject"}`), nil
		}
		t.memory.Delete(id)
		t.remove(id)
		t.logger.Info().Str("id", id).Msg("mcp delete_memory")
		b, _ := json.Marshal(map[string]any{"status": "deleted", "id": id})
		return mcp.NewToolResultText(string(b)), nil
	})
}
