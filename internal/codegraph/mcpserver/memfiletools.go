package mcpserver

// remember and forget for a memory-files map (ADR-070): what Claude Code, or
// any agent sharing a tenant's memory, saves as a named memory. The map is the
// store; when the server has a flush directory the Markdown file is written
// after the map has the memory, and a failed write is reported without
// failing the save.

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"

	"github.com/triageagent-dev/x-ray/v2/internal/memfiles"
)

func memoryFilesRememberDesc(d Deps) string {
	files := ""
	if d.MemoryFiles != nil && d.MemoryFiles.Sink != nil {
		files = " A memory is also written as a Markdown file, with its line in MEMORY.md, where this server runs next to the agent."
	}
	return fmt.Sprintf("Save to the shared memory map %q, in one of two forms. A MEMORY (give project and name): a fact, preference, decision or piece of project context that a later session should have; the project is Claude Code's project directory name (for example -Users-name-code-repo), saving the same project and name again replaces it, so keep one memory per topic and update it, and it does not expire. Use type feedback for guidance the user gave, user for who they are, project for ongoing work, reference for where something lives, and give a one-line description.%s A NOTE (give neither project nor name): a free note that expires, as on the plain endpoint; it takes title, attrs (key=value,key=value; about=<handle> ties it to a record) and ttl (7d by default, or 30d, 24h, never), and forget removes it by the qn this call returns. Write text so that it makes sense out of context. Read both back with recall.", d.MemoryMap, files)
}

func registerMemoryFileTools(s *server.MCPServer, d Deps) {
	s.AddTool(mcp.NewTool("remember",
		mcp.WithToolAnnotation(mcp.ToolAnnotation{
			ReadOnlyHint:    boolPtr(false),
			DestructiveHint: boolPtr(false),
			IdempotentHint:  boolPtr(true),
			OpenWorldHint:   boolPtr(false),
		}),
		mcp.WithDescription(memoryFilesRememberDesc(d)),
		mcp.WithString("text", mcp.Description("The memory or note itself, in Markdown"), mcp.Required()),
		mcp.WithString("project", mcp.Description("A memory: the project it belongs to, Claude Code's project directory name, e.g. -Users-name-code-repo. Omit with name for a free note.")),
		mcp.WithString("name", mcp.Description("A memory: a short file-style name, letters digits . _ - only, e.g. no-co-authored-by. The same project and name replaces the memory.")),
		mcp.WithString("description", mcp.Description("A memory: one line saying what it is for; it becomes the hook in MEMORY.md (required for a memory)")),
		mcp.WithString("type", mcp.Description("A memory: user, feedback, project or reference (default project)")),
		mcp.WithString("title", mcp.Description("The link text in MEMORY.md for a memory; the short name of a note")),
		mcp.WithString("attrs", mcp.Description("A note: facets as key=value,key=value; about=<handle> ties it to a record")),
		mcp.WithString("ttl", mcp.Description("A note: how long it lives, 7d by default, or 30d, 24h, 90m, never")),
	), logged(d, "remember", func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		var out map[string]any
		var err error
		switch noteOrMemory(args) {
		case "note":
			var attrs map[string]string
			var ttl time.Duration
			if attrs, err = parseAttrs(argStr(args, "attrs")); err == nil {
				if ttl, err = ParseTTL(argStr(args, "ttl")); err == nil {
					out, err = remember(ctx, d, argStr(args, "text"), argStr(args, "title"), attrs, ttl)
				}
			}
		case "memory":
			out, err = rememberFile(ctx, d, args)
		default:
			err = fmt.Errorf("give both project and name to save a memory, or neither to save a free note")
		}
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		return jsonResult(out)
	}))

	s.AddTool(mcp.NewTool("forget",
		mcp.WithToolAnnotation(mcp.ToolAnnotation{
			ReadOnlyHint:    boolPtr(false),
			DestructiveHint: boolPtr(true),
			IdempotentHint:  boolPtr(true),
			OpenWorldHint:   boolPtr(false),
		}),
		mcp.WithDescription(fmt.Sprintf("Remove one memory from the shared memory map %q by its project and name (and its Markdown file and MEMORY.md line where this server writes them), or one free note by its qn. Use it for something that is wrong or that the user asked you to drop.", d.MemoryMap)),
		mcp.WithString("project", mcp.Description("A memory's project")),
		mcp.WithString("name", mcp.Description("A memory's name")),
		mcp.WithString("qn", mcp.Description("A free note's qualified name, as remember returned it")),
	), logged(d, "forget", func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args := req.GetArguments()
		var out map[string]any
		var err error
		if argStr(args, "project") == "" && argStr(args, "name") == "" && argStr(args, "qn") != "" {
			out, err = forget(ctx, d, argStr(args, "qn"))
		} else {
			out, err = forgetFile(ctx, d, args)
		}
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		return jsonResult(out)
	}))
}

// noteOrMemory says which form a remember call is: a memory has a project and a
// name, a note has neither; one without the other is neither.
func noteOrMemory(args map[string]any) string {
	p, n := strings.TrimSpace(argStr(args, "project")), strings.TrimSpace(argStr(args, "name"))
	switch {
	case p == "" && n == "":
		return "note"
	case p != "" && n != "":
		return "memory"
	}
	return ""
}

func rememberFile(ctx context.Context, d Deps, args map[string]any) (map[string]any, error) {
	project, name := strings.TrimSpace(argStr(args, "project")), strings.TrimSpace(argStr(args, "name"))
	if err := memfiles.ValidateName("project", project); err != nil {
		return nil, err
	}
	if err := memfiles.ValidateName("name", name); err != nil {
		return nil, err
	}
	if memfiles.IsIndexName(name) {
		return nil, fmt.Errorf("name %q is reserved: MEMORY.md is the index", name)
	}
	text := strings.TrimSpace(argStr(args, "text"))
	if text == "" {
		return nil, fmt.Errorf("text is required")
	}
	if len(text) > MaxNoteBytes {
		return nil, fmt.Errorf("text is %d bytes; a memory holds at most %d", len(text), MaxNoteBytes)
	}
	desc := strings.TrimSpace(argStr(args, "description"))
	if desc == "" {
		return nil, fmt.Errorf("description is required: one line saying what the memory is for")
	}
	typ := strings.TrimSpace(argStr(args, "type"))
	if typ == "" {
		typ = "project"
	}
	if err := memfiles.ValidateType(typ); err != nil {
		return nil, err
	}
	title := strings.TrimSpace(argStr(args, "title"))
	file := memfiles.File{Project: project, Name: name, Type: typ, Description: desc, Title: title, Body: text}

	r, err := d.Memory.Remember(ctx, d.MemoryMap, Note{
		Text:  text,
		Title: title,
		Key:   project + "/" + name,
		TTL:   TTLNever,
		// file_hash is the hash of the file this memory is written as, so a later
		// scan of the memory directory can tell a file someone edited from one X-Ray
		// wrote itself.
		Attrs: map[string]string{"project": project, "name": name, "type": typ, "description": desc, "file_hash": memfiles.Hash(memfiles.Render(file))},
	})
	if err != nil {
		return nil, err
	}
	out := rememberResult(r)
	if d.MemoryFiles.Sink != nil {
		if err := d.MemoryFiles.Sink.Write(file); err != nil {
			d.Logger.Warn().Err(err).Str("project", project).Str("name", name).Msg("memory file not written; the map has the memory")
			out["file_error"] = err.Error()
		} else {
			out["file"] = true
		}
	}
	return out, nil
}

func forgetFile(ctx context.Context, d Deps, args map[string]any) (map[string]any, error) {
	project, name := strings.TrimSpace(argStr(args, "project")), strings.TrimSpace(argStr(args, "name"))
	if err := memfiles.ValidateName("project", project); err != nil {
		return nil, err
	}
	if err := memfiles.ValidateName("name", name); err != nil {
		return nil, err
	}
	f, err := d.Memory.ForgetKey(ctx, d.MemoryMap, project+"/"+name)
	if err != nil {
		return nil, err
	}
	out := forgetResult(f)
	if d.MemoryFiles.Sink != nil {
		if err := d.MemoryFiles.Sink.Remove(project, name); err != nil {
			d.Logger.Warn().Err(err).Str("project", project).Str("name", name).Msg("memory file not removed; the map no longer has the memory")
			out["file_error"] = err.Error()
		}
	}
	return out, nil
}
