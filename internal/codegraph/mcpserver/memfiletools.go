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

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"

	"github.com/triageagent-dev/x-ray/v2/internal/memfiles"
)

func memoryFilesRememberDesc(d Deps) string {
	files := ""
	if d.MemoryFiles != nil && d.MemoryFiles.Sink != nil {
		files = " The memory is also written as a Markdown file, with its line in MEMORY.md, where this server runs next to the agent."
	}
	return fmt.Sprintf("Save one memory in the shared memory map %q: a fact, preference, decision or piece of project context that a later session should have. A memory has a project (Claude Code's project directory name, for example -Users-name-code-repo) and a name; saving the same project and name again replaces it, so keep one memory per topic and update it. Memories do not expire. Write text so that it makes sense out of context. Use type feedback for guidance the user gave, user for who they are, project for ongoing work, reference for where something lives.%s Read memories back with recall.", d.MemoryMap, files)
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
		mcp.WithString("project", mcp.Description("The project the memory belongs to: Claude Code's project directory name, e.g. -Users-name-code-repo"), mcp.Required()),
		mcp.WithString("name", mcp.Description("A short file-style name, letters digits . _ - only, e.g. no-co-authored-by. The same project and name replaces the memory."), mcp.Required()),
		mcp.WithString("text", mcp.Description("The memory itself, in Markdown"), mcp.Required()),
		mcp.WithString("description", mcp.Description("One line saying what the memory is for; it becomes the hook in MEMORY.md"), mcp.Required()),
		mcp.WithString("type", mcp.Description("user, feedback, project or reference (default project)")),
		mcp.WithString("title", mcp.Description("The link text in MEMORY.md; the name when empty")),
	), logged(d, "remember", func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		out, err := rememberFile(ctx, d, req.GetArguments())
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
		mcp.WithDescription(fmt.Sprintf("Remove one memory from the shared memory map %q by its project and name, and its Markdown file and MEMORY.md line where this server writes them. Use it for a memory that is wrong or that the user asked you to drop.", d.MemoryMap)),
		mcp.WithString("project", mcp.Description("The memory's project"), mcp.Required()),
		mcp.WithString("name", mcp.Description("The memory's name"), mcp.Required()),
	), logged(d, "forget", func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		out, err := forgetFile(ctx, d, req.GetArguments())
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		return jsonResult(out)
	}))
}

func rememberFile(ctx context.Context, d Deps, args map[string]any) (map[string]any, error) {
	project, name := strings.TrimSpace(argStr(args, "project")), strings.TrimSpace(argStr(args, "name"))
	if err := memfiles.ValidateName("project", project); err != nil {
		return nil, err
	}
	if err := memfiles.ValidateName("name", name); err != nil {
		return nil, err
	}
	text := strings.TrimSpace(argStr(args, "text"))
	if text == "" {
		return nil, fmt.Errorf("text is required")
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
