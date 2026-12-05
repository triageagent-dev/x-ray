package main

// Keeps a tenant's memory map and Claude Code's memory directory level
// (ADR-070). The map is the store and the flush writes the files; this is the
// other direction: a memory file that is not in the map yet, or that someone
// edited, is read into it. It runs once at start (the import of the memories
// that existed before) and then on a timer, so a file Claude Code writes
// itself, or an edit in an editor, reaches the map without a restart.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/mcpserver"
	"github.com/triageagent-dev/x-ray/v2/internal/memfiles"
)

type memorySync struct {
	reg    *engine.Registry
	tenant string
	dir    string
	sink   *memfiles.Writer
	logger zerolog.Logger
	// warned holds the paths already reported as skipped, so each is logged once.
	warned map[string]bool
	// alive reports whether the tenant still exists. A scan in flight when the
	// tenant is deleted must not recreate its memory map (audit T14). nil = always.
	alive func() bool
}

func (m *memorySync) gone() bool { return m.alive != nil && !m.alive() }

type syncCounts struct{ added, updated, rewritten, skipped int }

func (c syncCounts) any() bool { return c.added+c.updated+c.rewritten > 0 }

// scan makes the map hold every memory file under dir. A file with no
// memory in the map is added. A file whose text changed since the map last saw
// it replaces the map's copy when the file is newer, and is rewritten from the
// map when the map is newer (the newest wins). A memory with no file is left
// alone: removing a file does not forget a memory.
func (m *memorySync) scan(ctx context.Context) (syncCounts, error) {
	var c syncCounts
	label := engine.TenantMapLabel(m.tenant)

	type known struct {
		hash, at, text, typ, desc string
	}
	have := map[string]known{}
	if res, err := m.reg.ResolveMap(ctx, label); err == nil && res.Graph != nil {
		for _, n := range res.Graph.Nodes() {
			if n.Kind != "Memory" {
				continue
			}
			p, name := n.Attrs["project"], n.Attrs["name"]
			if p == "" || name == "" {
				continue
			}
			have[p+"/"+name] = known{hash: n.Attrs["file_hash"], at: n.Attrs["at"], text: n.Content, typ: n.Attrs["type"], desc: n.Attrs["description"]}
		}
	}

	files, err := filepath.Glob(filepath.Join(m.dir, "*", "memory", "*.md"))
	if err != nil {
		return c, err
	}
	for _, path := range files {
		if ctx.Err() != nil {
			break // cancelled: still run the deleted-tenant cleanup below
		}
		base := filepath.Base(path)
		if base == "MEMORY.md" || memfiles.IsIndexName(strings.TrimSuffix(base, ".md")) {
			continue // the index, in whatever case the file system gives it
		}
		project := filepath.Base(filepath.Dir(filepath.Dir(path)))
		name := strings.TrimSuffix(base, ".md")
		if memfiles.ValidateName("project", project) != nil || memfiles.ValidateName("name", name) != nil {
			c.skipped++
			continue
		}
		if err := memfiles.NoLinks(m.dir, project, "memory", base); err != nil {
			m.skip(path, "a symbolic link: memory files are not read through links", err)
			c.skipped++
			continue
		}
		if st, err := os.Lstat(path); err == nil && st.Size() > mcpserver.MaxNoteBytes {
			m.skip(path, fmt.Sprintf("larger than %d bytes, the cap on one memory", mcpserver.MaxNoteBytes), nil)
			c.skipped++
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			c.skipped++
			continue
		}
		text := string(raw)
		hash := memfiles.Hash(text)
		key := project + "/" + name
		k, ok := have[key]
		if ok && k.hash == hash {
			continue
		}
		if ok {
			st, serr := os.Stat(path)
			at, perr := time.Parse(time.RFC3339, k.at)
			if serr == nil && perr == nil && !st.ModTime().After(at) {
				// The map's copy is the newer one: put it back in the file.
				if m.sink != nil {
					if err := m.sink.Write(memfiles.File{Project: project, Name: name, Type: k.typ, Description: k.desc, Body: k.text}); err != nil {
						m.logger.Warn().Err(err).Str("memory", key).Msg("memory sync: rewriting a file from the map failed")
						continue
					}
					c.rewritten++
				}
				continue
			}
		}
		f := memfiles.Parse(text, name)
		typ := f.Type
		if memfiles.ValidateType(typ) != nil {
			typ = "reference"
		}
		if f.Body == "" {
			c.skipped++
			continue
		}
		if m.gone() {
			break
		}
		_, err = m.reg.Remember(ctx, label, engine.Note{
			Text: f.Body,
			Key:  key,
			TTL:  mcpserver.TTLNever,
			Attrs: map[string]string{
				"project": project, "name": name, "type": typ, "description": f.Description,
				"file_hash": hash, "source": "file",
			},
		})
		if err != nil {
			m.logger.Warn().Err(err).Str("memory", key).Msg("memory sync: reading a file into the map failed")
			c.skipped++
			continue
		}
		if ok {
			c.updated++
		} else {
			c.added++
		}
	}
	if m.gone() {
		// Deleted while this scan ran: whatever it wrote goes with the tenant.
		// Deleting the tenant also cancels ctx, so the cleanup runs on a
		// context of its own, or the store would refuse it and the rows return
		// on the next start.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := m.reg.RemoveNotesMap(cctx, label); err != nil {
			return c, err
		}
		return syncCounts{}, nil
	}
	return c, ctx.Err()
}

// run scans once and then every interval (0 = once only) until ctx is done.
func (m *memorySync) run(ctx context.Context, interval time.Duration) {
	first := true
	for {
		started := time.Now()
		c, err := m.scan(ctx)
		switch {
		case err != nil && ctx.Err() == nil:
			m.logger.Warn().Err(err).Str("tenant", m.tenant).Msg("memory sync failed")
		case first:
			m.logger.Info().Str("tenant", m.tenant).Str("dir", m.dir).Int("added", c.added).Int("updated", c.updated).Int("skipped", c.skipped).
				Dur("took", time.Since(started)).Msg("memory files read into the map")
		case c.any():
			m.logger.Info().Str("tenant", m.tenant).Int("added", c.added).Int("updated", c.updated).Int("rewritten", c.rewritten).Msg("memory sync")
		}
		first = false
		if interval <= 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

// skip logs a file the scan leaves out, once per path.
func (m *memorySync) skip(path, why string, err error) {
	if m.warned == nil {
		m.warned = map[string]bool{}
	}
	if m.warned[path] {
		return
	}
	m.warned[path] = true
	m.logger.Warn().Err(err).Str("tenant", m.tenant).Str("file", path).Msg("memory sync: file skipped, " + why)
}
