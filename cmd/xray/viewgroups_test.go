package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/xray"
)

// linksFile makes a memory-links.db with cairn's tables at root and returns a
// function that links a knowledge id to a project in one committed row.
func linksFile(t *testing.T, root string) func(id, project string) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(root, "memory-links.db")+"?_pragma=busy_timeout(5000)") // this file is in rollback mode (cairn's is WAL): wait out a reader
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	_, err = db.Exec(`CREATE TABLE row (number INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL);
		CREATE TABLE mark (row INTEGER NOT NULL, ord INTEGER NOT NULL, kind TEXT NOT NULL, value TEXT NOT NULL)`)
	require.NoError(t, err)
	return func(id, project string) {
		res, err := db.Exec(`INSERT INTO row (at) VALUES ('now')`)
		require.NoError(t, err)
		n, _ := res.LastInsertId()
		_, err = db.Exec(`INSERT INTO mark VALUES (?, 0, 'knowledge', ?), (?, 1, 'project', ?)`, n, id, n, project)
		require.NoError(t, err)
	}
}

func journalFile(t *testing.T, root, project string, events ...string) {
	t.Helper()
	dir := filepath.Join(root, "projects", project)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	db, err := sql.Open("sqlite", "file:"+filepath.Join(dir, "journal.db"))
	require.NoError(t, err)
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE events (id TEXT, project TEXT)`)
	require.NoError(t, err)
	for _, e := range events {
		_, err = db.Exec(`INSERT INTO events VALUES (?, ?)`, e, project)
		require.NoError(t, err)
	}
}

// cell is a knowledge cell with one evidence ref of kind and ref.
func cell(id, kind, ref string) mcell.MemoryCell {
	c := mcell.MemoryCell{}
	c.Name = id
	c.Spec.ID = id
	c.Spec.Kind = "note"
	c.Spec.Scope = "public"
	c.Spec.Status = "active"
	c.Spec.Title = id
	c.Spec.Content = "content of " + id
	c.Spec.EvidenceRefs = []string{fmt.Sprintf(`{"of":%q,"kind":%q,"ref":%q}`, id, kind, ref)}
	return c
}

func cellsFile(t *testing.T, path string, cells ...mcell.MemoryCell) *xray.SQLiteCells {
	t.Helper()
	w, err := xray.OpenSQLiteCells(path)
	require.NoError(t, err)
	t.Cleanup(func() { w.Close() })
	require.NoError(t, w.Apply(context.Background(), cells, nil))
	return w
}

func tagOf(mem *xray.MemoryStore, id string) []string {
	if it := mem.GetItem(id); it != nil {
		return it.Tags
	}
	return nil
}

func TestViewGroupsPutCellsInTheirProjectLive(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	link := linksFile(t, root)
	journalFile(t, root, "polygon", "ev-p")

	// Human: 40 linked to cairn, 40 by journal to polygon, 2 linked to a small project.
	var human []mcell.MemoryCell
	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("h-c%d", i)
		link(id, "cairn")
		human = append(human, cell(id, "journal", "ev-none"))
		human = append(human, cell(fmt.Sprintf("h-p%d", i), "journal", "ev-p"))
	}
	link("h-s0", "arduino")
	link("h-s1", "unknown") // "unknown" is no project: falls back, finds nothing
	human = append(human, cell("h-s0", "journal", "ev-none"), cell("h-s1", "journal", "ev-none"))
	// Agent: 40 by the Claude project directory of an expedition; one stale.
	var agent []mcell.MemoryCell
	for i := 0; i < 40; i++ {
		agent = append(agent, cell(fmt.Sprintf("a-e%d", i), "doc", "/x/.claude/projects/-home-u--cairn-expeditions-cairn-camp/memory/m.md"))
	}
	stale := cell("a-stale", "doc", "/x")
	stale.Spec.Status = "stale"
	agent = append(agent, stale)

	humanPath := filepath.Join(root, "knowledge.human.db")
	agentPath := filepath.Join(root, "knowledge.db")
	cellsFile(t, humanPath, human...)
	aw := cellsFile(t, agentPath, agent...)

	args := []viewStoreArg{parseViewStore("human=" + humanPath), parseViewStore("agent=" + agentPath)}
	g, err := openViewGroups(ctx, root, args)
	require.NoError(t, err)
	defer g.Close()

	var labels []string
	for _, c := range g.Categories() {
		labels = append(labels, c.Label+" "+c.Tag)
	}
	assert.Equal(t, []string{
		"Слово владельца · cairn own:cairn",
		"Слово владельца · polygon own:polygon",
		"Слово владельца · прочее own:прочее",
		"Заметки агентов · cairn-camp agent:cairn-camp",
	}, labels)

	mem := xray.NewMemoryStore()
	mem.SetWriteDedup(false)
	var stores []*xray.ViewStore
	for _, a := range args {
		vs, _, err := xray.OpenViewStore(ctx, a.path, mem, g.Shape(a.layer))
		require.NoError(t, err)
		defer vs.Close()
		stores = append(stores, vs)
	}
	assert.Equal(t, []string{"own:cairn"}, tagOf(mem, "h-c0"))
	assert.Equal(t, []string{"own:polygon"}, tagOf(mem, "h-p0"))
	assert.Equal(t, []string{"own:прочее"}, tagOf(mem, "h-s0"))
	assert.Equal(t, []string{"own:прочее"}, tagOf(mem, "h-s1"))
	assert.Equal(t, "stable_fact", mem.GetItem("h-c0").Kind)
	assert.Equal(t, []string{"agent:cairn-camp"}, tagOf(mem, "a-e0"))
	assert.Nil(t, mem.GetItem("a-stale"), "a cell that is not active is hidden")

	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, vs := range stores {
		go vs.Watch(watchCtx, 20*time.Millisecond, nil)
	}
	go g.Watch(watchCtx, 20*time.Millisecond, stores, func(int, error) {})

	// A new agent cell whose link mark comes after it: first in its directory's
	// group, then moved to the project the mark names.
	require.NoError(t, aw.Apply(ctx, []mcell.MemoryCell{cell("a-new", "doc", "/x/.claude/projects/-home-u--cairn-expeditions-cairn-camp/m.md")}, nil))
	require.Eventually(t, func() bool { return len(tagOf(mem, "a-new")) == 1 && tagOf(mem, "a-new")[0] == "agent:cairn-camp" },
		3*time.Second, 10*time.Millisecond, "a new cell joins its group without a restart")
	link("a-new", "cairn2") // cairn2 has no agent group at start: "прочее"
	require.Eventually(t, func() bool { return len(tagOf(mem, "a-new")) == 1 && tagOf(mem, "a-new")[0] == "agent:прочее" },
		3*time.Second, 10*time.Millisecond, "a later link mark moves the cell")
	assert.Equal(t, []string{"agent:cairn-camp"}, tagOf(mem, "a-e0"), "cells whose mark did not change stay")
}
