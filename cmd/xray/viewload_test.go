package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/triageagent-dev/x-ray/v2/internal/xray"
)

func TestLoadViewSetsCategoriesAndUpsertsItems(t *testing.T) {
	dir := t.TempDir()
	cats := filepath.Join(dir, "categories.json")
	items := filepath.Join(dir, "items.jsonl")
	writeFile(t, cats, `[{"id":"facts","label":"Facts","color":"#123456","kind":"stable_fact"}]`)
	writeFile(t, items, `{"ID":"a1","Kind":"stable_fact","Title":"first","Content":"one","Tags":["project"]}
not json
{"ID":"a2","Kind":"note","Title":"second","Content":"two"}
`)
	mem := xray.NewMemoryStore()
	cw := xray.NewConfigWatcher(mem)

	loaded, rejected, err := loadView(context.Background(), cats, items, mem, cw)
	if err != nil {
		t.Fatalf("loadView: %v", err)
	}
	if loaded != 2 || rejected != 1 {
		t.Fatalf("loaded, rejected = %d, %d; want 2, 1", loaded, rejected)
	}
	if got := cw.Get().Categories; len(got) != 1 || got[0].ID != "facts" || got[0].Kind != "stable_fact" {
		t.Fatalf("categories = %+v", got)
	}
	it := mem.GetItem("a1")
	if it == nil || it.Title != "first" || it.Scope != "public" {
		t.Fatalf("item a1 = %+v", it)
	}
	if mem.GetItem("a2") == nil {
		t.Fatal("item a2 missing")
	}
}

func TestLoadViewMissingFileIsAnError(t *testing.T) {
	mem := xray.NewMemoryStore()
	_, _, err := loadView(context.Background(), "", filepath.Join(t.TempDir(), "absent.jsonl"), mem, xray.NewConfigWatcher(mem))
	if err == nil {
		t.Fatal("want an error for a missing items file")
	}
}

func TestLoadViewBadCategoriesIsAnError(t *testing.T) {
	cats := filepath.Join(t.TempDir(), "categories.json")
	writeFile(t, cats, `{not an array`)
	mem := xray.NewMemoryStore()
	if _, _, err := loadView(context.Background(), cats, "", mem, xray.NewConfigWatcher(mem)); err == nil {
		t.Fatal("want an error for malformed categories")
	}
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}
