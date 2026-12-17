package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/triageagent-dev/x-ray/v2/internal/xray"
)

// loadView fills the memory view from files, for a host with no Kubernetes
// system_configuration cell: catFile is a JSON array of UI categories, set on
// cw; itemsFile holds one item per line ({"ID","Kind","Title","Content",
// "Tags"}), each upserted as a public item. Both are read once. A line that is
// not JSON or that the store refuses is counted as rejected, not fatal; an
// unreadable file is an error. An empty name skips its file.
func loadView(ctx context.Context, catFile, itemsFile string, mem *xray.MemoryStore, cw *xray.ConfigWatcher) (loaded, rejected int, err error) {
	if catFile != "" {
		b, err := os.ReadFile(catFile)
		if err != nil {
			return 0, 0, fmt.Errorf("view categories: %w", err)
		}
		var cs []xray.CategoryConfig
		if err := json.Unmarshal(b, &cs); err != nil {
			return 0, 0, fmt.Errorf("view categories %s: %w", catFile, err)
		}
		cw.SetCategories(cs)
	}
	if itemsFile == "" {
		return 0, 0, nil
	}
	f, err := os.Open(itemsFile)
	if err != nil {
		return 0, 0, fmt.Errorf("view items: %w", err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		var it struct {
			ID, Kind, Title, Content string
			Tags                     []string
		}
		if json.Unmarshal(sc.Bytes(), &it) != nil {
			rejected++
			continue
		}
		if _, msg := mem.Upsert(ctx, it.ID, it.Kind, "public", it.Title, it.Content, "", "high", "", nil, it.Tags); msg != "" {
			rejected++
			continue
		}
		loaded++
	}
	if err := sc.Err(); err != nil {
		return loaded, rejected, fmt.Errorf("view items %s: %w", itemsFile, err)
	}
	return loaded, rejected, nil
}
