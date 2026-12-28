package embedder

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// An embedder works through its requests one after another. While a map is embedded a
// search waits for the text in hand at most, and the map is still finished.
func TestBackground_ASearchDoesNotWaitForAMap(t *testing.T) {
	var one sync.Mutex
	var served atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		one.Lock()
		defer one.Unlock()
		time.Sleep(5 * time.Millisecond)
		served.Add(1)
		fmt.Fprint(w, `{"data":[{"index":0,"embedding":[1,0]}]}`)
	}))
	defer srv.Close()
	e, err := NewEmbedder(context.Background(), srv.URL, "m", 0, 0, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	texts := make([]string, 200)
	for i := range texts {
		texts[i] = fmt.Sprint("text ", i)
	}
	done := make(chan error, 1)
	go func() {
		_, err := e.EmbedBatch(Background(context.Background()), texts)
		done <- err
	}()
	for served.Load() < 5 {
		time.Sleep(time.Millisecond)
	}
	for i := range 10 {
		before := served.Load()
		if _, err := e.EmbedQuery(context.Background(), fmt.Sprint("search ", i)); err != nil {
			t.Fatal(err)
		}
		if n := served.Load() - before - 1; n > 2 {
			t.Fatalf("search %d waited for %d texts of the map", i, n)
		}
	}
	if err := <-done; err != nil || served.Load() != 210 {
		t.Fatalf("%v, %d served", err, served.Load())
	}
}
