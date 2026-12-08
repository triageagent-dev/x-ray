package embedder

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/embedclient"
)

// The code-graph embedder (xray graph snapshot, serve, search and the maps of
// xray serve) sends EMBEDDING_API_KEY like the memory embedder does, to
// /v1/embeddings and to /tokenize for the token window.
func TestEmbedder_SendsAPIKey(t *testing.T) {
	t.Setenv(embedclient.APIKeyEnv, "sk-test")
	t.Setenv(embedclient.HeadersEnv, "")
	var tokenized atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sk-test" {
			http.Error(w, `{"error":{"message":"Authentication Error, No api key passed in."}}`, http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/tokenize" {
			tokenized.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]any{"tokens": make([]int, 10)})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"embedding": []float32{1, 0}}}})
	}))
	t.Cleanup(srv.Close)

	e, err := NewEmbedder(context.Background(), srv.URL, "test-model", 0, 0, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	e.SetMaxInputTokens(8) // the query below is longer than 8 bytes, so it is counted at /tokenize first
	if _, err := e.EmbedQuery(context.Background(), "where is the auth middleware"); err != nil {
		t.Fatalf("EmbedQuery with EMBEDDING_API_KEY set: %v", err)
	}
	if !tokenized.Load() {
		t.Fatal("the query was not counted at /tokenize")
	}
}

// Some gateways answer 200 with an error object; its message is masked too.
func TestEmbedder_ErrorObjectIn200IsRedacted(t *testing.T) {
	t.Setenv(embedclient.APIKeyEnv, "sk-test-200")
	t.Setenv(embedclient.HeadersEnv, "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"error":{"message":"bad key ` + r.Header.Get("Authorization") + `"}}`))
	}))
	t.Cleanup(srv.Close)

	e, err := NewEmbedder(context.Background(), srv.URL, "test-model", 0, 0, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.EmbedQuery(context.Background(), "x")
	if err == nil {
		t.Fatal("want an error for a 200 with an error object")
	}
	if strings.Contains(err.Error(), "sk-test-200") {
		t.Fatalf("the error carries the key: %v", err)
	}
}

// A request that cannot be built or fails before any answer does not quote the
// endpoint's userinfo or query.
func TestEmbedder_RequestErrorsHideUserinfoAndQuery(t *testing.T) {
	t.Setenv(embedclient.APIKeyEnv, "")
	t.Setenv(embedclient.HeadersEnv, "")
	for _, ep := range []string{"http://tok-user@127.0.0.1:1/v1?api-key=q-secret", "http://user:s3cr3t-pw@host:80x"} {
		e, err := NewEmbedder(context.Background(), ep, "test-model", 0, 0, zerolog.Nop())
		if err != nil {
			t.Fatal(err)
		}
		_, err = e.EmbedQuery(context.Background(), "x")
		if err == nil {
			t.Fatalf("%s: want an error", ep)
		}
		for _, v := range []string{"tok-user", "q-secret", "s3cr3t-pw"} {
			if strings.Contains(err.Error(), v) {
				t.Fatalf("the error carries %s: %v", v, err)
			}
		}
	}
}
