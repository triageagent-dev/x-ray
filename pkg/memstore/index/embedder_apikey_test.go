package index

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/triageagent-dev/x-ray/v2/internal/embedclient"
)

// A gateway that checks keys (LiteLLM, vLLM or llama.cpp --api-key) answers
// 401 to a request without one: EMBEDDING_API_KEY must reach both routes the
// gateway embedder calls.
func TestEmbedder_GatewaySendsAPIKeyToEmbeddingsAndTokenize(t *testing.T) {
	t.Setenv(embedclient.APIKeyEnv, "sk-test")
	t.Setenv(embedclient.HeadersEnv, "")
	var mu sync.Mutex
	auth := map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auth[r.URL.Path] = r.Header.Get("Authorization")
		mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer sk-test" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"Authentication Error, No api key passed in."}}`))
			return
		}
		if r.URL.Path == "/tokenize" {
			_ = json.NewEncoder(w).Encode(map[string]any{"tokens": make([]int, 10)})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"embedding": []float32{1, 0, 0, 0}}}})
	}))
	t.Cleanup(srv.Close)

	e, err := NewEmbedder(context.Background(), srv.URL, "test-model", "", "", 0, 0, zerolog.Nop())
	require.NoError(t, err)
	e.SetMaxInputTokens(8) // the input below is longer than 8 bytes, so it is counted at /tokenize first

	vec, err := e.EmbedDocument(context.Background(), "a cell long enough to be counted")
	require.NoError(t, err)
	assert.Len(t, vec, 4)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, "Bearer sk-test", auth["/v1/embeddings"])
	assert.Equal(t, "Bearer sk-test", auth["/tokenize"])
}

// A gateway that echoes the received key in its 401 body must not put the key
// into the error (errors reach the logs); the error says what to check.
func TestEmbedder_ErrorRedactsAnEchoedKey(t *testing.T) {
	t.Setenv(embedclient.APIKeyEnv, "sk-test-echoed")
	t.Setenv(embedclient.HeadersEnv, "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"Invalid proxy server token passed. Received ` + r.Header.Get("Authorization") + `"}}`))
	}))
	t.Cleanup(srv.Close)

	e, err := NewEmbedder(context.Background(), srv.URL, "test-model", "", "", 0, 0, zerolog.Nop())
	require.NoError(t, err)
	_, err = e.EmbedDocument(context.Background(), "x")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "sk-test-echoed")
	assert.Contains(t, err.Error(), "check "+embedclient.APIKeyEnv)
}

// Some gateways answer 200 with an error object; its message is masked too.
func TestEmbedder_ErrorObjectIn200IsRedacted(t *testing.T) {
	t.Setenv(embedclient.APIKeyEnv, "sk-test-200")
	t.Setenv(embedclient.HeadersEnv, "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"error":{"message":"bad key ` + r.Header.Get("Authorization") + `"}}`))
	}))
	t.Cleanup(srv.Close)

	e, err := NewEmbedder(context.Background(), srv.URL, "test-model", "", "", 0, 0, zerolog.Nop())
	require.NoError(t, err)
	_, err = e.EmbedDocument(context.Background(), "x")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "sk-test-200")
}

// A request that fails before any answer does not quote the endpoint's
// userinfo or query.
func TestEmbedder_TransportErrorHidesUserinfoAndQuery(t *testing.T) {
	t.Setenv(embedclient.APIKeyEnv, "")
	t.Setenv(embedclient.HeadersEnv, "")
	for _, ep := range []string{"http://tok-user@127.0.0.1:1/v1?api-key=q-secret", "http://user:s3cr3t-pw@host:80x"} {
		e, err := NewEmbedder(context.Background(), ep, "test-model", "", "", 0, 0, zerolog.Nop())
		require.NoError(t, err)
		_, err = e.EmbedDocument(context.Background(), "x")
		require.Error(t, err)
		for _, v := range []string{"tok-user", "q-secret", "s3cr3t-pw"} {
			assert.NotContains(t, err.Error(), v)
		}
	}
}
