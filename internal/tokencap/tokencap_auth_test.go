package tokencap

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/triageagent-dev/x-ray/v2/internal/embedclient"
)

// A 401 from /tokenize names the credential variables, as one from
// /v1/embeddings does, and never quotes a key the server echoed.
func TestFit_401NamesTheCredentialsAndRedactsAnEchoedKey(t *testing.T) {
	t.Setenv(embedclient.APIKeyEnv, "sk-test-echoed")
	t.Setenv(embedclient.HeadersEnv, "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "bad key "+r.Header.Get("Authorization"), http.StatusUnauthorized)
	}))
	t.Cleanup(srv.Close)
	client, _, err := embedclient.New(srv.URL, 0)
	if err != nil {
		t.Fatal(err)
	}

	_, _, err = New(srv.URL, client, 4).Fit(context.Background(), strings.Repeat("word ", 20))
	if err == nil {
		t.Fatal("want an error from a 401")
	}
	if strings.Contains(err.Error(), "sk-test-echoed") {
		t.Fatalf("the error quotes the key: %v", err)
	}
	if !strings.Contains(err.Error(), embedclient.HeadersEnv) {
		t.Fatalf("the error does not name the credential variables: %v", err)
	}
}

// A count that cannot be built or fails before any answer does not quote the
// endpoint's userinfo or query.
func TestFit_RequestErrorsHideUserinfoAndQuery(t *testing.T) {
	for _, ep := range []string{"http://tok-user@127.0.0.1:1/v1?api-key=q-secret", "http://user:s3cr3t-pw@host:80x"} {
		_, _, err := New(ep, &http.Client{}, 4).Fit(context.Background(), strings.Repeat("word ", 20))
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
