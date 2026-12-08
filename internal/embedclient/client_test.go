package embedclient

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recorder records the headers of the last request it got.
func recorder(t *testing.T, got *http.Header, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*got = r.Header.Clone()
		if h != nil {
			h(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func newClient(t *testing.T, endpoint string) (*http.Client, []string) {
	t.Helper()
	c, names, err := New(endpoint, 5*time.Second)
	require.NoError(t, err)
	return c, names
}

func post(t *testing.T, c *http.Client, url string) {
	t.Helper()
	resp, err := c.Post(url, "application/json", nil)
	require.NoError(t, err)
	resp.Body.Close()
}

func TestNew_NothingSetSendsNoCredentials(t *testing.T) {
	t.Setenv(APIKeyEnv, "")
	t.Setenv(HeadersEnv, "")
	var got http.Header
	srv := recorder(t, &got, nil)

	c, names := newClient(t, srv.URL)
	post(t, c, srv.URL+"/v1/embeddings")
	assert.Empty(t, got.Get("Authorization"))
	assert.Empty(t, names)
}

func TestNew_KeySendsBearerToTheEndpoint(t *testing.T) {
	t.Setenv(APIKeyEnv, " sk-test \n")
	t.Setenv(HeadersEnv, "")
	var got http.Header
	srv := recorder(t, &got, nil)

	c, names := newClient(t, srv.URL+"/")
	assert.Equal(t, []string{"Authorization"}, names)
	for _, path := range []string{"/v1/embeddings", "/tokenize"} {
		post(t, c, srv.URL+path)
		assert.Equal(t, "Bearer sk-test", got.Get("Authorization"), path)
	}
}

// A LiteLLM behind a proxy that consumes Authorization reads its key from
// x-litellm-api-key; values are percent-decoded as in OTEL_EXPORTER_OTLP_HEADERS.
func TestNew_HeadersSendsEachHeader(t *testing.T) {
	t.Setenv(APIKeyEnv, "")
	t.Setenv(HeadersEnv, " x-litellm-api-key = sk-test , X-Tenant=a%2Cb%3Dc ,")
	var got http.Header
	srv := recorder(t, &got, nil)

	c, names := newClient(t, srv.URL)
	assert.Equal(t, []string{"X-Litellm-Api-Key", "X-Tenant"}, names)
	post(t, c, srv.URL+"/v1/embeddings")
	assert.Equal(t, "sk-test", got.Get("x-litellm-api-key"))
	assert.Equal(t, "a,b=c", got.Get("X-Tenant"))
	assert.Empty(t, got.Get("Authorization"))
}

func TestNew_KeyAndHeadersTogether(t *testing.T) {
	t.Setenv(APIKeyEnv, "sk-test")
	t.Setenv(HeadersEnv, "x-org=team-a")
	var got http.Header
	srv := recorder(t, &got, nil)

	c, _ := newClient(t, srv.URL)
	post(t, c, srv.URL+"/v1/embeddings")
	assert.Equal(t, "Bearer sk-test", got.Get("Authorization"))
	assert.Equal(t, "team-a", got.Get("x-org"))
}

// A malformed value is refused when the client is built, not sent as a 401 on
// every embedding, and the error never echoes what could be the secret.
func TestNew_BadHeadersFailWithoutTheSecret(t *testing.T) {
	cases := map[string]struct{ key, headers string }{
		"newline in the key":  {key: "sk-\nsecret"},
		"reserved header":     {headers: "Content-Type=sk-secret"},
		"reserved, any case":  {headers: "accept-encoding=sk-secret"},
		"no equals sign":      {headers: "sk-secret"},
		"bad name":            {headers: "bad name=sk-secret"},
		"empty value":         {headers: "x-api-key="},
		"newline in value":    {headers: "x-api-key=sk%0Asecret"},
		"bad percent escape":  {headers: "x-api-key=sk%zzsecret"},
		"header twice":        {headers: "x-api-key=sk-secret,X-Api-Key=sk-secret"},
		"authorization twice": {key: "sk-secret", headers: "authorization=Bearer sk-secret"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv(APIKeyEnv, tc.key)
			t.Setenv(HeadersEnv, tc.headers)
			_, _, err := New("http://embed.example", time.Second)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "secret")
		})
	}
}

func TestNew_CredentialsAreNotSentToAnotherHost(t *testing.T) {
	t.Setenv(APIKeyEnv, "sk-test")
	t.Setenv(HeadersEnv, "x-litellm-api-key=sk-test")
	var other http.Header
	elsewhere := recorder(t, &other, nil)
	var first http.Header
	endpoint := recorder(t, &first, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL+"/v1/embeddings", http.StatusTemporaryRedirect)
	})

	c, _ := newClient(t, endpoint.URL)
	post(t, c, endpoint.URL+"/v1/embeddings")
	assert.Equal(t, "Bearer sk-test", first.Get("Authorization"))
	assert.Empty(t, other.Get("Authorization"), "the redirect target must not receive the key")
	assert.Empty(t, other.Get("x-litellm-api-key"), "the redirect target must not receive the headers")
}

func TestHint(t *testing.T) {
	assert.Contains(t, Hint(http.StatusUnauthorized), HeadersEnv)
	assert.Contains(t, Hint(http.StatusForbidden), APIKeyEnv)
	assert.Empty(t, Hint(http.StatusTooManyRequests))
}

func TestNew_BearerPrefixInTheKeyIsNotDoubled(t *testing.T) {
	t.Setenv(APIKeyEnv, "Bearer sk-test")
	t.Setenv(HeadersEnv, "")
	var got http.Header
	srv := recorder(t, &got, nil)

	c, _ := newClient(t, srv.URL)
	post(t, c, srv.URL+"/v1/embeddings")
	assert.Equal(t, "Bearer sk-test", got.Get("Authorization"))
}

// localhost and 127.0.0.1 on the same port are different origins: the
// redirect keeps the port, so only the host check strips the credentials.
func TestNew_SamePortOtherHostGetsNoCredentials(t *testing.T) {
	t.Setenv(APIKeyEnv, "sk-test")
	t.Setenv(HeadersEnv, "x-litellm-api-key=sk-test")
	var seen []http.Header
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Clone())
		if r.URL.Path == "/v1/embeddings" {
			http.Redirect(w, r, srv.URL+"/moved", http.StatusTemporaryRedirect)
		}
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	endpoint := "http://localhost:" + u.Port()

	c, _ := newClient(t, endpoint)
	post(t, c, endpoint+"/v1/embeddings")
	require.Len(t, seen, 2)
	assert.Equal(t, "Bearer sk-test", seen[0].Get("Authorization"))
	assert.Empty(t, seen[1].Get("Authorization"), "127.0.0.1 is not the endpoint's origin")
	assert.Empty(t, seen[1].Get("x-litellm-api-key"))
}

func TestOrigin(t *testing.T) {
	o := func(s string) string {
		u, err := url.Parse(s)
		require.NoError(t, err)
		return origin(u)
	}
	assert.Equal(t, o("https://gw.example"), o("HTTPS://GW.example:443/v1"))
	assert.Equal(t, o("http://gw.example"), o("http://gw.example:80"))
	assert.NotEqual(t, o("https://gw.example"), o("http://gw.example:443"), "https to http is another origin")
	assert.NotEqual(t, o("http://localhost:8090"), o("http://127.0.0.1:8090"))
}

// A gateway may echo the key it got in a 401 body; errors reach the logs.
func TestRedact_MasksCredentialsAndCaps(t *testing.T) {
	t.Setenv(APIKeyEnv, "Bearer sk-test-1234")
	t.Setenv(HeadersEnv, "x-litellm-api-key=lk-test-5678")
	got := Redact([]byte(`{"error":"Invalid token: Bearer sk-test-1234, x-litellm-api-key lk-test-5678"}`))
	assert.NotContains(t, got, "sk-test-1234")
	assert.NotContains(t, got, "lk-test-5678")
	assert.Contains(t, got, "[redacted]")

	long := Redact(bytes.Repeat([]byte("a"), 2000))
	assert.Less(t, len(long), 600)
	assert.True(t, strings.HasSuffix(long, "…(truncated)"))
}

func TestLogSetup(t *testing.T) {
	var buf bytes.Buffer
	log := zerolog.New(&buf)

	LogSetup(log, "http://gw.example:4000", []string{"Authorization"})
	assert.Contains(t, buf.String(), `"headers":["Authorization"]`)
	assert.Contains(t, buf.String(), "plain http")
	assert.NotContains(t, buf.String(), "sk-")

	buf.Reset()
	LogSetup(log, "http://localhost:8090", []string{"Authorization"})
	assert.NotContains(t, buf.String(), "plain http", "loopback is not warned about")

	buf.Reset()
	LogSetup(log, "https://gw.example", nil)
	assert.Contains(t, buf.String(), "no credentials")

	buf.Reset()
	LogSetup(log, "https://user:pw-secret@gw.example/v1?api-key=q-secret", []string{"Authorization"})
	assert.NotContains(t, buf.String(), "secret", "userinfo and query are not logged")
	assert.Contains(t, buf.String(), "https://gw.example/v1")
}
