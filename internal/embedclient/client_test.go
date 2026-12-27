package embedclient

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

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
		"newline in the key":   {key: "sk-\nsecret"},
		"reserved header":      {headers: "Content-Type=sk-secret"},
		"reserved, any case":   {headers: "accept-encoding=sk-secret"},
		"no equals sign":       {headers: "sk-secret"},
		"bad name":             {headers: "bad name=sk-secret"},
		"empty value":          {headers: "x-api-key="},
		"newline in value":     {headers: "x-api-key=sk%0Asecret"},
		"bad percent escape":   {headers: "x-api-key=sk%zzsecret"},
		"header twice":         {headers: "x-api-key=sk-secret,X-Api-Key=sk-secret"},
		"authorization twice":  {key: "sk-secret", headers: "authorization=Bearer sk-secret"},
		"proxy credentials":    {headers: "Proxy-Authorization=Basic sk-secret"},
		"keep-alive":           {headers: "Keep-Alive=sk-secret"},
		"proxy-connection":     {headers: "Proxy-Connection=sk-secret"},
		"content-encoding":     {headers: "Content-Encoding=sk-secret"},
		"expect":               {headers: "Expect=sk-secret"},
		"scheme-only header":   {headers: "authorization=Bearer"},
		"blank after decoding": {headers: "x-api-key=%20"},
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

// A key set only through EMBEDDING_HEADERS ("authorization=Bearer …") is
// masked when a body echoes the bare token.
func TestRedact_MasksTheTokenOfAHeaderValue(t *testing.T) {
	t.Setenv(APIKeyEnv, "")
	t.Setenv(HeadersEnv, "authorization=Bearer sk-header-9876")
	got := Redact([]byte(`{"error":"unknown key sk-header-9876"}`))
	assert.NotContains(t, got, "sk-header-9876")
}

// The cap never splits a multi-byte character.
func TestRedact_CutsOnARuneBoundary(t *testing.T) {
	t.Setenv(APIKeyEnv, "")
	t.Setenv(HeadersEnv, "")
	body := strings.Repeat("a", maxErrorBody-1) + strings.Repeat("ї", 10)
	got := Redact([]byte(body))
	assert.True(t, utf8.ValidString(got), "the cut left a broken character")
	assert.True(t, strings.HasSuffix(got, "…(truncated)"))
}

// "Bearer" followed by a tab is a scheme, not part of the key; a key that is
// only the scheme is refused at start.
func TestNew_BearerSchemeWithAnyWhitespaceOrAlone(t *testing.T) {
	t.Setenv(HeadersEnv, "")
	t.Setenv(APIKeyEnv, "Bearer\tsk-test")
	var got http.Header
	srv := recorder(t, &got, nil)
	c, _ := newClient(t, srv.URL)
	post(t, c, srv.URL+"/v1/embeddings")
	assert.Equal(t, "Bearer sk-test", got.Get("Authorization"))

	t.Setenv(APIKeyEnv, "Bearer")
	_, _, err := New(srv.URL, time.Second)
	require.Error(t, err)
}

// Display never shows userinfo or a query.
func TestDisplay(t *testing.T) {
	assert.Equal(t, "https://gw.example/v1", Display("https://user:pw-secret@gw.example/v1?api-key=q-secret"))
	assert.Equal(t, "(no scheme://host)", Display("user:pw-secret@gw.example"))
	assert.Equal(t, "", Display(""), "Vertex AI mode logs no endpoint")
	_, _, err := func() (*http.Client, []string, error) {
		t.Setenv(APIKeyEnv, "sk-test")
		t.Setenv(HeadersEnv, "")
		return New("gw.example/v1?api-key=q-secret", time.Second)
	}()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "q-secret", "an endpoint without a host is shown without its query")
}

// A short non-secret header value (an org or tenant id) is not masked, so an
// ordinary error body comes back unchanged.
func TestRedact_LeavesShortValuesAndPlainBodiesAlone(t *testing.T) {
	t.Setenv(APIKeyEnv, "")
	t.Setenv(HeadersEnv, "x-org=a,x-tenant=team 1,x-env=Acme Production")
	body := `{"error":"bad request: data array empty, rate limit 1 of 10 hit in Production"}`
	assert.Equal(t, body, Redact([]byte(body)))
}

// The error names the entry by its place among the non-blank ones.
func TestNew_BadEntryIsCountedWithoutBlanks(t *testing.T) {
	t.Setenv(APIKeyEnv, "")
	t.Setenv(HeadersEnv, ",,,bad")
	_, _, err := New("http://embed.example", time.Second)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "entry 1 ")
}

// An endpoint without an http:// or https:// scheme is refused with the reason.
func TestNew_EndpointNeedsHTTPScheme(t *testing.T) {
	t.Setenv(HeadersEnv, "")
	t.Setenv(APIKeyEnv, "sk-test-1234")
	for _, ep := range []string{"localhost:8090", "ftp://embed.example", "embed.example/v1"} {
		_, _, err := New(ep, time.Second)
		require.Error(t, err, ep)
		assert.Contains(t, err.Error(), "http:// or https://", ep)
	}
}

// The API key and a credential-named header are masked whatever their length:
// llama.cpp and vLLM take any --api-key.
func TestRedact_MasksShortCredentials(t *testing.T) {
	t.Setenv(APIKeyEnv, "abc1234")
	t.Setenv(HeadersEnv, "x-api-key=k3y9,x-auth-token=Token key t0k")
	got := Redact([]byte(`{"error":"invalid key abc1234, k3y9 or t0k"}`))
	for _, v := range []string{"abc1234", "k3y9", "t0k"} {
		assert.NotContains(t, got, v)
	}
}

// A body of continuation bytes is cut near the cap, not emptied.
func TestRedact_CutBacksOffAtMostOneCharacter(t *testing.T) {
	t.Setenv(APIKeyEnv, "")
	t.Setenv(HeadersEnv, "")
	got := strings.TrimSuffix(Redact(bytes.Repeat([]byte{0x80}, 600)), "…(truncated)")
	assert.GreaterOrEqual(t, len(got), maxErrorBody-(utf8.UTFMax-1))
}

// A non-breaking space after "Bearer" is whitespace too.
func TestNew_BearerSchemeWithUnicodeSpace(t *testing.T) {
	t.Setenv(HeadersEnv, "")
	t.Setenv(APIKeyEnv, "Bearer\u00a0sk-test")
	var got http.Header
	srv := recorder(t, &got, nil)
	c, _ := newClient(t, srv.URL)
	post(t, c, srv.URL+"/v1/embeddings")
	assert.Equal(t, "Bearer sk-test", got.Get("Authorization"))
}

// A transport error quotes the request URL; Scrub drops its userinfo and query.
func TestScrub_HidesUserinfoAndQuery(t *testing.T) {
	_, err := (&http.Client{Timeout: time.Second}).Get("http://tok-user@127.0.0.1:1/v1?api-key=q-secret")
	require.Error(t, err)
	got := Scrub(err).Error()
	assert.NotContains(t, got, "tok-user")
	assert.NotContains(t, got, "q-secret")
	assert.Contains(t, got, "127.0.0.1:1")
}

func TestClient_ReusesConnectionsOfABatch(t *testing.T) {
	var opened atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(time.Millisecond) // so the requests of a round overlap
		_, _ = w.Write([]byte("{}"))
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	c, _, err := New(srv.URL, 5*time.Second)
	require.NoError(t, err)
	for range 20 {
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				resp, err := c.Get(srv.URL)
				if assert.NoError(t, err) {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
			})
		}
		wg.Wait()
	}
	assert.LessOrEqual(t, opened.Load(), int32(16), "160 requests, 8 at a time")
}
