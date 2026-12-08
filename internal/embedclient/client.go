// Package embedclient builds the HTTP client for an OpenAI-compatible embeddings
// endpoint (llama.cpp, vLLM, Ollama, or a gateway such as LiteLLM).
package embedclient

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/net/http/httpguts"
)

// Environment variables with the endpoint's credentials. They are environment
// variables and not flags because a flag's value is readable in
// /proc/<pid>/cmdline, as with the OAuth secrets.
const (
	// APIKeyEnv is the endpoint's API key, sent as "Authorization: Bearer
	// <key>": the scheme OpenAI-compatible servers check (LiteLLM virtual keys,
	// vLLM and llama.cpp --api-key, OpenRouter). A leading "Bearer " is dropped.
	APIKeyEnv = "EMBEDDING_API_KEY"
	// HeadersEnv holds any other headers the endpoint needs, in the format of
	// OTEL_EXPORTER_OTLP_HEADERS: "name1=value1,name2=value2", values
	// percent-decoded. Examples: "x-litellm-api-key=sk-…" for a LiteLLM whose
	// Authorization header a proxy in front of it consumes, "api-key=…" for
	// Azure OpenAI, "cf-aig-authorization=Bearer …" for Cloudflare AI Gateway.
	HeadersEnv = "EMBEDDING_HEADERS"
)

// maxErrorBody caps the endpoint's response body quoted in an error.
const maxErrorBody = 512

// reserved are headers the client or the transport sets itself: overriding
// them breaks the request (Content-Type, Accept-Encoding) or its framing.
var reserved = []string{"Host", "Content-Length", "Content-Type", "Accept-Encoding", "Transfer-Encoding", "Connection", "Upgrade", "Te", "Trailer"}

// New returns a client with the given timeout for endpoint, and the names (not
// the values) of the headers it adds, for the startup log. The headers come
// from APIKeyEnv and HeadersEnv and go only to requests for endpoint's scheme,
// host and port (host case and the scheme's default port do not matter), so a
// redirect to another origin, or from https to plain http, does not receive
// them. A malformed value, a reserved header, or an Authorization header set by
// both variables is an error: the endpoint would answer 401 to every request.
func New(endpoint string, timeout time.Duration) (*http.Client, []string, error) {
	c := &http.Client{Timeout: timeout}
	h, err := headersFromEnv()
	if err != nil || len(h) == 0 {
		return c, nil, err
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return nil, nil, fmt.Errorf("embedding endpoint %q has no host to send %s/%s to", endpoint, APIKeyEnv, HeadersEnv)
	}
	c.Transport = withHeaders{h: h, origin: origin(u), next: http.DefaultTransport}
	names := make([]string, 0, len(h))
	for n := range h {
		names = append(names, n)
	}
	sort.Strings(names)
	return c, names, nil
}

// LogSetup writes the startup line for a gateway embedder: which headers it
// sends (names only), or that it sends none, and a warning when credentials go
// over plain http to a host other than loopback.
func LogSetup(logger zerolog.Logger, endpoint string, headers []string) {
	u, err := url.Parse(endpoint)
	shown := "(unparsable)"
	if err == nil {
		// Never the raw string: userinfo or a query can carry a credential.
		shown = (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
	}
	if len(headers) == 0 {
		logger.Info().Str("endpoint", shown).Msgf("embedder: no credentials for the embedding endpoint (%s and %s unset)", APIKeyEnv, HeadersEnv)
		return
	}
	logger.Info().Str("endpoint", shown).Strs("headers", headers).Msg("embedder: sending credentials to the embedding endpoint")
	if err == nil && strings.EqualFold(u.Scheme, "http") && !loopback(u.Hostname()) {
		logger.Warn().Str("endpoint", shown).Msg("embedder: credentials go over plain http to a host other than loopback")
	}
}

// WarnIgnored warns when credentials are set but the embedder does not use
// them (Vertex AI mode, which authenticates with Google credentials).
func WarnIgnored(logger zerolog.Logger) {
	if os.Getenv(APIKeyEnv) != "" || os.Getenv(HeadersEnv) != "" {
		logger.Warn().Msgf("embedder: %s/%s are ignored without --embedding-endpoint (Vertex AI uses Google credentials)", APIKeyEnv, HeadersEnv)
	}
}

// Hint is appended to an error for a 401 or 403 from the endpoint.
func Hint(status int) string {
	if status != http.StatusUnauthorized && status != http.StatusForbidden {
		return ""
	}
	return fmt.Sprintf("; check %s (sent as a Bearer token) and %s (name=value,…)", APIKeyEnv, HeadersEnv)
}

// Redact returns the endpoint's response body for an error message: every
// configured credential value masked, cut to 512 bytes. A gateway may echo the
// key it received in a 401 body, and errors reach the logs.
func Redact(body []byte) string {
	s := string(body)
	for _, v := range secrets() {
		s = strings.ReplaceAll(s, v, "[redacted]")
	}
	if len(s) > maxErrorBody {
		s = s[:maxErrorBody] + "…(truncated)"
	}
	return s
}

// secrets are the configured credential values, longest first so a value that
// contains another is masked whole.
func secrets() []string {
	var out []string
	if key := apiKey(); key != "" {
		out = append(out, key)
	}
	if h, err := headersFromEnv(); err == nil {
		for _, vs := range h {
			for _, v := range vs {
				if v != "" {
					out = append(out, v)
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) })
	return out
}

func apiKey() string {
	key := strings.TrimSpace(os.Getenv(APIKeyEnv))
	if len(key) > 7 && strings.EqualFold(key[:7], "bearer ") {
		key = strings.TrimSpace(key[7:])
	}
	return key
}

func headersFromEnv() (http.Header, error) {
	h := http.Header{}
	if key := apiKey(); key != "" {
		if !httpguts.ValidHeaderFieldValue(key) {
			return nil, fmt.Errorf("%s has an invalid value (a control character such as a newline)", APIKeyEnv)
		}
		h.Set("Authorization", "Bearer "+key)
	}
	raw := strings.TrimSpace(os.Getenv(HeadersEnv))
	if raw == "" {
		return h, nil
	}
	for i, pair := range strings.Split(raw, ",") {
		if strings.TrimSpace(pair) == "" {
			continue
		}
		name, value, ok := strings.Cut(pair, "=")
		name = strings.TrimSpace(name)
		if !ok || !httpguts.ValidHeaderFieldName(name) {
			// The entry is not echoed: a mistyped one can be the secret itself.
			return nil, fmt.Errorf("%s: entry %d is not name=value with a valid header name", HeadersEnv, i+1)
		}
		if slices.Contains(reserved, http.CanonicalHeaderKey(name)) {
			return nil, fmt.Errorf("%s: header %s is set by the client and cannot be overridden", HeadersEnv, name)
		}
		value, err := url.PathUnescape(strings.TrimSpace(value))
		if err != nil || value == "" || !httpguts.ValidHeaderFieldValue(value) {
			return nil, fmt.Errorf("%s: header %s has an empty or invalid value", HeadersEnv, name)
		}
		if h.Get(name) != "" {
			return nil, fmt.Errorf("%s: header %s is set twice (or also by %s)", HeadersEnv, name, APIKeyEnv)
		}
		h.Set(name, value)
	}
	return h, nil
}

// origin is scheme://host:port in lower case with the scheme's default port
// filled in, so "HOST" and "host:443" match "https://host".
func origin(u *url.URL) string {
	scheme := strings.ToLower(u.Scheme)
	port := u.Port()
	if port == "" {
		switch scheme {
		case "https":
			port = "443"
		case "http":
			port = "80"
		}
	}
	return scheme + "://" + net.JoinHostPort(strings.ToLower(u.Hostname()), port)
}

func loopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

type withHeaders struct {
	h      http.Header
	origin string
	next   http.RoundTripper
}

func (t withHeaders) RoundTrip(r *http.Request) (*http.Response, error) {
	if origin(r.URL) != t.origin {
		return t.next.RoundTrip(r)
	}
	r = r.Clone(r.Context())
	for n, v := range t.h {
		r.Header[n] = slices.Clone(v)
	}
	return t.next.RoundTrip(r)
}
