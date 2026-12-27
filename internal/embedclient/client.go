// Package embedclient builds the HTTP client for an OpenAI-compatible embeddings
// endpoint (llama.cpp, vLLM, Ollama, or a gateway such as LiteLLM).
package embedclient

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/rs/zerolog"
	"golang.org/x/net/http/httpguts"
)

// Environment variables with the endpoint's credentials. They are environment
// variables and not flags because a flag's value is readable in
// /proc/<pid>/cmdline, as with the OAuth secrets.
const (
	// APIKeyEnv is the endpoint's API key, sent as "Authorization: Bearer
	// <key>": the scheme OpenAI-compatible servers check (LiteLLM virtual keys,
	// vLLM and llama.cpp --api-key, OpenRouter). A leading "Bearer" scheme is
	// dropped.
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

// minMasked is the shortest header value Redact masks when the header's name
// does not look like a credential (an org or tenant id): masking a shorter one
// would garble the error. The API key and credential-named headers are masked
// at any length.
const minMasked = 8

// reserved are headers that would break the request (Content-Type,
// Content-Encoding, Accept-Encoding, Expect) or its framing and proxying.
var reserved = []string{"Host", "Content-Length", "Content-Type", "Accept-Encoding", "Transfer-Encoding", "Connection", "Content-Encoding", "Expect", "Keep-Alive", "Proxy-Connection", "Proxy-Authorization", "Upgrade", "Te", "Trailer"}

// transport keeps the connections of a batch for the next one. The default keeps
// two a host, so embedding a large map opened a connection for nearly every text
// and could use up the machine's ports.
var transport = func() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = 32
	return t
}()

// New returns a client with the given timeout for endpoint, and the names (not
// the values) of the headers it adds, for the startup log. The headers come
// from APIKeyEnv and HeadersEnv and go only to requests for endpoint's scheme,
// host and port (host case and the scheme's default port do not matter), so a
// redirect to another origin, or from https to plain http, does not receive
// them. A malformed value, a reserved header, or an Authorization header set by
// both variables is an error: the endpoint would answer 401 to every request.
func New(endpoint string, timeout time.Duration) (*http.Client, []string, error) {
	c := &http.Client{Timeout: timeout, Transport: transport}
	h, err := headersFromEnv()
	if err != nil || len(h) == 0 {
		return c, nil, err
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || (!strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https")) {
		return nil, nil, fmt.Errorf("embedding endpoint %q is not an http:// or https:// URL with a host to send %s/%s to", Display(endpoint), APIKeyEnv, HeadersEnv)
	}
	c.Transport = withHeaders{h: h, origin: origin(u), next: transport}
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
	shown := Display(endpoint)
	if len(headers) == 0 {
		logger.Info().Str("endpoint", shown).Msgf("embedder: no credentials for the embedding endpoint (%s and %s unset)", APIKeyEnv, HeadersEnv)
		return
	}
	logger.Info().Str("endpoint", shown).Strs("headers", headers).Msg("embedder: sending credentials to the embedding endpoint")
	if err == nil && strings.EqualFold(u.Scheme, "http") && !loopback(u.Hostname()) {
		logger.Warn().Str("endpoint", shown).Msg("embedder: credentials go over plain http to a host other than loopback")
	}
}

// Display is the endpoint for logs and errors: scheme, host and path only,
// because userinfo or a query can carry a credential.
func Display(endpoint string) string {
	if endpoint == "" {
		return "" // Vertex AI mode: no endpoint configured
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return "(unparsable)"
	}
	if u.Host == "" {
		// "localhost:8090" parses as scheme "localhost"; its opaque part may be
		// "user:pass@host", so it is not shown.
		return "(no scheme://host)"
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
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

// Redact returns the endpoint's response body for an error message with the
// configured credentials masked, cut to 512 bytes. A gateway may echo the key
// it received in a 401 body, and errors reach the logs.
func Redact(body []byte) string {
	var pairs []string
	for _, v := range secrets() {
		pairs = append(pairs, v, "[redacted]")
	}
	// One pass, longest secret first, so a mask is never masked again.
	s := strings.NewReplacer(pairs...).Replace(string(body))
	if len(s) > maxErrorBody {
		cut := maxErrorBody
		for i := 1; i < utf8.UTFMax && cut > 0 && !utf8.RuneStart(s[cut]); i++ {
			cut--
		}
		s = s[:cut] + "…(truncated)"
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
		for name, vs := range h {
			for _, v := range vs {
				if !credential(name) {
					if len(v) >= minMasked {
						out = append(out, v)
					}
					continue
				}
				out = append(out, v)
				// "Bearer sk-…": a body may echo only the token, the last field.
				if f := strings.Fields(v); len(f) > 1 {
					out = append(out, f[len(f)-1])
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) })
	return out
}

// credential reports whether a header name looks like it carries a secret.
func credential(name string) bool {
	n := strings.ToLower(name)
	for _, w := range []string{"auth", "key", "token", "secret", "password", "credential", "cookie", "session", "signature"} {
		if strings.Contains(n, w) {
			return true
		}
	}
	return false
}

// Scrub returns err with the request URL of a transport error shown as
// Display shows it: the http client hides only a userinfo password, and a
// username or query can carry a credential.
func Scrub(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		ue.URL = Display(ue.URL)
	}
	return err
}

// apiKey is EMBEDDING_API_KEY without a leading "Bearer" scheme, whatever
// whitespace follows it; a value that is only the scheme is empty.
func apiKey() string {
	return dropBearer(strings.TrimSpace(os.Getenv(APIKeyEnv)))
}

// dropBearer removes a leading "Bearer" scheme followed by any whitespace; a
// value that is only the scheme becomes empty.
func dropBearer(v string) string {
	if len(v) < 6 || !strings.EqualFold(v[:6], "bearer") {
		return v
	}
	if r, _ := utf8.DecodeRuneInString(v[6:]); len(v) == 6 || unicode.IsSpace(r) {
		return strings.TrimSpace(v[6:])
	}
	return v
}

func headersFromEnv() (http.Header, error) {
	h := http.Header{}
	if strings.TrimSpace(os.Getenv(APIKeyEnv)) != "" && apiKey() == "" {
		return nil, fmt.Errorf("%s holds only the Bearer scheme, no token", APIKeyEnv)
	}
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
	entry := 0
	for _, pair := range strings.Split(raw, ",") {
		if strings.TrimSpace(pair) == "" {
			continue
		}
		entry++
		name, value, ok := strings.Cut(pair, "=")
		name = strings.TrimSpace(name)
		if !ok || !httpguts.ValidHeaderFieldName(name) {
			// The entry is not echoed: a mistyped one can be the secret itself.
			return nil, fmt.Errorf("%s: entry %d is not name=value with a valid header name", HeadersEnv, entry)
		}
		if slices.Contains(reserved, http.CanonicalHeaderKey(name)) {
			return nil, fmt.Errorf("%s: header %s is set by the client and cannot be overridden", HeadersEnv, name)
		}
		value, err := url.PathUnescape(strings.TrimSpace(value))
		value = strings.TrimSpace(value)
		if err != nil || value == "" || !httpguts.ValidHeaderFieldValue(value) {
			return nil, fmt.Errorf("%s: header %s has an empty or invalid value", HeadersEnv, name)
		}
		if strings.EqualFold(name, "Authorization") && dropBearer(value) == "" {
			return nil, fmt.Errorf("%s: header %s holds only the Bearer scheme, no token", HeadersEnv, name)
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
