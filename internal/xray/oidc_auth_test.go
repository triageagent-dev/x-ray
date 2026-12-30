package xray

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testOIDCClient = "xray-oidc"

type fakeOIDC struct {
	srv    *httptest.Server
	key    *rsa.PrivateKey
	kid    string
	issuer string
}

func startFakeOIDC(t *testing.T) *fakeOIDC {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	f := &fakeOIDC{key: key, kid: "k1"}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{ //nolint:errcheck
			"issuer":                 f.issuer,
			"authorization_endpoint": f.issuer + "/authorize",
			"token_endpoint":         f.issuer + "/token",
			"jwks_uri":               f.issuer + "/jwks",
		})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"keys": []map[string]string{{
				"kty": "RSA",
				"kid": f.kid,
				"use": "sig",
				"alg": "RS256",
				"n":   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			}},
		})
	})
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	f.issuer = f.srv.URL
	return f
}

func (f *fakeOIDC) sign(t *testing.T, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = f.kid
	s, err := tok.SignedString(f.key)
	require.NoError(t, err)
	return s
}

func oidcClaims(issuer string) jwt.MapClaims {
	return jwt.MapClaims{
		"iss":                issuer,
		"aud":                testOIDCClient,
		"sub":                "user-1",
		"preferred_username": "alice",
		"email":              "alice@example.com",
		"groups":             []string{"xray-users"},
		"exp":                time.Now().Add(time.Hour).Unix(),
		"iat":                time.Now().Unix(),
	}
}

func newTestOIDCAuth(issuer string) *oidcAuth {
	return newOIDCAuth(OIDCOAuthConfig{
		Issuer:            issuer,
		ClientID:          testOIDCClient,
		ClientSecret:      "secret",
		Group:             "xray-users",
		PublicURL:         "https://xray.example",
		UICallbackOrigins: []string{"https://ui.example"},
	})
}

func TestOIDCIdentity_AcceptsGroupedUser(t *testing.T) {
	f := startFakeOIDC(t)
	login, sub, err := newTestOIDCAuth(f.issuer).identity(f.sign(t, oidcClaims(f.issuer)), "")
	require.NoError(t, err)
	assert.Equal(t, "alice", login)
	assert.Equal(t, "user-1", sub)
}

func TestOIDCIdentity_Refuses(t *testing.T) {
	f := startFakeOIDC(t)
	o := newTestOIDCAuth(f.issuer)
	cases := map[string]func(c jwt.MapClaims){
		"wrong issuer":       func(c jwt.MapClaims) { c["iss"] = "https://evil.example" },
		"another client":     func(c jwt.MapClaims) { c["aud"] = "other" },
		"expired":            func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Minute).Unix() },
		"no subject":         func(c jwt.MapClaims) { delete(c, "sub") },
		"subject with space": func(c jwt.MapClaims) { c["sub"] = "user 1" },
		"missing group":      func(c jwt.MapClaims) { delete(c, "groups") },
		"other group":        func(c jwt.MapClaims) { c["groups"] = []string{"other"} },
		"groups not array":   func(c jwt.MapClaims) { c["groups"] = 1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := oidcClaims(f.issuer)
			mutate(c)
			_, _, err := o.identity(f.sign(t, c), "")
			assert.Error(t, err)
		})
	}
	t.Run("unsigned token", func(t *testing.T) {
		_, _, err := o.identity("not-a-jwt", "")
		assert.Error(t, err)
	})
	t.Run("wrong signing key", func(t *testing.T) {
		other, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		tok := jwt.NewWithClaims(jwt.SigningMethodRS256, oidcClaims(f.issuer))
		tok.Header["kid"] = f.kid
		s, err := tok.SignedString(other)
		require.NoError(t, err)
		_, _, err = o.identity(s, "")
		assert.Error(t, err)
	})
}

func TestOIDCIdentity_AcceptsNestedGroupClaim(t *testing.T) {
	f := startFakeOIDC(t)
	c := oidcClaims(f.issuer)
	delete(c, "groups")
	c["realm_access"] = map[string]any{"roles": []any{"offline_access", "xray-users"}}
	o := newOIDCAuth(OIDCOAuthConfig{
		Issuer: f.issuer, ClientID: testOIDCClient, Group: "xray-users",
		GroupsClaim: "realm_access.roles", PublicURL: "https://xray.example",
	})
	login, sub, err := o.identity(f.sign(t, c), "")
	require.NoError(t, err)
	assert.Equal(t, "alice", login)
	assert.Equal(t, "user-1", sub)
}

func TestOIDCIdentity_RefusesMissingNestedGroup(t *testing.T) {
	f := startFakeOIDC(t)
	c := oidcClaims(f.issuer)
	delete(c, "groups")
	c["realm_access"] = map[string]any{"roles": []any{"other"}}
	o := newOIDCAuth(OIDCOAuthConfig{
		Issuer: f.issuer, ClientID: testOIDCClient, Group: "xray-users",
		GroupsClaim: "realm_access.roles", PublicURL: "https://xray.example",
	})
	_, _, err := o.identity(f.sign(t, c), "")
	assert.Error(t, err)

	c["realm_access"] = "not-an-object"
	_, _, err = o.identity(f.sign(t, c), "")
	assert.Error(t, err)
}

func TestOIDCIdentity_AcceptsSingleGroupString(t *testing.T) {
	f := startFakeOIDC(t)
	c := oidcClaims(f.issuer)
	c["groups"] = "xray-users"
	_, _, err := newTestOIDCAuth(f.issuer).identity(f.sign(t, c), "")
	assert.NoError(t, err)
}

func TestOIDCIdentity_RefusesNonceMismatch(t *testing.T) {
	f := startFakeOIDC(t)
	c := oidcClaims(f.issuer)
	c["nonce"] = "from-the-login"
	_, _, err := newTestOIDCAuth(f.issuer).identity(f.sign(t, c), "other-nonce")
	assert.Error(t, err)
	_, _, err = newTestOIDCAuth(f.issuer).identity(f.sign(t, c), "from-the-login")
	assert.NoError(t, err)
}

func TestOIDCIdentity_RequiresAzpWhenMultipleAudiences(t *testing.T) {
	f := startFakeOIDC(t)
	o := newTestOIDCAuth(f.issuer)
	c := oidcClaims(f.issuer)
	c["aud"] = []string{testOIDCClient, "other-api"}
	_, _, err := o.identity(f.sign(t, c), "")
	assert.Error(t, err, "several audiences need azp")

	c["azp"] = "other-api"
	_, _, err = o.identity(f.sign(t, c), "")
	assert.Error(t, err)

	c["azp"] = testOIDCClient
	_, _, err = o.identity(f.sign(t, c), "")
	assert.NoError(t, err)
}

func TestOIDCIdentity_AnyUserWhenGroupUnset(t *testing.T) {
	f := startFakeOIDC(t)
	o := newOIDCAuth(OIDCOAuthConfig{Issuer: f.issuer, ClientID: testOIDCClient, PublicURL: "https://xray.example"})
	c := oidcClaims(f.issuer)
	delete(c, "groups")
	login, _, err := o.identity(f.sign(t, c), "")
	require.NoError(t, err)
	assert.Equal(t, "alice", login)
}

func TestOIDCLogin_RedirectsWithState(t *testing.T) {
	f := startFakeOIDC(t)
	o := newTestOIDCAuth(f.issuer)
	w := httptest.NewRecorder()
	o.handleLogin(w, httptest.NewRequest(http.MethodGet, "/v1/auth/oidc", nil))
	require.Equal(t, http.StatusFound, w.Code)
	loc, err := url.Parse(w.Header().Get("Location"))
	require.NoError(t, err)
	assert.Equal(t, f.issuer+"/authorize", loc.Scheme+"://"+loc.Host+loc.Path)
	q := loc.Query()
	assert.Equal(t, testOIDCClient, q.Get("client_id"))
	assert.Equal(t, "https://xray.example/v1/auth/oidc/callback", q.Get("redirect_uri"))
	assert.Equal(t, "openid profile email", q.Get("scope"))
	assert.NotContains(t, strings.Fields(q.Get("scope")), "groups")
	assert.NotEmpty(t, q.Get("state"))
	assert.NotEmpty(t, q.Get("nonce"))
	assert.Equal(t, "S256", q.Get("code_challenge_method"))
	assert.NotEmpty(t, q.Get("code_challenge"))
	assert.NotEmpty(t, w.Result().Cookies())
}

func TestOIDCLogin_AddsConfiguredScopes(t *testing.T) {
	f := startFakeOIDC(t)
	o := newOIDCAuth(OIDCOAuthConfig{
		Issuer: f.issuer, ClientID: testOIDCClient, Group: "xray-users",
		Scopes: "groups, offline_access", PublicURL: "https://xray.example",
	})
	w := httptest.NewRecorder()
	o.handleLogin(w, httptest.NewRequest(http.MethodGet, "/v1/auth/oidc", nil))
	require.Equal(t, http.StatusFound, w.Code)
	loc, err := url.Parse(w.Header().Get("Location"))
	require.NoError(t, err)
	assert.Equal(t, "openid profile email groups offline_access", loc.Query().Get("scope"))
}

func oidcLoginAgainst(t *testing.T, f *fakeOIDC, claims jwt.MapClaims, query string) (*oidcAuth, string, []*http.Cookie) {
	t.Helper()
	o := newTestOIDCAuth(f.issuer)
	state, cookies := oidcStart(t, f, o, claims, query)
	return o, state, cookies
}

// oidcStart begins a login on o and makes f's token endpoint answer it: the ID
// token carries the login's nonce, and the PKCE verifier must match its challenge.
func oidcStart(t *testing.T, f *fakeOIDC, o *oidcAuth, claims jwt.MapClaims, query string) (string, []*http.Cookie) {
	t.Helper()
	w := httptest.NewRecorder()
	o.handleLogin(w, httptest.NewRequest(http.MethodGet, "/v1/auth/oidc"+query, nil))
	loc, err := url.Parse(w.Header().Get("Location"))
	require.NoError(t, err)
	q := loc.Query()
	claims["nonce"] = q.Get("nonce")
	idToken := f.sign(t, claims)
	challenge := q.Get("code_challenge")
	orig := f.srv.Config.Handler
	f.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			require.NoError(t, r.ParseForm())
			assert.Equal(t, "the-code", r.PostForm.Get("code"))
			assert.Equal(t, "secret", r.PostForm.Get("client_secret"))
			assert.Equal(t, challenge, oidcPKCEChallenge(r.PostForm.Get("code_verifier")))
			json.NewEncoder(w).Encode(map[string]string{"id_token": idToken, "access_token": "at"}) //nolint:errcheck
			return
		}
		orig.ServeHTTP(w, r)
	})
	return q.Get("state"), w.Result().Cookies()
}

func oidcReturn(o *oidcAuth, state string, cookies []*http.Cookie) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/v1/auth/oidc/callback?code=the-code&state="+state, nil)
	for _, c := range cookies {
		req.AddCookie(c)
	}
	w := httptest.NewRecorder()
	o.handleCallback(w, req)
	return w
}

func TestOIDCCallback_SignsInGroupedUser(t *testing.T) {
	f := startFakeOIDC(t)
	o, state, cookies := oidcLoginAgainst(t, f, oidcClaims(f.issuer), "")
	w := oidcReturn(o, state, cookies)
	require.Equal(t, http.StatusFound, w.Code)
	c := sessionCookie(w)
	require.NotNil(t, c)
	t.Cleanup(func() { sessions.invalidate(c.Value) }) // the store is shared by every test
	username, userID, ok := sessions.validate(c.Value)
	require.True(t, ok)
	assert.Equal(t, "alice", username)
	assert.Equal(t, "oidc:user-1", userID)
}

func TestOIDCCallback_RefusesMissingGroup(t *testing.T) {
	f := startFakeOIDC(t)
	c := oidcClaims(f.issuer)
	c["groups"] = []string{"other"}
	o, state, cookies := oidcLoginAgainst(t, f, c, "")
	w := oidcReturn(o, state, cookies)
	assert.Equal(t, http.StatusForbidden, w.Code)
	assert.Nil(t, sessionCookie(w))
}

func TestOIDCCallback_RefusesAccountNotOnUsersList(t *testing.T) {
	withGrants(t, "oidc:someone-else", "")
	f := startFakeOIDC(t)
	o, state, cookies := oidcLoginAgainst(t, f, oidcClaims(f.issuer), "")
	w := oidcReturn(o, state, cookies)
	assert.Equal(t, http.StatusForbidden, w.Code)
	assert.Nil(t, sessionCookie(w))
}

func TestOIDCCallback_RefusesNonceMismatch(t *testing.T) {
	f := startFakeOIDC(t)
	o := newTestOIDCAuth(f.issuer)
	w := httptest.NewRecorder()
	o.handleLogin(w, httptest.NewRequest(http.MethodGet, "/v1/auth/oidc", nil))
	loc, err := url.Parse(w.Header().Get("Location"))
	require.NoError(t, err)
	c := oidcClaims(f.issuer)
	c["nonce"] = "not-the-login-nonce"
	idToken := f.sign(t, c)
	orig := f.srv.Config.Handler
	f.srv.Config.Handler = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			json.NewEncoder(rw).Encode(map[string]string{"id_token": idToken, "access_token": "at"}) //nolint:errcheck
			return
		}
		orig.ServeHTTP(rw, r)
	})
	got := oidcReturn(o, loc.Query().Get("state"), w.Result().Cookies())
	assert.Equal(t, http.StatusForbidden, got.Code)
	assert.Nil(t, sessionCookie(got))
}

func TestOIDCCallback_RefusesForeignState(t *testing.T) {
	f := startFakeOIDC(t)
	o := newTestOIDCAuth(f.issuer)
	w := httptest.NewRecorder()
	o.handleCallback(w, httptest.NewRequest(http.MethodGet, "/v1/auth/oidc/callback?code=x&state=forged", nil))
	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestOIDCDiscovery_RejectsIssuerMismatch(t *testing.T) {
	f := startFakeOIDC(t)
	o := newTestOIDCAuth(f.issuer + "/other")
	_, err := o.discovery()
	assert.Error(t, err)
}

func TestCheckOIDCIssuer_RequiresHTTPSExceptOnThisMachine(t *testing.T) {
	for _, ok := range []string{
		"https://auth.example/application/o/xray/", "HTTPS://auth.example",
		"http://localhost:9000", "http://authentik.localhost:9000/application/o/xray/",
		"http://127.0.0.1:5556/dex", "http://[::1]:5556",
	} {
		assert.NoError(t, CheckOIDCIssuer(ok), ok)
	}
	for _, bad := range []string{
		"http://auth.example", "http://10.0.0.5:9000", "http://localhost.evil.example",
		"http://notlocalhost", "http://127.0.0.1.evil.example", "http://localhost@evil.example",
		"ftp://localhost", "auth.example", "https://", "",
	} {
		assert.Error(t, CheckOIDCIssuer(bad), bad)
	}
}

// oidcDiscoveryServer serves a discovery document changed by mutate.
func oidcDiscoveryServer(t *testing.T, mutate func(d map[string]string)) string {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		d := map[string]string{
			"issuer":                 srv.URL,
			"authorization_endpoint": srv.URL + "/authorize",
			"token_endpoint":         srv.URL + "/token",
			"jwks_uri":               srv.URL + "/jwks",
		}
		mutate(d)
		json.NewEncoder(w).Encode(d) //nolint:errcheck
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestOIDCDiscovery_RefusesAnEndpointWithoutHTTPS(t *testing.T) {
	_, err := newTestOIDCAuth(oidcDiscoveryServer(t, func(map[string]string) {})).discovery()
	require.NoError(t, err, "loopback endpoints are allowed")
	for _, key := range []string{"authorization_endpoint", "token_endpoint", "jwks_uri"} {
		t.Run(key, func(t *testing.T) {
			o := newTestOIDCAuth(oidcDiscoveryServer(t, func(d map[string]string) { d[key] = "http://auth.example/x" }))
			_, err := o.discovery()
			require.Error(t, err)
			assert.Contains(t, err.Error(), "must use https")
			w := httptest.NewRecorder()
			o.handleLogin(w, httptest.NewRequest(http.MethodGet, "/v1/auth/oidc", nil))
			assert.Equal(t, http.StatusBadGateway, w.Code)
		})
	}
}

func TestOIDCDiscovery_RefusesARedirectToHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://auth.example"+r.URL.Path, http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	_, err := newTestOIDCAuth(srv.URL).discovery()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must use https")
}

func TestOIDCLogin_KeepsTheQueryOfTheAuthorizationEndpoint(t *testing.T) {
	o := newTestOIDCAuth(oidcDiscoveryServer(t, func(d map[string]string) { d["authorization_endpoint"] += "?tenant=a%26b" }))
	w := httptest.NewRecorder()
	o.handleLogin(w, httptest.NewRequest(http.MethodGet, "/v1/auth/oidc", nil))
	require.Equal(t, http.StatusFound, w.Code)
	loc, err := url.Parse(w.Header().Get("Location"))
	require.NoError(t, err)
	assert.Equal(t, "a&b", loc.Query().Get("tenant"))
	assert.Equal(t, testOIDCClient, loc.Query().Get("client_id"))
	assert.NotEmpty(t, loc.Query().Get("state"))
}

func TestServer_OIDCRoutesAndProvider(t *testing.T) {
	f := startFakeOIDC(t)
	s := NewServer(zerolog.Nop(), NewMemoryStore(), nil, GitHubOAuthConfig{}, AzureOAuthConfig{}, "", 0, nil,
		WithOIDCOAuth(OIDCOAuthConfig{Issuer: f.issuer, ClientID: testOIDCClient, Group: "xray-users", PublicURL: "https://xray.example"}))
	w := do(t, s.Handler(), "GET", "/v1/auth/providers", nil)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, true, resp["oidc"])
	assert.NotContains(t, resp, "oidc_group")
	assert.False(t, s.authDisabled())

	w = do(t, s.Handler(), "GET", "/v1/auth/oidc", nil)
	assert.Equal(t, http.StatusFound, w.Code)
	assert.True(t, strings.HasPrefix(w.Header().Get("Location"), f.issuer+"/authorize"))
}

func TestMCPSigningSeed_UnchangedWithoutOIDC(t *testing.T) {
	assert.Equal(t, mcpSigningSeed("gh", "az", "g"), mcpSigningSeed("gh", "az", "g", ""))
}
