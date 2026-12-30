package xray

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/golang-jwt/jwt/v5"
)

// OIDCOAuthConfig holds a generic OpenID Connect client. Issuer is the IdP
// issuer URL; endpoints come from discovery. Group is required unless the
// deployment passed --allow-any-user (empty Group). GroupsClaim defaults to
// "groups". Scopes are extra authorize scopes, space- or comma-separated;
// the request always asks for openid profile email. groups is not requested
// unless it is listed here: some issuers reject an unknown scope.
type OIDCOAuthConfig struct {
	Issuer       string
	ClientID     string
	ClientSecret string
	Group        string
	GroupsClaim  string
	Scopes       string
	PublicURL    string
	// UICallbackOrigins allowlists origins a login may hand the session token
	// to via ?ui= (see resolveUIOrigin). Empty disables the hand-off.
	UICallbackOrigins []string
}

// oidcHTTP bounds discovery, token exchange and JWKS fetches. A redirect is held
// to the same rule as the URL it came from (checkOIDCURL).
var oidcHTTP = &http.Client{
	Timeout: 10 * time.Second,
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return fmt.Errorf("stopped after 10 redirects")
		}
		return checkOIDCURL(req.URL.String())
	},
}

// CheckOIDCIssuer refuses an issuer that is not https. The signing keys come from
// the issuer, so whoever can change that traffic can sign in as anyone.
func CheckOIDCIssuer(issuer string) error { return checkOIDCURL(issuer) }

// checkOIDCURL accepts an https URL, or an http one on this machine for local
// development: localhost, a name under .localhost (RFC 6761) or a loopback address.
func checkOIDCURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Hostname() == "" {
		return fmt.Errorf("%q is not an absolute URL", raw)
	}
	if u.Scheme == "https" || (u.Scheme == "http" && isLocalHost(u.Hostname())) {
		return nil
	}
	return fmt.Errorf("%q must use https (http is allowed only on localhost)", raw)
}

func isLocalHost(host string) bool {
	host = strings.ToLower(host)
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

type oidcDiscovery struct {
	Issuer                string `json:"issuer"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
}

type oidcAuth struct {
	cfg OIDCOAuthConfig

	mu       sync.Mutex
	disc     oidcDiscovery
	keys     map[string]crypto.PublicKey
	keysAt   time.Time
	statesMu sync.Mutex
	states   map[string]loginState
	self     string
	claim    func(owner, state string) (loginState, bool)
}

func newOIDCAuth(cfg OIDCOAuthConfig) *oidcAuth {
	if cfg.GroupsClaim == "" {
		cfg.GroupsClaim = "groups"
	}
	cfg.Issuer = strings.TrimRight(strings.TrimSpace(cfg.Issuer), "/")
	o := &oidcAuth{cfg: cfg, keys: make(map[string]crypto.PublicKey), states: make(map[string]loginState)}
	go o.pruneStates()
	return o
}

func (o *oidcAuth) pruneStates() {
	for range time.Tick(5 * time.Minute) {
		now := time.Now()
		o.statesMu.Lock()
		for k, st := range o.states {
			if now.After(st.expiresAt) {
				delete(o.states, k)
			}
		}
		o.statesMu.Unlock()
	}
}

func (o *oidcAuth) newState(uiOrigin string) (state, nonce, verifier string) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic("crypto/rand failed: " + err.Error())
	}
	state = hex.EncodeToString(b)
	if o.self != "" {
		state = o.self + "_" + state
	}
	nonce = oidcRand()
	verifier = oidcRand()
	o.statesMu.Lock()
	o.states[state] = loginState{expiresAt: time.Now().Add(10 * time.Minute), uiOrigin: uiOrigin, nonce: nonce, verifier: verifier}
	o.statesMu.Unlock()
	return state, nonce, verifier
}

func oidcRand() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic("crypto/rand failed: " + err.Error())
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

func oidcPKCEChallenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func (o *oidcAuth) consumeState(state string) (loginState, bool) {
	o.statesMu.Lock()
	defer o.statesMu.Unlock()
	st, ok := o.states[state]
	if !ok {
		return loginState{}, false
	}
	delete(o.states, state)
	return st, time.Now().Before(st.expiresAt)
}

func (o *oidcAuth) callbackURL() string { return o.cfg.PublicURL + "/v1/auth/oidc/callback" }

// oidcScope is the authorize scope list: openid profile email, plus any extra
// scopes the deployment named. openid is required for an ID token.
func oidcScope(extra string) string {
	scopes := []string{"openid", "profile", "email"}
	seen := map[string]bool{"openid": true, "profile": true, "email": true}
	for _, s := range strings.Fields(strings.ReplaceAll(extra, ",", " ")) {
		if seen[s] {
			continue
		}
		seen[s] = true
		scopes = append(scopes, s)
	}
	return strings.Join(scopes, " ")
}

func (o *oidcAuth) handleLogin(w http.ResponseWriter, r *http.Request) {
	disc, err := o.discovery()
	if err != nil {
		http.Error(w, "OIDC discovery failed", http.StatusBadGateway)
		return
	}
	authorize, err := url.Parse(disc.AuthorizationEndpoint)
	if err != nil {
		http.Error(w, "OIDC discovery failed", http.StatusBadGateway)
		return
	}
	state, nonce, verifier := o.newState(resolveUIOrigin(r.URL.Query().Get("ui"), o.cfg.UICallbackOrigins))
	setStateCookie(w, BasePath(o.cfg.PublicURL), state)
	q := authorize.Query() // the endpoint may carry a query of its own
	q.Set("client_id", o.cfg.ClientID)
	q.Set("response_type", "code")
	q.Set("redirect_uri", o.callbackURL())
	q.Set("scope", oidcScope(o.cfg.Scopes))
	q.Set("state", state)
	q.Set("nonce", nonce)
	q.Set("code_challenge", oidcPKCEChallenge(verifier))
	q.Set("code_challenge_method", "S256")
	authorize.RawQuery = q.Encode()
	http.Redirect(w, r, authorize.String(), http.StatusFound)
}

func (o *oidcAuth) handleCallback(w http.ResponseWriter, r *http.Request) {
	state := r.URL.Query().Get("state")
	code := r.URL.Query().Get("code")

	clearStateCookie(w, BasePath(o.cfg.PublicURL))
	if !stateCookieMatches(r, state) {
		http.Error(w, "invalid state", http.StatusBadRequest)
		return
	}
	st, stateOK := o.consumeState(state)
	if !stateOK {
		st, stateOK = claimElsewhere(o.self, o.claim, state)
	}
	if !stateOK || st.nonce == "" || st.verifier == "" {
		http.Error(w, "invalid state", http.StatusBadRequest)
		return
	}

	idToken, err := o.exchangeCode(code, st.verifier)
	if err != nil {
		http.Error(w, "token exchange failed", http.StatusBadGateway)
		return
	}
	login, sub, err := o.identity(idToken, st.nonce)
	if err != nil || !grants.allowsUser("oidc:"+sub, login) {
		http.Error(w, "this account may not sign in", http.StatusForbidden)
		return
	}

	token := sessions.create(login, "oidc:"+sub)
	http.SetCookie(w, &http.Cookie{
		Name:     "xray_session",
		Value:    token,
		Path:     BasePath(o.cfg.PublicURL) + "/",
		MaxAge:   86400,
		HttpOnly: true,
		Secure:   true,
		SameSite: http.SameSiteLaxMode,
	})
	http.Redirect(w, r, uiCallbackRedirect(st.uiOrigin, token, BasePath(o.cfg.PublicURL)), http.StatusFound)
}

func (o *oidcAuth) discovery() (oidcDiscovery, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.disc.AuthorizationEndpoint != "" {
		return o.disc, nil
	}
	if o.cfg.Issuer == "" {
		return oidcDiscovery{}, fmt.Errorf("no OIDC issuer")
	}
	if err := CheckOIDCIssuer(o.cfg.Issuer); err != nil {
		return oidcDiscovery{}, err
	}
	resp, err := oidcHTTP.Get(o.cfg.Issuer + "/.well-known/openid-configuration")
	if err != nil {
		return oidcDiscovery{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return oidcDiscovery{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return oidcDiscovery{}, fmt.Errorf("OIDC discovery returned %d", resp.StatusCode)
	}
	var d oidcDiscovery
	if err := json.Unmarshal(body, &d); err != nil {
		return oidcDiscovery{}, err
	}
	if strings.TrimRight(d.Issuer, "/") != o.cfg.Issuer {
		return oidcDiscovery{}, fmt.Errorf("discovery issuer %q does not match --oidc-issuer", d.Issuer)
	}
	if d.AuthorizationEndpoint == "" || d.TokenEndpoint == "" || d.JWKSURI == "" {
		return oidcDiscovery{}, fmt.Errorf("OIDC discovery is missing an endpoint")
	}
	for _, endpoint := range []string{d.AuthorizationEndpoint, d.TokenEndpoint, d.JWKSURI} {
		if err := checkOIDCURL(endpoint); err != nil {
			return oidcDiscovery{}, fmt.Errorf("OIDC discovery endpoint: %w", err)
		}
	}
	o.disc = d
	return d, nil
}

func (o *oidcAuth) exchangeCode(code, verifier string) (string, error) {
	disc, err := o.discovery()
	if err != nil {
		return "", err
	}
	resp, err := oidcHTTP.PostForm(disc.TokenEndpoint, url.Values{
		"client_id":     {o.cfg.ClientID},
		"client_secret": {o.cfg.ClientSecret},
		"code":          {code},
		"redirect_uri":  {o.callbackURL()},
		"grant_type":    {"authorization_code"},
		"code_verifier": {verifier},
	})
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	var tok struct {
		IDToken   string `json:"id_token"`
		Error     string `json:"error"`
		ErrorDesc string `json:"error_description"`
	}
	if err := json.Unmarshal(body, &tok); err != nil {
		return "", err
	}
	if tok.Error != "" {
		return "", fmt.Errorf("OIDC token error: %s — %s", tok.Error, tok.ErrorDesc)
	}
	if tok.IDToken == "" {
		return "", fmt.Errorf("no id_token in response")
	}
	return tok.IDToken, nil
}

// identity verifies the ID token signature against the issuer JWKS and checks
// issuer, audience, expiry, nonce, azp, subject and, when configured, the
// required group. nonce is the value sent on the authorize request; an empty
// nonce skips that check, for tests that do not run a login.
func (o *oidcAuth) identity(idToken, nonce string) (string, string, error) {
	disc, err := o.discovery()
	if err != nil {
		return "", "", err
	}
	claims := jwt.MapClaims{}
	tok, err := jwt.ParseWithClaims(idToken, claims, o.keyFunc, jwt.WithValidMethods([]string{
		"RS256", "RS384", "RS512", "ES256", "ES384", "ES512",
	}), jwt.WithIssuer(disc.Issuer), jwt.WithAudience(o.cfg.ClientID), jwt.WithExpirationRequired())
	if err != nil || !tok.Valid {
		return "", "", fmt.Errorf("id_token rejected")
	}
	if nonce != "" {
		got, _ := claims["nonce"].(string)
		if got != nonce {
			return "", "", fmt.Errorf("id_token nonce mismatch")
		}
	}
	if err := checkOIDCAzp(claims, o.cfg.ClientID); err != nil {
		return "", "", err
	}
	sub, _ := claims["sub"].(string)
	if sub == "" || !isASCII(sub) || strings.IndexFunc(sub, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return "", "", fmt.Errorf("id_token has no usable subject")
	}
	if o.cfg.Group != "" {
		ok, err := claimHasGroup(oidcClaim(claims, o.cfg.GroupsClaim), o.cfg.Group)
		if err != nil || !ok {
			return "", "", fmt.Errorf("account is not in group %s", o.cfg.Group)
		}
	}
	return oidcLoginName(claims, sub), sub, nil
}

func (o *oidcAuth) keyFunc(t *jwt.Token) (any, error) {
	kid, _ := t.Header["kid"].(string)
	key, err := o.publicKey(kid)
	if err != nil {
		return nil, err
	}
	return key, nil
}

func (o *oidcAuth) publicKey(kid string) (crypto.PublicKey, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if key, ok := o.lookupKeyLocked(kid); ok && time.Since(o.keysAt) < time.Hour {
		return key, nil
	}
	if err := o.refreshKeysLocked(); err != nil {
		if key, ok := o.lookupKeyLocked(kid); ok {
			return key, nil
		}
		return nil, err
	}
	if key, ok := o.lookupKeyLocked(kid); ok {
		return key, nil
	}
	return nil, fmt.Errorf("no JWKS key for kid %q", kid)
}

func (o *oidcAuth) lookupKeyLocked(kid string) (crypto.PublicKey, bool) {
	if kid != "" {
		key, ok := o.keys[kid]
		return key, ok
	}
	if len(o.keys) == 1 {
		for _, key := range o.keys {
			return key, true
		}
	}
	return nil, false
}

func (o *oidcAuth) refreshKeysLocked() error {
	if o.disc.JWKSURI == "" {
		return fmt.Errorf("no JWKS URI")
	}
	resp, err := oidcHTTP.Get(o.disc.JWKSURI)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("JWKS returned %d", resp.StatusCode)
	}
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal(body, &set); err != nil {
		return err
	}
	next := make(map[string]crypto.PublicKey)
	for _, raw := range set.Keys {
		kid, key, err := parseJWK(raw)
		if err != nil || key == nil {
			continue
		}
		next[kid] = key
	}
	if len(next) == 0 {
		return fmt.Errorf("JWKS has no usable keys")
	}
	o.keys = next
	o.keysAt = time.Now()
	return nil
}

func parseJWK(raw json.RawMessage) (string, crypto.PublicKey, error) {
	var k struct {
		Kty string `json:"kty"`
		Kid string `json:"kid"`
		Use string `json:"use"`
		N   string `json:"n"`
		E   string `json:"e"`
		Crv string `json:"crv"`
		X   string `json:"x"`
		Y   string `json:"y"`
	}
	if err := json.Unmarshal(raw, &k); err != nil {
		return "", nil, err
	}
	if k.Use != "" && k.Use != "sig" {
		return k.Kid, nil, nil
	}
	switch k.Kty {
	case "RSA":
		nb, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil {
			return "", nil, err
		}
		eb, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil {
			return "", nil, err
		}
		var e int
		for _, b := range eb {
			e = e<<8 + int(b)
		}
		if e == 0 {
			return "", nil, fmt.Errorf("RSA exponent is zero")
		}
		return k.Kid, &rsa.PublicKey{N: new(big.Int).SetBytes(nb), E: e}, nil
	case "EC":
		var curve elliptic.Curve
		switch k.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return "", nil, fmt.Errorf("unsupported curve %s", k.Crv)
		}
		xb, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil {
			return "", nil, err
		}
		yb, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil {
			return "", nil, err
		}
		return k.Kid, &ecdsa.PublicKey{Curve: curve, X: new(big.Int).SetBytes(xb), Y: new(big.Int).SetBytes(yb)}, nil
	default:
		return k.Kid, nil, nil
	}
}

// oidcClaim returns a top-level claim, or the value at a dotted path such as
// realm_access.roles. A top-level claim whose name contains a dot wins.
func oidcClaim(claims jwt.MapClaims, path string) any {
	if path == "" {
		return nil
	}
	if v, ok := claims[path]; ok {
		return v
	}
	if !strings.Contains(path, ".") {
		return nil
	}
	var cur any = claims
	for _, part := range strings.Split(path, ".") {
		if part == "" {
			return nil
		}
		m, ok := asStringMap(cur)
		if !ok {
			return nil
		}
		v, exists := m[part]
		if !exists {
			return nil
		}
		cur = v
	}
	return cur
}

func asStringMap(v any) (map[string]any, bool) {
	switch m := v.(type) {
	case map[string]any:
		return m, true
	case jwt.MapClaims:
		return map[string]any(m), true
	default:
		return nil, false
	}
}

func claimHasGroup(v any, want string) (bool, error) {
	switch g := v.(type) {
	case string:
		return g == want, nil
	case []any:
		for _, item := range g {
			s, ok := item.(string)
			if !ok {
				return false, fmt.Errorf("groups claim holds a non-string")
			}
			if s == want {
				return true, nil
			}
		}
		return false, nil
	case []string:
		for _, s := range g {
			if s == want {
				return true, nil
			}
		}
		return false, nil
	case nil:
		return false, fmt.Errorf("groups claim missing")
	default:
		return false, fmt.Errorf("groups claim has the wrong type")
	}
}

// checkOIDCAzp requires azp to name this client when aud has several values.
// A present azp must name this client even with a single audience.
func checkOIDCAzp(claims jwt.MapClaims, clientID string) error {
	auds := oidcAudiences(claims["aud"])
	azp, _ := claims["azp"].(string)
	if len(auds) > 1 {
		if azp != clientID {
			return fmt.Errorf("id_token azp mismatch")
		}
		return nil
	}
	if azp != "" && azp != clientID {
		return fmt.Errorf("id_token azp mismatch")
	}
	return nil
}

func oidcAudiences(v any) []string {
	switch a := v.(type) {
	case string:
		return []string{a}
	case []string:
		return a
	case []any:
		out := make([]string, 0, len(a))
		for _, item := range a {
			s, ok := item.(string)
			if !ok {
				return nil
			}
			out = append(out, s)
		}
		return out
	default:
		return nil
	}
}

func oidcLoginName(claims jwt.MapClaims, sub string) string {
	for _, key := range []string{"preferred_username", "email", "name"} {
		if s, ok := claims[key].(string); ok && s != "" {
			return s
		}
	}
	return sub
}
