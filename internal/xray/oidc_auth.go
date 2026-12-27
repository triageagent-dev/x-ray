package xray

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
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
// "groups".
type OIDCOAuthConfig struct {
	Issuer       string
	ClientID     string
	ClientSecret string
	Group        string
	GroupsClaim  string
	PublicURL    string
	// UICallbackOrigins allowlists origins a login may hand the session token
	// to via ?ui= (see resolveUIOrigin). Empty disables the hand-off.
	UICallbackOrigins []string
}

// oidcHTTP bounds discovery, token exchange and JWKS fetches.
var oidcHTTP = &http.Client{Timeout: 10 * time.Second}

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

func (o *oidcAuth) newState(uiOrigin string) string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic("crypto/rand failed: " + err.Error())
	}
	state := hex.EncodeToString(b)
	if o.self != "" {
		state = o.self + "_" + state
	}
	o.statesMu.Lock()
	o.states[state] = loginState{expiresAt: time.Now().Add(10 * time.Minute), uiOrigin: uiOrigin}
	o.statesMu.Unlock()
	return state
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

func (o *oidcAuth) handleLogin(w http.ResponseWriter, r *http.Request) {
	disc, err := o.discovery()
	if err != nil {
		http.Error(w, "OIDC discovery failed", http.StatusBadGateway)
		return
	}
	state := o.newState(resolveUIOrigin(r.URL.Query().Get("ui"), o.cfg.UICallbackOrigins))
	setStateCookie(w, BasePath(o.cfg.PublicURL), state)
	q := url.Values{
		"client_id":     {o.cfg.ClientID},
		"response_type": {"code"},
		"redirect_uri":  {o.callbackURL()},
		"scope":         {"openid profile email groups"},
		"state":         {state},
	}
	http.Redirect(w, r, disc.AuthorizationEndpoint+"?"+q.Encode(), http.StatusFound)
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
	if !stateOK {
		http.Error(w, "invalid state", http.StatusBadRequest)
		return
	}

	idToken, err := o.exchangeCode(code)
	if err != nil {
		http.Error(w, "token exchange failed", http.StatusBadGateway)
		return
	}
	login, sub, err := o.identity(idToken)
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
	o.disc = d
	return d, nil
}

func (o *oidcAuth) exchangeCode(code string) (string, error) {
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
// issuer, audience, expiry, subject and, when configured, the required group.
func (o *oidcAuth) identity(idToken string) (string, string, error) {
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
	sub, _ := claims["sub"].(string)
	if sub == "" || !isASCII(sub) || strings.IndexFunc(sub, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return "", "", fmt.Errorf("id_token has no usable subject")
	}
	if o.cfg.Group != "" {
		ok, err := claimHasGroup(claims[o.cfg.GroupsClaim], o.cfg.Group)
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

func oidcLoginName(claims jwt.MapClaims, sub string) string {
	for _, key := range []string{"preferred_username", "email", "name"} {
		if s, ok := claims[key].(string); ok && s != "" {
			return s
		}
	}
	return sub
}
