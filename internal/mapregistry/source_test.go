package mapregistry

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

const digest = "@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func TestWithin(t *testing.T) {
	src, err := ParseRepository(" ghcr.io/acme/maps ")
	if err != nil {
		t.Fatal(err)
	}
	for ref, want := range map[string]bool{
		"ghcr.io/acme/maps": true, "ghcr.io/acme/maps/docs": true, "GHCR.IO/acme/maps": true,
		"ghcr.io/acme/maps-old": false, "ghcr.io/acme": false, "ghcr.io/other/acme/maps": false,
		"ghcr.io.evil.com/acme/maps": false, "evil.com/ghcr.io/acme/maps": false, "ghcr.io:444/acme/maps": false,
	} {
		d, err := ParseReference(ref + digest)
		if err != nil {
			t.Fatalf("%s: %v", ref, err)
		}
		if Within(src, d) != want {
			t.Errorf("%s: %v", ref, !want)
		}
	}
}

func TestParseReference_ByDigestAndWithItsRegistry(t *testing.T) {
	for _, bad := range []string{"", "ghcr.io/acme/maps", "ghcr.io/acme/maps:v1", "acme/maps" + digest, "ghcr.io/acme/maps@sha256:abc",
		"https://ghcr.io/acme/maps" + digest, "ghcr.io/../maps" + digest, "ghcr.io/acme/maps/../../other/maps" + digest, "ghcr.io/acme/maps/./x" + digest,
		"ghcr.io/acme//maps" + digest, "ghcr.io/acme/maps/" + digest, "ghcr.io/acme/maps/%2e%2e/x" + digest, "user:pass@ghcr.io/acme/maps" + digest, "ghcr.io" + digest} {
		if d, err := ParseReference(bad); err == nil {
			t.Errorf("%q was taken as %s", bad, d)
		}
	}
	for _, bad := range []string{"", "ghcr.io", "ghcr.io/", "acme/maps", "ghcr.io/acme/maps" + digest, "ghcr.io/acme/maps:v1"} {
		if r, err := ParseRepository(bad); err == nil {
			t.Errorf("source %q was taken as %s", bad, r)
		}
	}
}

func TestForbiddenAddresses(t *testing.T) {
	for a, want := range map[string]bool{
		"127.0.0.1": true, "127.9.9.9": true, "::1": true, "::ffff:127.0.0.1": true, "0.0.0.0": true, "0.1.2.3": true, "::": true,
		"169.254.169.254": true, "::ffff:169.254.169.254": true, "64:ff9b::a9fe:a9fe": true, "fe80::1": true, "fe80::1%en0": true, "fd00:ec2::254": true,
		"224.0.0.1": true, "255.255.255.255": true,
		"10.0.0.5": false, "192.168.1.5": false, "140.82.112.33": false, "fd00::5": false, "2606:50c0::1": false, "64:ff9b::8c52:7021": false,
	} {
		if forbidden(netip.MustParseAddr(a)) != want {
			t.Errorf("%s: %v", a, !want)
		}
	}
}

// secure is a registry over HTTPS that wants user:pass, and what it was sent.
type secure struct {
	host string
	tls  *tls.Config
	mu   sync.Mutex
	auth []string // the Authorization of each request
}

func newSecure(t *testing.T, wrap func(http.Handler) http.Handler) *secure {
	t.Helper()
	s := &secure{}
	h := registry.New()
	if wrap != nil {
		h = wrap(h)
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.auth = append(s.auth, r.Header.Get("Authorization"))
		s.mu.Unlock()
		if u, p, _ := r.BasicAuth(); u != "user" || p != "pass" {
			w.Header().Set("WWW-Authenticate", `Basic realm="maps"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	s.host, s.tls = strings.TrimPrefix(srv.URL, "https://"), &tls.Config{RootCAs: pool}
	return s
}

func login(t *testing.T, dir, file, host string) {
	t.Helper()
	b := fmt.Sprintf(`{"auths":{%q:{"auth":%q}}}`, host, base64.StdEncoding.EncodeToString([]byte("user:pass")))
	if err := os.WriteFile(filepath.Join(dir, file+".json"), []byte(b), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (s *secure) push(t *testing.T, dir string) name.Digest {
	t.Helper()
	tag, err := name.NewTag(s.host + "/acme/maps:docs")
	if err != nil {
		t.Fatal(err)
	}
	keys, err := NewClientForTest(dir, s.tls).login("acme", s.host)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := Push(context.Background(), tag, []byte("the map"), remote.WithAuthFromKeychain(keys), remote.WithTransport(NewClientForTest(dir, s.tls).base))
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func TestFetch_UsesOnlyTheLoginTheSourceNames(t *testing.T) {
	ctx, dir, s := context.Background(), t.TempDir(), newSecure(t, nil)
	login(t, dir, "acme", s.host)
	login(t, dir, "elsewhere", "other.example.com")
	ref := s.push(t, dir)

	// The server's own docker config would open the registry; it must not be used.
	own := t.TempDir()
	login(t, own, "config", s.host)
	t.Setenv("DOCKER_CONFIG", own)

	c := NewClientForTest(dir, s.tls)
	if b, err := c.Fetch(ctx, "acme", ref, 100); err != nil || string(b) != "the map" {
		t.Fatalf("%q %v", b, Detail(err))
	}
	s.auth = nil
	for _, credential := range []string{"", "elsewhere", "missing", "../acme"} {
		_, err := c.Fetch(ctx, credential, ref, 100)
		if !errors.Is(err, ErrUnavailable) || err.Error() != ErrUnavailable.Error() {
			t.Errorf("login %q: %v", credential, err)
		}
	}
	for _, a := range s.auth {
		if a != "" {
			t.Errorf("a login was sent that no source names: %s", a)
		}
	}
	missing := ref.Context().Digest("sha256:" + strings.Repeat("a", 64))
	_, gone := c.Fetch(ctx, "acme", missing, 100)
	_, closed := c.Fetch(ctx, "", ref, 100)
	if gone.Error() != closed.Error() {
		t.Errorf("a missing map and a closed repository are told apart: %v, %v", gone, closed)
	}
}

func TestFetch_RefusesOtherAddressesAndPlainHTTP(t *testing.T) {
	ctx := context.Background()
	hits := 0
	plain := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits++ }))
	t.Cleanup(plain.Close)
	d, err := ParseReference(strings.TrimPrefix(plain.URL, "http://") + "/acme/maps" + digest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewClientForTest("", nil).Fetch(ctx, "", d, 100); err == nil || hits != 0 {
		t.Errorf("a registry over plain HTTP: %v, %d requests", Detail(err), hits)
	}
	if _, err := NewClient("").Fetch(ctx, "", d, 100); err == nil || !strings.Contains(Detail(err).Error(), "not an address a registry may have") {
		t.Errorf("loopback: %v", Detail(err))
	}

	// The file is redirected to a plain address, the sign-in to another one.
	dir := t.TempDir()
	redirect := false
	s := newSecure(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if redirect && r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/blobs/") {
				http.Redirect(w, r, plain.URL+"/latest/meta-data", http.StatusTemporaryRedirect)
				return
			}
			h.ServeHTTP(w, r)
		})
	})
	login(t, dir, "acme", s.host)
	ref := s.push(t, dir)
	redirect = true
	if _, err := NewClientForTest(dir, s.tls).Fetch(ctx, "acme", ref, 100); err == nil || hits != 0 {
		t.Errorf("a redirect to plain HTTP: %v, %d requests", Detail(err), hits)
	}
	realm := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="`+plain.URL+`/token",service="x"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(realm.Close)
	pool := x509.NewCertPool()
	pool.AddCert(realm.Certificate())
	d, _ = ParseReference(strings.TrimPrefix(realm.URL, "https://") + "/acme/maps" + digest)
	if _, err := NewClientForTest("", &tls.Config{RootCAs: pool}).Fetch(ctx, "", d, 100); err == nil || hits != 0 {
		t.Errorf("a token service over plain HTTP: %v, %d requests", Detail(err), hits)
	}
}

// A registry's name has no case; the docker config may spell it another way.
func TestLogin_AnySpellingOfTheRegistry(t *testing.T) {
	dir := t.TempDir()
	login(t, dir, "acme", "ghcr.io")
	for _, ref := range []string{"ghcr.io/acme/maps", "GHCR.IO/acme/maps"} {
		d, err := ParseReference(ref + digest)
		if err != nil {
			t.Fatal(err)
		}
		keys, err := NewClient(dir).login("acme", d.Context().RegistryStr())
		if err != nil {
			t.Fatal(err)
		}
		a, _ := keys.Resolve(d.Context())
		if c, _ := a.Authorization(); c.Username != "user" {
			t.Errorf("%s: no login", ref)
		}
	}
}
