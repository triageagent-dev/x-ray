package mapregistry

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/google"
)

// WorkloadCredential is the source credential that means the server's own identity.
// Nothing else ever uses it for a tenant.
const WorkloadCredential = "workload"

// ErrUnavailable is all that a caller learns of a registry that did not give the
// file. What it answered is for the server's log: a tenant must not find out through
// the server which repositories exist.
var ErrUnavailable = errors.New("the registry does not give this map: it is not there, or this server may not read it")

// unavailable keeps the registry's answer for the log.
type unavailable struct{ detail error }

func (u unavailable) Error() string        { return ErrUnavailable.Error() }
func (u unavailable) Is(target error) bool { return target == ErrUnavailable }

// Detail is what a failed Fetch has for the server's log.
func Detail(err error) error {
	var u unavailable
	if errors.As(err, &u) {
		return u.detail
	}
	return err
}

// namesRegistry reports whether the first part of a reference is a registry, by the
// library's own rule; without one the library takes Docker Hub.
func namesRegistry(s string) bool {
	host, _, ok := strings.Cut(s, "/")
	return ok && (host == "localhost" || strings.ContainsAny(host, ".:"))
}

// The names of the OCI distribution specification. The library takes more, "a/../b"
// among it, and a registry may resolve that to a repository outside the source.
var (
	hostRE = regexp.MustCompile(`^([a-zA-Z0-9]([a-zA-Z0-9.-]*[a-zA-Z0-9])?|\[[0-9a-fA-F:.]+\])(:[0-9]{1,5})?$`)
	repoRE = regexp.MustCompile(`^[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*(/[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*)*$`)
)

func strict(r name.Repository) error {
	if !hostRE.MatchString(r.RegistryStr()) || !repoRE.MatchString(r.RepositoryStr()) {
		return fmt.Errorf("%.200q is not the name of a repository", r.Name())
	}
	return nil
}

// ParseRepository reads a map source's repository and returns it as it is compared.
func ParseRepository(s string) (name.Repository, error) {
	s = strings.TrimSpace(s)
	if !namesRegistry(s) || strings.Contains(s, "@") {
		return name.Repository{}, fmt.Errorf("%q is not a repository with its registry, e.g. ghcr.io/acme/maps", s)
	}
	r, err := name.NewRepository(s)
	if err != nil {
		return name.Repository{}, fmt.Errorf("%q is not a repository: %w", s, err)
	}
	return r, strict(r)
}

// ParseReference reads a reference to a map: a repository with its registry, and a
// digest. A tag is refused, since it can move.
func ParseReference(s string) (name.Digest, error) {
	s = strings.TrimSpace(s)
	if !namesRegistry(s) || !strings.Contains(s, "@") {
		return name.Digest{}, fmt.Errorf("%.200q is not a reference by digest, e.g. ghcr.io/acme/maps@sha256:...", s)
	}
	d, err := name.NewDigest(s)
	if err != nil {
		return name.Digest{}, fmt.Errorf("%.200q is not a reference by digest: %w", s, err)
	}
	return d, strict(d.Context())
}

// Within reports whether ref lies in repository source or below it.
func Within(source name.Repository, ref name.Digest) bool {
	if !strings.EqualFold(source.RegistryStr(), ref.Context().RegistryStr()) {
		return false
	}
	s, r := source.RepositoryStr(), ref.Context().RepositoryStr()
	return r == s || strings.HasPrefix(r, s+"/")
}

// Client pulls tenants' maps with the login each source names.
type Client struct {
	dir  string // docker configs, <credential>.json
	base http.RoundTripper
}

// fetchTime bounds one pull.
const fetchTime = 2 * time.Minute

// NewClient returns a client that reads logins from dir, "" for none.
func NewClient(dir string) *Client { return &Client{dir: dir, base: guarded(nil, forbidden)} }

// NewClientForTest is a client that also calls loopback addresses and trusts cfg.
func NewClientForTest(dir string, cfg *tls.Config) *Client {
	return &Client{dir: dir, base: guarded(cfg, func(netip.Addr) bool { return false })}
}

var credentialRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

// ValidCredential reports whether s can name a login. It is a file name.
func ValidCredential(s string) bool { return s == "" || credentialRE.MatchString(s) }

// Fetch returns the file ref names. Errors are ErrTooLarge, ErrNotAMap, a problem
// with the login here, or ErrUnavailable for everything about the registry.
func (c *Client) Fetch(ctx context.Context, credential string, ref name.Digest, maxBytes int64) ([]byte, error) {
	keys, err := c.login(credential, ref.Context().RegistryStr())
	if err != nil {
		return nil, unavailable{err}
	}
	ctx, cancel := context.WithTimeout(ctx, fetchTime)
	defer cancel()
	b, err := Pull(ctx, ref, maxBytes, keys, c.base)
	if err != nil && !errors.Is(err, ErrTooLarge) && !errors.Is(err, ErrNotAMap) {
		return nil, unavailable{err}
	}
	return b, err
}

// oneLogin is the login for one registry and for no other.
type oneLogin struct {
	registry string
	auth     authn.Authenticator
}

func (o oneLogin) Resolve(r authn.Resource) (authn.Authenticator, error) {
	if strings.EqualFold(r.RegistryStr(), o.registry) {
		return o.auth, nil
	}
	return authn.Anonymous, nil
}

// login never falls back to another identity: a source whose login is missing fails.
func (c *Client) login(credential, registry string) (authn.Keychain, error) {
	switch {
	case credential == "":
		return oneLogin{registry, authn.Anonymous}, nil
	case credential == WorkloadCredential:
		return google.Keychain, nil
	case !ValidCredential(credential):
		return nil, fmt.Errorf("%q is not the name of a login", credential)
	case c.dir == "":
		return nil, fmt.Errorf("the login %q needs -map-credentials-dir", credential)
	}
	b, err := os.ReadFile(filepath.Join(c.dir, credential+".json"))
	if err != nil {
		return nil, fmt.Errorf("the login %q: %w", credential, err)
	}
	var cfg struct {
		Auths map[string]authn.AuthConfig `json:"auths"`
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		return nil, fmt.Errorf("the login %q is not a docker config", credential) // the error could quote it
	}
	for host, a := range cfg.Auths {
		host = strings.TrimPrefix(strings.TrimPrefix(host, "https://"), "http://")
		host, _, _ = strings.Cut(host, "/")
		if r, err := name.NewRegistry(host); err == nil && strings.EqualFold(r.RegistryStr(), registry) {
			return oneLogin{registry, authn.FromConfig(a)}, nil
		}
	}
	return nil, fmt.Errorf("the login %q has none for %s", credential, registry)
}

// httpsOnly refuses every other scheme, on each request: also one to a token service
// or after a redirect. The registry library takes plain HTTP by itself for private
// addresses and for localhost.
type httpsOnly struct{ base http.RoundTripper }

func (t httpsOnly) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "https" {
		return nil, fmt.Errorf("%s://%s is not https", r.URL.Scheme, r.URL.Host)
	}
	return t.base.RoundTrip(r)
}

// guarded is a transport for addresses that a tenant or a registry names. It looks at
// the address it is about to call, after the name is resolved. It uses no proxy: a
// proxy would make the call, and nothing would be checked.
func guarded(cfg *tls.Config, refuse func(netip.Addr) bool) http.RoundTripper {
	d := &net.Dialer{Timeout: 10 * time.Second, Control: func(_, address string, _ syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err != nil {
			return err
		}
		if refuse(ap.Addr()) {
			return fmt.Errorf("%s is not an address a registry may have", ap.Addr())
		}
		return nil
	}}
	if cfg == nil {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	cfg = cfg.Clone() // the transport changes it
	return httpsOnly{&http.Transport{
		DialContext: d.DialContext, TLSClientConfig: cfg, ForceAttemptHTTP2: true,
		TLSHandshakeTimeout: 10 * time.Second, ResponseHeaderTimeout: 30 * time.Second,
		IdleConnTimeout: 30 * time.Second, MaxIdleConns: 10,
	}}
}

var (
	nat64    = netip.MustParsePrefix("64:ff9b::/96")
	metadata = netip.MustParseAddr("fd00:ec2::254") // a cloud's metadata service, on a private address
)

// forbidden is an address that is this machine, or a service only it should reach.
func forbidden(a netip.Addr) bool {
	a = a.Unmap().WithZone("")
	if nat64.Contains(a) {
		b := a.As16()
		a = netip.AddrFrom4([4]byte(b[12:]))
	}
	return !a.IsValid() || a.IsLoopback() || a.IsUnspecified() || a.IsLinkLocalUnicast() || a.IsMulticast() ||
		a == metadata || a == netip.AddrFrom4([4]byte{255, 255, 255, 255}) || (a.Is4() && a.As4()[0] == 0)
}
