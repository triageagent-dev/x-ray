package httpguard

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newCA(t *testing.T) testCA {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := x509.ParseCertificate(der)
	return testCA{c, key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue writes tls.crt, tls.key and ca.crt into dir.
func (ca testCA) issue(t *testing.T, dir string, serial int64) {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "x"}, DNSNames: []string{"xray.xray.svc"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tpl, ca.cert, key.Public(), ca.key)
	if err != nil {
		t.Fatal(err)
	}
	kb, _ := x509.MarshalECPrivateKey(key)
	for name, b := range map[string][]byte{"ca.crt": ca.pem, "tls.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), "tls.key": pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb})} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func get(t *testing.T, url string, cfg *tls.Config) (serial int64, err error) {
	t.Helper()
	cfg.ServerName = "xray.xray.svc"
	c := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}, Timeout: 5 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.TLS.PeerCertificates[0].SerialNumber.Int64(), nil
}

func TestServerTLS_OnlyACallerOfItsAuthorityAndRenewedWithoutARestart(t *testing.T) {
	ca, stranger := newCA(t), newCA(t)
	server, caller, other, noCert := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	ca.issue(t, server, 10)
	ca.issue(t, caller, 11)
	stranger.issue(t, other, 12)
	for _, d := range []string{other, noCert} { // both trust the server; neither is trusted by it
		if err := os.WriteFile(filepath.Join(d, "ca.crt"), ca.pem, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var failed error
	f := &certFiles{dir: server, client: true, onError: func(err error) { failed = err }}
	cfg, stamp, err := f.load()
	if err != nil {
		t.Fatal(err)
	}
	f.cur, f.stamp, f.checked = cfg, stamp, time.Now()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return f.config(), nil }}
	srv.StartTLS()
	defer srv.Close()

	client := func(dir string) *tls.Config {
		c, err := ClientTLS(dir)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	if s, err := get(t, srv.URL, client(caller)); err != nil || s != 10 {
		t.Fatalf("a caller of the authority: %d %v", s, err)
	}
	for name, dir := range map[string]string{"no certificate": noCert, "another authority's": other} {
		if _, err := get(t, srv.URL, client(dir)); err == nil {
			t.Errorf("%s was let in", name)
		}
	}

	age := func() { f.mu.Lock(); f.checked = time.Time{}; f.mu.Unlock() }
	ca.issue(t, server, 20)
	age()
	if s, err := get(t, srv.URL, client(caller)); err != nil || s != 20 {
		t.Fatalf("after a renewal: %d %v", s, err)
	}
	if err := os.WriteFile(filepath.Join(server, "tls.crt"), []byte("half a file"), 0o600); err != nil {
		t.Fatal(err)
	}
	age()
	if s, err := get(t, srv.URL, client(caller)); err != nil || s != 20 || failed == nil {
		t.Fatalf("a broken renewal must keep the old certificate and be reported: %d %v, %v", s, err, failed)
	}
}

func TestServerTLS_NeedsItsFiles(t *testing.T) {
	if _, err := ServerTLS(t.TempDir(), true, nil); err == nil {
		t.Fatal("a server without a certificate started")
	}
	dir := t.TempDir()
	newCA(t).issue(t, dir, 1)
	if err := os.WriteFile(filepath.Join(dir, "ca.crt"), []byte("nothing"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ServerTLS(dir, true, nil); err == nil {
		t.Fatal("client certificates are required and nothing says whose")
	}
}
