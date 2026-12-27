package httpguard

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// certCheck is how often a new connection looks for renewed certificate files.
const certCheck = 10 * time.Second

// certFiles is a folder laid out as a cert-manager Secret mounts: tls.crt and
// tls.key, and ca.crt, the authority the other side's certificate must be from.
type certFiles struct {
	dir    string
	client bool // the caller must show a certificate signed by ca.crt

	mu      sync.Mutex
	checked time.Time
	stamp   string
	cur     *tls.Config
	onError func(error)
}

// ServerTLS serves the certificate in dir and follows its renewal without a
// restart. With clientCert a caller must show a certificate signed by ca.crt, so
// the hop is mutual TLS. A renewal that cannot be read is given to onError, and
// the certificate already loaded stays in use.
func ServerTLS(dir string, clientCert bool, onError func(error)) (*tls.Config, error) {
	f := &certFiles{dir: dir, client: clientCert, onError: onError}
	cfg, stamp, err := f.load()
	if err != nil {
		return nil, err
	}
	f.cur, f.stamp, f.checked = cfg, stamp, time.Now()
	return &tls.Config{
		MinVersion:         cfg.MinVersion,
		NextProtos:         cfg.NextProtos,
		ClientAuth:         cfg.ClientAuth,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return f.config(), nil },
	}, nil
}

func (f *certFiles) config() *tls.Config {
	f.mu.Lock()
	defer f.mu.Unlock()
	if time.Since(f.checked) < certCheck {
		return f.cur
	}
	f.checked = time.Now()
	if stamp, err := f.stat(); err == nil && stamp == f.stamp {
		return f.cur
	}
	cfg, stamp, err := f.load()
	if err != nil {
		if f.onError != nil {
			f.onError(err)
		}
		return f.cur
	}
	f.cur, f.stamp = cfg, stamp
	return f.cur
}

func (f *certFiles) names() []string {
	if f.client {
		return []string{"tls.crt", "tls.key", "ca.crt"}
	}
	return []string{"tls.crt", "tls.key"}
}

func (f *certFiles) stat() (string, error) {
	out := ""
	for _, n := range f.names() {
		fi, err := os.Stat(filepath.Join(f.dir, n))
		if err != nil {
			return "", err
		}
		out += fmt.Sprintf("%d/%d;", fi.ModTime().UnixNano(), fi.Size())
	}
	return out, nil
}

func (f *certFiles) load() (*tls.Config, string, error) {
	stamp, err := f.stat() // before the read: a change in between is seen next time
	if err != nil {
		return nil, "", err
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(f.dir, "tls.crt"), filepath.Join(f.dir, "tls.key"))
	if err != nil {
		return nil, "", err
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}, NextProtos: []string{"h2", "http/1.1"}}
	if f.client {
		pool, err := caPool(f.dir)
		if err != nil {
			return nil, "", err
		}
		cfg.ClientCAs, cfg.ClientAuth = pool, tls.RequireAndVerifyClientCert
	}
	return cfg, stamp, nil
}

func caPool(dir string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s holds no certificate", filepath.Join(dir, "ca.crt"))
	}
	return pool, nil
}

// ClientTLS is the other side: it trusts ca.crt of dir and shows tls.crt when dir
// has one.
func ClientTLS(dir string) (*tls.Config, error) {
	pool, err := caPool(dir)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
	if _, err := os.Stat(filepath.Join(dir, "tls.crt")); err == nil {
		cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}
