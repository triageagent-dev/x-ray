package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
)

// runServeSnapshots is the read-only Mode B server: it serves the
// recall MCP read tools over per-project graphs loaded from offline snapshots,
// with semantic routing and idle-TTL eviction. It NEVER embeds nodes — snapshots
// carry their vectors — so the embedder is used only to embed queries (search
// and routing). Repos are baked into snapshots by `xray graph snapshot`; there is
// no -repo flag and no update/reindex control plane (snapshots are immutable).
// snapshotServer is a built serve-snapshots server: its handler, ready to
// listen, and what it must close.
type snapshotServer struct {
	handler http.Handler
	addr    string
	tls     *tls.Config // nil: plain HTTP
	health  string      // address of a listener with /healthz alone; "" for none
	reg     *engine.Registry
	logger  zerolog.Logger
	close   func()
}

func runServeSnapshots(argv []string) error {
	ctx := context.Background()
	s, err := buildServeSnapshots(ctx, argv)
	if err != nil {
		return err
	}
	defer s.close()
	// A slow client cannot hold a connection open by trickling its headers, and
	// idle keep-alives are closed (audit T9). No ReadTimeout or WriteTimeout:
	// the MCP event stream and the /ws feed are long-lived by design.
	srv := &http.Server{Addr: s.addr, Handler: s.handler, TLSConfig: s.tls, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	if s.health != "" {
		// The kubelet shows no client certificate, so its probe has a port of its
		// own, which answers this one path and tells nothing.
		hl, err := net.Listen("tcp", s.health)
		if err != nil {
			return fmt.Errorf("-health-addr: %w", err)
		}
		hs := &http.Server{Handler: healthOnly(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
		go func() { _ = hs.Serve(hl) }()
		defer hs.Close()
	}

	// Graceful shutdown: on SIGINT/SIGTERM, flush every dirty worked copy back to
	// its snapshot so edits made since the last eviction survive the restart.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		s.logger.Info().Msg("shutdown: flushing dirty worked copies")
		s.reg.FlushAll(ctx)
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	listen := srv.ListenAndServe
	if s.tls != nil {
		listen = func() error { return srv.ListenAndServeTLS("", "") }
	}
	if err := listen(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func healthOnly() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	return mux
}

// buildServeSnapshots parses the flags and assembles the server without
// listening, so a test can serve the same handler (the tenant isolation suite).
func buildServeSnapshots(ctx context.Context, argv []string) (_ *snapshotServer, err error) {
	m := &mapServer{snapshotOptions: parseSnapshotOptions(argv)}
	defer func() {
		if err != nil {
			m.closeAll()
		}
	}()
	if m.snapDir == "" && m.storeKind != "cells" {
		return nil, fmt.Errorf("-snapshot-dir is required (build snapshots with `xray graph snapshot`); with -store cells maps may come from mental_map cells instead")
	}
	m.logger = newLogger(m.logLevel)
	if err := m.loadTLS(); err != nil {
		return nil, err
	}
	if m.keys, err = loadSnapshotKeys(m.keyPath, m.recipient); err != nil {
		return nil, err
	}
	if err := m.setGuard(); err != nil {
		return nil, err
	}
	if err := m.openRegistry(ctx); err != nil {
		return nil, err
	}
	accessBackend, err := m.openStore()
	if err != nil {
		return nil, err
	}
	if err := m.openAccess(ctx, accessBackend); err != nil {
		return nil, err
	}
	m.setMemory()
	if err := m.loadMaps(ctx); err != nil {
		return nil, err
	}
	m.startBackground(ctx)

	mux := http.NewServeMux()
	m.mountMCP(ctx, mux)
	if m.access != nil {
		if err := m.mountTenants(ctx, mux); err != nil {
			return nil, err
		}
	}
	m.mountPages(mux)

	totalNodes, totalEdges := m.reg.Totals()
	m.logger.Info().
		Str("addr", m.addr).Int("snapshots", m.registered).
		Int("totalNodes", totalNodes).Int("totalEdges", totalEdges).
		Int("graphTTLMin", m.graphTTLMin).Int("routeFanout", m.fanout).
		Bool("writable", m.writable).Str("skillsMap", m.skillsMap).
		Str("memoryMap", m.memoryMap).Bool("remember", m.plainMemory != nil).
		Msg("serving from snapshots; embedder used for queries only")

	var root http.Handler = mux
	if m.requireToken {
		root = authOnly(m.access, mux)
		m.logger.Info().Msg("auth mode: every route needs an agent token except /healthz")
	}
	return &snapshotServer{handler: httpguard.Wrap(capBody(root), m.guard), addr: m.addr, tls: m.tls, health: m.healthAddr, reg: m.reg, logger: m.logger, close: m.closeAll}, nil
}

// maxRequestBytes caps a request body. An MCP call carries one tool call; the
// largest is a note, capped below it (mcpserver.MaxNoteBytes), so 1 MiB leaves
// room and stops one agent from feeding the server unbounded bodies (audit T9).
const maxRequestBytes = 1 << 20

func capBody(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil && !isMapUpload(r) {
			r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
		}
		h.ServeHTTP(w, r)
	})
}

// loopbackHost reports whether an -allowed-hosts entry (a host, with or without
// a port) names this machine only: localhost or a loopback address.
func loopbackHost(h string) bool {
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	}
	h = strings.Trim(h, "[]")
	if strings.EqualFold(h, "localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}
