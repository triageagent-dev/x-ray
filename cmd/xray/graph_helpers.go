package main

// Helpers shared by the recall subcommands. Deliberately UNTAGGED: the
// snapshot-serving, servicemap, hook-client and install modes are CGO-free, and
// keeping these next to the CGO-only `serve` would drag the whole recall CLI
// behind the cgo build tag (which is what used to break `CGO_ENABLED=0 go build
// ./...`).

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/embedder"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/httpguard"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
)

// Snapshot key flags, shared by every subcommand that reads or writes a
// <label>.graph.gob.gz (see internal/engine/snapshotkeys.go for the model).
// Both default from the environment so a pod gets them from a Secret mount and
// an env var, never from an args list visible in `kubectl describe`.
const (
	envSnapshotKey       = "XRAY_SNAPSHOT_KEY"
	envSnapshotRecipient = "XRAY_SNAPSHOT_RECIPIENT"
)

// snapshotKeyFlag registers -snapshot-key on fs: the age identity file that
// opens encrypted snapshots. The key READS — it never encrypts a plaintext or
// new file; a map it read encrypted is re-encrypted to it on flush.
func snapshotKeyFlag(fs *flag.FlagSet) *string {
	return fs.String("snapshot-key", os.Getenv(envSnapshotKey), "age identity file (from `xray graph keygen`) that opens encrypted snapshots; maps read encrypted stay encrypted on flush, everything else stays plaintext. Default $"+envSnapshotKey)
}

// snapshotRecipientFlag registers -snapshot-recipient on fs: the public key
// every written snapshot is encrypted to. The recipient WRITES — it is the
// only thing that turns a plaintext or new map into an encrypted one, and it
// never holds the secret, which is the shape a map-building CI job wants.
func snapshotRecipientFlag(fs *flag.FlagSet) *string {
	return fs.String("snapshot-recipient", os.Getenv(envSnapshotRecipient), "age public key (age1…) to encrypt every written snapshot to; empty = plaintext for new and plaintext-loaded maps. Default $"+envSnapshotRecipient)
}

// Access flags, shared by both servers (see internal/httpguard). The token is
// read from a file named by a flag or $XRAY_AUTH_TOKEN_FILE, never passed as a
// value, for the same reason as the snapshot key: args show in `ps` and in
// `kubectl describe`. Clients (the update/status/build subcommands and the
// PostToolUse hook) send $XRAY_AUTH_TOKEN.
const (
	envAuthTokenFile = "XRAY_AUTH_TOKEN_FILE"
	envAuthToken     = "XRAY_AUTH_TOKEN"
)

// embedFlags name the embedder. A map is searched with the one it was built with, so
// every command takes the same flags with the same defaults.
type embedFlags struct {
	endpoint, model         *string
	dims, maxChars, maxToks *int
}

func registerEmbedFlags(fs *flag.FlagSet) embedFlags {
	return embedFlags{
		endpoint: fs.String("embedding-endpoint", "http://localhost:8090", "OpenAI-compatible /v1/embeddings endpoint (llama.cpp)"),
		model:    fs.String("embedding-model", "nomic", "embedding model name; a map must be served with the one it was built with"),
		dims:     fs.Int("embedding-dims", 256, "embedding output dimensions (Matryoshka truncation); the same for building and serving"),
		maxChars: fs.Int("embedding-max-input-chars", 8192, "hard cap in bytes on a text before embedding; the same for building and serving. Set it below the model's token window x ~3.5"),
		maxToks:  fs.Int("embedding-max-input-tokens", 0, "the model's input window in tokens (0 = unknown); the same for building and serving. An input over it is cut to the longest prefix that fits, counted by the endpoint's own tokenizer (llama.cpp POST /tokenize). nomic-embed-text-v2-moe reads 512."),
	}
}

func (f embedFlags) open(ctx context.Context, logger zerolog.Logger) (*embedder.Embedder, engine.EmbedFingerprint, error) {
	fp := engine.EmbedFingerprint{Model: *f.model, Dims: *f.dims, MaxInputChars: *f.maxChars, MaxInputTokens: *f.maxToks}
	e, err := index.NewEmbedder(ctx, *f.endpoint, *f.model, *f.dims, *f.maxChars, logger)
	if err != nil {
		return nil, fp, fmt.Errorf("embedder: %w", err)
	}
	e.SetMaxInputTokens(*f.maxToks)
	return e, fp, nil
}

type accessFlags struct {
	tokenFile, allowedHosts, allowedOrigins *string
}

func registerAccessFlags(fs *flag.FlagSet) accessFlags {
	return accessFlags{
		tokenFile:      fs.String("auth-token-file", os.Getenv(envAuthTokenFile), "file holding a bearer token (16+ characters, e.g. `openssl rand -hex 32`) required on every route but /healthz; a browser signs in at /login (the token in a POST body; the cookie holds a session id). Empty = no token. Default $"+envAuthTokenFile),
		allowedHosts:   fs.String("allowed-hosts", "", "comma-separated Host names to accept besides loopback; a loopback -addr accepts only localhost, 127.0.0.1 and ::1 (DNS-rebinding guard), and any entry here turns the check on for other addresses too"),
		allowedOrigins: fs.String("allowed-origins", "", "comma-separated browser origins (scheme://host[:port]) allowed to call the server besides its own; requests from any other origin are refused"),
	}
}

// config builds the access checks for addr, reading the token file at once so
// a missing or short token fails the start rather than the first request, and
// says at startup what an exposed server would otherwise leave unsaid: that
// nobody is asked for a credential.
func (a accessFlags) config(addr string, logger zerolog.Logger) (httpguard.Config, error) {
	return a.configAuth(addr, logger, false)
}

// configAuth is config for a server that checks agent tokens itself (auth
// mode), where "no -auth-token-file" does not mean "nobody is asked".
func (a accessFlags) configAuth(addr string, logger zerolog.Logger, authMode bool) (httpguard.Config, error) {
	cfg := httpguard.Config{Addr: addr, AllowedHosts: splitList(*a.allowedHosts), AllowedOrigins: splitList(*a.allowedOrigins)}
	if *a.tokenFile != "" && authMode {
		// The static token's guard sits outside auth mode and takes /login and
		// the Authorization header for itself, so agent tokens would never be
		// checked: refuse the pair rather than half-work (audit T11).
		return cfg, fmt.Errorf("-auth-token-file and -require-token cannot be combined: with -require-token every route already needs an agent token")
	}
	if *a.tokenFile != "" {
		tok, err := httpguard.LoadToken(*a.tokenFile)
		if err != nil {
			return cfg, err
		}
		cfg.Token = tok
		logger.Info().Str("tokenFile", *a.tokenFile).Msg("access: bearer token required on every route but /healthz")
	} else if !authMode && !httpguard.IsLoopback(addr) {
		logger.Warn().Str("addr", addr).Msg("access: listening beyond loopback with no -auth-token-file — anyone who can reach this address can read every map, and write with -writable")
	}
	return cfg, nil
}

func splitList(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// loadSnapshotKeys turns the two flags into engine.SnapshotKeys.
func loadSnapshotKeys(keyPath, recipient string) (engine.SnapshotKeys, error) {
	return engine.LoadSnapshotKeys(keyPath, recipient)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func newLogger(level string) zerolog.Logger {
	lvl, err := zerolog.ParseLevel(level)
	if err != nil {
		lvl = zerolog.InfoLevel
	}
	// Match the server's console format so logs from both modes of this one
	// binary line up when read together.
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnixMs
	return zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05.000"}).
		Level(lvl).With().Timestamp().Logger()
}
