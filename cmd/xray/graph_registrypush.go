package main

// `xray graph push -to <repository>`: the map is embedded on this machine and goes
// to an OCI registry, with this person's own registry login (ADR-074). What a
// server needs of it is the reference this prints.

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"

	"filippo.io/age"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/google"
	"github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/mapregistry"
)

type registryPushFlags struct {
	to, recipient, endpoint, model   *string
	noEmbed                          *bool
	dims, maxInputChars, maxInputTok *int
}

func registerRegistryPushFlags(fs *flag.FlagSet) registryPushFlags {
	return registryPushFlags{
		to:            fs.String("to", "", "push the map to this OCI repository, e.g. ghcr.io/acme/maps, and print its reference; with -tenant, give that to a server in a cluster. The map is embedded here first; the login is that of `docker login`. Without a tag the map's name is the tag"),
		noEmbed:       fs.Bool("no-embed", false, "with -to: push the map without vectors"),
		recipient:     fs.String("recipient", "", "with -to: an age public key (age1...) to encrypt the map for; only its private key opens it. With -tenant the server tells the tenant's key, if it has one"),
		endpoint:      fs.String("embedding-endpoint", "http://localhost:8090", "with -to: the local OpenAI-compatible /v1/embeddings endpoint. It must serve the model of the server that will use the map"),
		model:         fs.String("embedding-model", "nomic", "with -to: the model's name at that endpoint"),
		dims:          fs.Int("embedding-dims", 256, "with -to and no -tenant: the server's embedding dimensions; with -tenant the server tells them, and the two limits below"),
		maxInputChars: fs.Int("embedding-max-input-chars", 8192, "with -to and no -tenant: the server's cap on a text, in characters"),
		maxInputTok:   fs.Int("embedding-max-input-tokens", 0, "with -to and no -tenant: the server's cap on a text, in tokens (0 = none)"),
	}
}

// serverInfo is what a tenant's maps route tells of the server.
type serverInfo struct {
	Maps       json.RawMessage  `json:"maps"`
	Model      *engine.MapModel `json:"model"`
	Key        string           `json:"key"`        // maps for the tenant are encrypted with it
	References bool             `json:"references"` // it takes references to a registry
}

// askInfo asks the server at maps, a tenant's maps route.
func askInfo(maps, token string, tlsCfg *tls.Config) (*serverInfo, error) {
	b, err := askServer(http.MethodGet, maps, token, nil, tlsCfg)
	if err != nil {
		return nil, err
	}
	var v serverInfo
	if json.Unmarshal(b, &v) != nil || v.Maps == nil {
		return nil, errNotServeSnapshots(maps)
	}
	return &v, nil
}

// registryPush is a push whose every condition has been checked.
type registryPush struct {
	name, endpoint, recipient string
	tag                       name.Tag
	login                     authn.Keychain
	embedder                  index.Embedder // nil: no vectors
	references                bool           // the server takes the reference
	fp                        engine.EmbedFingerprint
}

// prepare checks all that can fail before the map is parsed and embedded, which may
// take minutes. ask tells how the server that will use the map embeds; it is nil
// when the flags have to say it.
func (f registryPushFlags) prepare(ctx context.Context, mapName string, ask func() (*serverInfo, error)) (*registryPush, error) {
	p := &registryPush{name: mapName, endpoint: *f.endpoint, recipient: strings.TrimSpace(*f.recipient), login: authn.NewMultiKeychain(authn.DefaultKeychain, google.Keychain)}
	var err error
	if p.tag, err = pushTag(*f.to, mapName); err != nil {
		return nil, err
	}
	if p.recipient != "" {
		if _, err := age.ParseX25519Recipient(p.recipient); err != nil {
			return nil, fmt.Errorf("-recipient: %w", err)
		}
	}
	if err := remote.CheckPushPermission(p.tag, p.login, remote.DefaultTransport); err != nil {
		return nil, fmt.Errorf("%s takes no push from here (docker login?): %w", p.tag.Context(), err)
	}
	var server *engine.MapModel
	if ask != nil {
		info, err := ask()
		if err != nil {
			return nil, err
		}
		server, p.references = info.Model, info.References
		if p.recipient == "" {
			p.recipient = info.Key
		}
		if p.references && *f.noEmbed {
			return nil, fmt.Errorf("the server embeds no maps, so it takes none without vectors: leave out -no-embed")
		}
	}
	if *f.noEmbed {
		return p, nil
	}
	p.fp = engine.EmbedFingerprint{Model: *f.model, Dims: *f.dims, MaxInputChars: *f.maxInputChars, MaxInputTokens: *f.maxInputTok}
	if ask != nil && server == nil {
		return nil, fmt.Errorf("the server does not tell its embedding model: it is older than this command, or its embedder is down")
	}
	if server != nil {
		p.fp = server.Fingerprint
	}
	emb, err := index.NewEmbedder(ctx, *f.endpoint, *f.model, p.fp.Dims, p.fp.MaxInputChars, newLogger("warn"))
	if err != nil {
		return nil, err
	}
	emb.SetMaxInputTokens(p.fp.MaxInputTokens)
	p.embedder = emb
	if server == nil {
		fmt.Fprintf(os.Stderr, "not checked against a server: it must embed with %s, %d dimensions, at most %d characters and %d tokens (-tenant and -server check it)\n", p.fp.Model, p.fp.Dims, p.fp.MaxInputChars, p.fp.MaxInputTokens)
		return p, nil
	}
	return p, server.Check(ctx, emb)
}

// push embeds snap when there is an embedder, stores it and returns its reference.
func (p *registryPush) push(ctx context.Context, snap *engine.Snapshot) (ref string, err error) {
	if p.embedder != nil {
		fmt.Fprintf(os.Stderr, "embedding %d nodes at %s\n", snap.Header.Nodes, p.endpoint)
		if err := engine.EmbedMap(ctx, snap, p.fp, p.embedder); err != nil {
			return "", fmt.Errorf("embed the map: %w", err)
		}
	}
	var file bytes.Buffer
	if err := engine.EncodeMapArtifact(&file, snap, p.embedder != nil, p.recipient); err != nil {
		return "", err
	}
	size := file.Len()
	d, err := mapregistry.Push(ctx, p.tag, file.Bytes(), remote.WithAuthFromKeychain(p.login))
	if err != nil {
		return "", err
	}
	out, _ := json.MarshalIndent(map[string]any{"name": p.name, "ref": d.String(), "bytes": size, "vectors": p.embedder != nil, "encrypted": p.recipient != ""}, "", "  ")
	fmt.Println(string(out))
	return d.String(), nil
}

// pushTag is where a map goes: a repository, with the map's name as its tag when
// none is given. Many registries delete what has no tag.
func pushTag(to, mapName string) (name.Tag, error) {
	if strings.Contains(to, "@") {
		return name.Tag{}, fmt.Errorf("-to %s: a digest is made by the push; give a repository", to)
	}
	// As the library tells a registry from the first part of a repository; it takes
	// Docker Hub when there is none.
	if host, _, ok := strings.Cut(to, "/"); !ok || (host != "localhost" && !strings.ContainsAny(host, ".:")) {
		return name.Tag{}, fmt.Errorf("-to %s names no registry; write it out, e.g. ghcr.io/acme/maps", to)
	}
	tag, err := name.NewTag(to, name.WithDefaultTag(mapName))
	if err != nil {
		return name.Tag{}, fmt.Errorf("-to: %w", err)
	}
	return tag, nil
}
