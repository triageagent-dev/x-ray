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
		to:            fs.String("to", "", "push the map to this OCI repository, e.g. ghcr.io/acme/maps, instead of the server, and print its reference. It is embedded here first; the login is that of `docker login`. Without a tag the map's name is the tag"),
		noEmbed:       fs.Bool("no-embed", false, "with -to: push the map without vectors"),
		recipient:     fs.String("recipient", "", "with -to: an age public key (age1...) to encrypt the map for; only its private key opens it"),
		endpoint:      fs.String("embedding-endpoint", "http://localhost:8090", "with -to: the local OpenAI-compatible /v1/embeddings endpoint. It must serve the model of the server that will use the map"),
		model:         fs.String("embedding-model", "nomic", "with -to: the model's name at that endpoint"),
		dims:          fs.Int("embedding-dims", 256, "with -to and no -tenant: the server's embedding dimensions; with -tenant the server tells them, and the two limits below"),
		maxInputChars: fs.Int("embedding-max-input-chars", 8192, "with -to and no -tenant: the server's cap on a text, in characters"),
		maxInputTok:   fs.Int("embedding-max-input-tokens", 0, "with -to and no -tenant: the server's cap on a text, in tokens (0 = none)"),
	}
}

// serverModel asks the server at maps (a tenant's maps route) how it embeds.
func serverModel(maps, token string, tlsCfg *tls.Config) (*engine.MapModel, error) {
	b, err := askServer(http.MethodGet, maps, token, nil, tlsCfg)
	if err != nil {
		return nil, err
	}
	var v struct {
		Maps  json.RawMessage  `json:"maps"`
		Model *engine.MapModel `json:"model"`
	}
	if json.Unmarshal(b, &v) != nil || v.Maps == nil {
		return nil, errNotServeSnapshots(maps)
	}
	if v.Model == nil {
		return nil, fmt.Errorf("the server does not tell its embedding model: it is older than this command, or its embedder is down")
	}
	return v.Model, nil
}

// push embeds snap, unless told not to, and stores it. server is how the server
// that will use the map embeds, nil when the flags have to say it.
func (f registryPushFlags) push(ctx context.Context, mapName string, snap *engine.Snapshot, server *engine.MapModel) error {
	tag, err := pushTag(*f.to, mapName)
	if err != nil {
		return err
	}
	// Embedding may take minutes; a registry that takes nothing is found out before.
	login := authn.NewMultiKeychain(authn.DefaultKeychain, google.Keychain)
	if err := remote.CheckPushPermission(tag, login, remote.DefaultTransport); err != nil {
		return fmt.Errorf("%s takes no push from here (docker login?): %w", tag.Context(), err)
	}
	if !*f.noEmbed {
		fp := engine.EmbedFingerprint{Model: *f.model, Dims: *f.dims, MaxInputChars: *f.maxInputChars, MaxInputTokens: *f.maxInputTok}
		if server != nil {
			fp = server.Fingerprint
		}
		emb, err := index.NewEmbedder(ctx, *f.endpoint, *f.model, fp.Dims, fp.MaxInputChars, newLogger("warn"))
		if err != nil {
			return err
		}
		emb.SetMaxInputTokens(fp.MaxInputTokens)
		if server != nil {
			if err := server.Check(ctx, emb); err != nil {
				return err
			}
		} else {
			fmt.Fprintf(os.Stderr, "not checked against a server: it must embed with %s, %d dimensions, at most %d characters and %d tokens (-tenant and -server check it)\n", fp.Model, fp.Dims, fp.MaxInputChars, fp.MaxInputTokens)
		}
		fmt.Fprintf(os.Stderr, "embedding %d nodes at %s\n", snap.Header.Nodes, *f.endpoint)
		if err := engine.EmbedMap(ctx, snap, fp, emb); err != nil {
			return fmt.Errorf("embed the map: %w", err)
		}
	}
	var file bytes.Buffer
	if err := engine.EncodeMapArtifact(&file, snap, !*f.noEmbed, *f.recipient); err != nil {
		return err
	}
	size := file.Len()
	ref, err := mapregistry.Push(ctx, tag, file.Bytes(), remote.WithAuthFromKeychain(login))
	if err != nil {
		return err
	}
	out, _ := json.MarshalIndent(map[string]any{"name": mapName, "ref": ref.String(), "bytes": size, "vectors": !*f.noEmbed, "encrypted": *f.recipient != ""}, "", "  ")
	fmt.Println(string(out))
	return nil
}

// pushTag is where a map goes: a repository, with the map's name as its tag when
// none is given. Many registries delete what has no tag.
func pushTag(to, mapName string) (name.Tag, error) {
	if strings.Contains(to, "@") {
		return name.Tag{}, fmt.Errorf("-to %s: a digest is made by the push; give a repository", to)
	}
	tag, err := name.NewTag(to, name.WithDefaultTag(mapName))
	if err != nil {
		return name.Tag{}, fmt.Errorf("-to: %w", err)
	}
	if !strings.Contains(to, tag.RegistryStr()) {
		return name.Tag{}, fmt.Errorf("-to %s names no registry; write it out, e.g. ghcr.io/acme/maps", to)
	}
	return tag, nil
}
