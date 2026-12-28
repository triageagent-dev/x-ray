// Package mapregistry puts the file of a map (engine.EncodeMapArtifact) into an OCI
// registry and gets it back (ADR-074). The file is the one layer of an image
// manifest. Whoever holds a reference by digest gets exactly the bytes that were put.
package mapregistry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/static"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

const (
	// LayerType is the media type of a map's file.
	LayerType types.MediaType = "application/vnd.triageagent.xray.map.v2"
	// configType marks the manifest as a map, not a container image.
	configType types.MediaType = "application/vnd.triageagent.xray.map.config.v1+json"
)

var (
	// ErrTooLarge is a file over the caller's limit.
	ErrTooLarge = errors.New("the map's file is too large")
	// ErrNotAMap is an artifact of another kind.
	ErrNotAMap = errors.New("not a map")
)

// Push stores file under tag and returns the reference by digest.
func Push(ctx context.Context, tag name.Tag, file []byte, opts ...remote.Option) (name.Digest, error) {
	img := mutate.MediaType(mutate.ConfigMediaType(empty.Image, configType), types.OCIManifestSchema1)
	img, err := mutate.AppendLayers(img, static.NewLayer(file, LayerType))
	if err != nil {
		return name.Digest{}, err
	}
	d, err := img.Digest()
	if err != nil {
		return name.Digest{}, err
	}
	if err := remote.Write(tag, img, append(opts, remote.WithContext(ctx))...); err != nil {
		return name.Digest{}, fmt.Errorf("push the map to %s: %w", tag, err)
	}
	return tag.Digest(d.String()), nil
}

// Pull returns the file ref names. The registry is not trusted: the manifest and
// the file must have their digests, and no more than maxBytes are read.
func Pull(ctx context.Context, ref name.Digest, maxBytes int64, opts ...remote.Option) ([]byte, error) {
	opts = append(opts, remote.WithContext(ctx))
	desc, err := remote.Get(ref, opts...)
	if err != nil {
		return nil, fmt.Errorf("pull the map %s: %w", ref, err)
	}
	if desc.MediaType != types.OCIManifestSchema1 {
		return nil, fmt.Errorf("%w: %s is a %s", ErrNotAMap, ref, desc.MediaType)
	}
	m, err := v1.ParseManifest(bytes.NewReader(desc.Manifest))
	if err != nil {
		return nil, fmt.Errorf("%w: the manifest of %s: %w", ErrNotAMap, ref, err)
	}
	if len(m.Layers) != 1 || m.Layers[0].MediaType != LayerType {
		return nil, fmt.Errorf("%w: %s does not hold exactly one layer of type %s", ErrNotAMap, ref, LayerType)
	}
	if m.Layers[0].Size > maxBytes {
		return nil, fmt.Errorf("%w: %d bytes, at most %d", ErrTooLarge, m.Layers[0].Size, maxBytes)
	}
	// Not through the image: that would also read the config, whose size is the
	// registry's to say.
	layer, err := remote.Layer(ref.Context().Digest(m.Layers[0].Digest.String()), opts...)
	if err != nil {
		return nil, fmt.Errorf("pull the map %s: %w", ref, err)
	}
	rc, err := layer.Compressed()
	if err != nil {
		return nil, fmt.Errorf("pull the map %s: %w", ref, err)
	}
	defer rc.Close()
	b, err := io.ReadAll(io.LimitReader(rc, maxBytes+1)) // the digest is checked at the end of the file
	if err != nil {
		return nil, fmt.Errorf("pull the map %s: %w", ref, err)
	}
	if int64(len(b)) > maxBytes {
		return nil, fmt.Errorf("%w: over %d bytes", ErrTooLarge, maxBytes)
	}
	return b, nil
}
