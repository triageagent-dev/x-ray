package mapregistry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/static"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

func serve(t *testing.T, wrap func(http.Handler) http.Handler) name.Tag {
	t.Helper()
	h := registry.New()
	if wrap != nil {
		h = wrap(h)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	tag, err := name.NewTag(strings.TrimPrefix(srv.URL, "http://") + "/acme/maps:docs")
	if err != nil {
		t.Fatal(err)
	}
	return tag
}

func TestPull_ReturnsWhatWasPushed(t *testing.T) {
	ctx, tag, file := context.Background(), serve(t, nil), []byte("the map")
	ref, err := Push(ctx, tag, file)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := Push(ctx, tag, file); err != nil || again != ref {
		t.Fatalf("the same file has another digest: %v %v, first %v", again, err, ref)
	}
	if _, err := Push(ctx, tag, []byte("a newer map")); err != nil {
		t.Fatal(err)
	}
	if got, err := Pull(ctx, ref, 7); err != nil || !bytes.Equal(got, file) {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := Pull(ctx, ref, 6); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("a file over the limit: %v", err)
	}
}

func TestPull_RefusesWhatIsNotAMap(t *testing.T) {
	ctx, tag := context.Background(), serve(t, nil)
	layer := static.NewLayer([]byte("x"), LayerType)
	for what, layers := range map[string][]v1.Layer{
		"no layer":     {},
		"two layers":   {layer, static.NewLayer([]byte("y"), LayerType)},
		"another type": {static.NewLayer([]byte("x"), types.OCILayer)},
	} {
		img, err := mutate.AppendLayers(mutate.MediaType(empty.Image, types.OCIManifestSchema1), layers...)
		if err != nil {
			t.Fatal(err)
		}
		if err := remote.Write(tag, img); err != nil {
			t.Fatal(err)
		}
		d, _ := img.Digest()
		if _, err := Pull(ctx, tag.Digest(d.String()), 100); !errors.Is(err, ErrNotAMap) {
			t.Errorf("%s: %v", what, err)
		}
	}
	idx := mutate.AppendManifests(empty.Index)
	if err := remote.WriteIndex(tag, idx); err != nil {
		t.Fatal(err)
	}
	d, _ := idx.Digest()
	if _, err := Pull(ctx, tag.Digest(d.String()), 100); !errors.Is(err, ErrNotAMap) {
		t.Errorf("an index: %v", err)
	}
}

// A registry that answers with other bytes than the digest names is not believed.
func TestPull_ARegistryThatLies(t *testing.T) {
	for _, what := range []string{"/manifests/", "/blobs/sha256:"} {
		lie := false
		tag := serve(t, func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !lie || r.Method != http.MethodGet || !strings.Contains(r.URL.Path, what) {
					h.ServeHTTP(w, r)
					return
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, r)
				b := bytes.Replace(rec.Body.Bytes(), []byte("map"), []byte("mop"), 1)
				w.Header().Set("Content-Type", rec.Header().Get("Content-Type"))
				w.Header().Set("Content-Length", fmt.Sprint(len(b)))
				_, _ = w.Write(b)
			})
		})
		ref, err := Push(context.Background(), tag, []byte("the map"))
		if err != nil {
			t.Fatal(err)
		}
		lie = true
		if got, err := Pull(context.Background(), ref, 100); err == nil {
			t.Errorf("%s: took %q", what, got)
		}
	}
}
