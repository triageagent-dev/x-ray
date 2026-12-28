package mapregistry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/go-containerregistry/pkg/authn"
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
	if got, err := Pull(ctx, ref, 7, authn.DefaultKeychain, nil); err != nil || !bytes.Equal(got, file) {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := Pull(ctx, ref, 6, authn.DefaultKeychain, nil); !errors.Is(err, ErrTooLarge) {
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
		if _, err := Pull(ctx, tag.Digest(d.String()), 100, authn.DefaultKeychain, nil); !errors.Is(err, ErrNotAMap) {
			t.Errorf("%s: %v", what, err)
		}
	}
	idx := mutate.AppendManifests(empty.Index)
	if err := remote.WriteIndex(tag, idx); err != nil {
		t.Fatal(err)
	}
	d, _ := idx.Digest()
	if _, err := Pull(ctx, tag.Digest(d.String()), 100, authn.DefaultKeychain, nil); !errors.Is(err, ErrNotAMap) {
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
		if got, err := Pull(context.Background(), ref, 100, authn.DefaultKeychain, nil); err == nil {
			t.Errorf("%s: took %q", what, got)
		}
	}
}

// raw puts a manifest as it is and returns its reference.
func raw(t *testing.T, tag name.Tag, manifest []byte) name.Digest {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPut, "http://"+tag.RegistryStr()+"/v2/"+tag.RepositoryStr()+"/manifests/raw", bytes.NewReader(manifest))
	req.Header.Set("Content-Type", string(types.OCIManifestSchema1))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatal(resp.Status)
	}
	h, _, _ := v1.SHA256(bytes.NewReader(manifest))
	return tag.Digest(h.String())
}

func TestPull_BoundsTheManifest(t *testing.T) {
	ctx := context.Background()
	var sent atomic.Int64
	tag := serve(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { h.ServeHTTP(&counting{w, &sent}, r) })
	})
	layer := func(size int) string {
		return fmt.Sprintf(`{"schemaVersion":2,"mediaType":%q,"config":{"mediaType":"x","size":0,"digest":"sha256:%064d"},"layers":[{"mediaType":%q,"size":%d,"digest":"sha256:%064d"}]}`, types.OCIManifestSchema1, 0, LayerType, size, 0)
	}
	padded := raw(t, tag, []byte(strings.Repeat(" ", 20<<20)+layer(3)))
	sent.Store(0)
	if _, err := Pull(ctx, padded, 100, authn.DefaultKeychain, nil); !errors.Is(err, ErrTooLarge) {
		t.Errorf("a manifest of 20 MiB: %v", err)
	}
	if n := sent.Load(); n > 12<<20 { // what the sockets hold is sent, but not read
		t.Errorf("%d bytes were taken from the registry", n)
	}
	if _, err := Pull(ctx, raw(t, tag, []byte(layer(-1))), 100, authn.DefaultKeychain, nil); !errors.Is(err, ErrNotAMap) {
		t.Errorf("a negative size: %v", err)
	}
}

type counting struct {
	http.ResponseWriter
	n *atomic.Int64
}

func (c *counting) Write(b []byte) (int, error) {
	n, err := c.ResponseWriter.Write(b)
	c.n.Add(int64(n))
	return n, err
}

// One sign-in is enough for the manifest and the file.
func TestPull_SignsInOnce(t *testing.T) {
	var pings atomic.Int32
	tag := serve(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v2/" {
				pings.Add(1)
			}
			h.ServeHTTP(w, r)
		})
	})
	ref, err := Push(context.Background(), tag, []byte("the map"))
	if err != nil {
		t.Fatal(err)
	}
	pings.Store(0)
	if _, err := Pull(context.Background(), ref, 100, authn.DefaultKeychain, nil); err != nil || pings.Load() != 1 {
		t.Fatalf("%v, %d sign-ins", err, pings.Load())
	}
}
