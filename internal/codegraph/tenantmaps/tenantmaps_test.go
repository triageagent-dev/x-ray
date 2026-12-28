package tenantmaps_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/rs/zerolog"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/access"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/cellstore"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantmaps"
	"github.com/triageagent-dev/x-ray/v2/internal/kubetest"
	"github.com/triageagent-dev/x-ray/v2/internal/mapregistry"
)

var fp = engine.EmbedFingerprint{Model: "m", Dims: 4}

// noEmbedder fails the test when a map's text reaches it.
type noEmbedder struct{ t *testing.T }

func (e noEmbedder) EmbedBatch(context.Context, []string) ([][]float32, error) {
	e.t.Error("the server embedded a text of a map")
	return nil, errors.New("no")
}
func (e noEmbedder) EmbedQuery(context.Context, string) ([]float32, error) {
	e.t.Error("the server embedded a summary")
	return nil, errors.New("no")
}

// files is a registry: what a reference gives. during runs in the middle of a pull.
type files struct {
	mu     sync.Mutex
	b      map[string][]byte
	down   bool
	during func()
	logins []string
}

func (f *files) Fetch(_ context.Context, credential string, ref name.Digest, _ int64) ([]byte, error) {
	f.mu.Lock()
	b, ok, during := f.b[ref.String()], !f.down, f.during
	f.logins = append(f.logins, credential)
	f.mu.Unlock()
	if during != nil {
		during()
	}
	if !ok || b == nil {
		return nil, mapregistry.ErrUnavailable
	}
	return b, nil
}

type opts struct {
	model engine.EmbedFingerprint
	key   *age.X25519Identity
	bare  bool // no vectors
}

// add puts a map with one text into the registry and returns its reference.
func (f *files) add(t *testing.T, repo, text string, o opts) string {
	t.Helper()
	if o.model == (engine.EmbedFingerprint{}) {
		o.model = fp
	}
	vec := make([]float32, o.model.Dims)
	vec[0] = 1
	n := parser.NodeInfo{Kind: "Section", Name: "s", FilePath: "a.md", Content: text, Body: text}
	s := &engine.Snapshot{Header: engine.SnapshotHeader{Summary: "a book", Fingerprint: o.model, SummaryVec: vec},
		Body: engine.SnapshotBody{Files: map[string]parser.Result{"a.md": {Nodes: []parser.NodeInfo{n}}}, Cache: map[string][]float32{text: vec}}}
	to := ""
	if o.key != nil {
		to = o.key.Recipient().String()
	}
	var b bytes.Buffer
	if err := engine.EncodeMapArtifact(&b, s, !o.bare, to); err != nil {
		t.Fatal(err)
	}
	ref := fmt.Sprintf("%s@sha256:%x", repo, sha256.Sum256(b.Bytes()))
	f.mu.Lock()
	f.b[ref] = b.Bytes()
	f.mu.Unlock()
	return ref
}

type env struct {
	*tenantmaps.Manager
	reg   *engine.Registry
	svc   *access.Service
	notes *cellstore.Notes
	files *files
	keys  map[string]*age.X25519Identity
}

const repo = "ghcr.io/acme/maps"

var ctx = context.Background()

func newEnv(t *testing.T) *env {
	t.Helper()
	sc := runtime.NewScheme()
	if err := mcell.AddToScheme(sc); err != nil {
		t.Fatal(err)
	}
	return newEnvOn(t, kubetest.New(sc))
}

func newEnvOn(t *testing.T, api client.WithWatch) *env {
	t.Helper()
	e := &env{svc: access.NewService(cellstore.NewAccess(api, "x")), notes: cellstore.NewNotes(api, "x"),
		files: &files{b: map[string][]byte{}}, keys: map[string]*age.X25519Identity{}}
	if err := e.svc.Load(ctx); err != nil {
		t.Fatal(err)
	}
	e.start(t)
	return e
}

// start is a server that starts on the same store.
func (e *env) start(t *testing.T) {
	e.reg = engine.NewRegistry(noEmbedder{t}, fp, 1, 0, false, zerolog.Nop())
	e.reg.SetNotesStore(e.notes)
	e.Manager = tenantmaps.New(tenantmaps.Config{Registry: e.reg, Tenants: e.svc, Store: e.notes, Uploads: e.notes, Fetch: e.files,
		Key: func(tenant string) (*age.X25519Identity, error) {
			if k := e.keys[tenant]; k != nil {
				return k, nil
			}
			return nil, fs.ErrNotExist
		},
		Limits: engine.MapLimits{MaxMaps: 2, MaxBytes: 1 << 20, MaxNodes: 100}, Fingerprint: fp, Logger: zerolog.Nop()})
}

func (e *env) tenant(t *testing.T, key string, src ...access.MapSource) access.Tenant {
	t.Helper()
	if _, ok := e.svc.Tenant(ctx, key); !ok {
		if _, err := e.svc.CreateTenant(ctx, key, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.svc.SetMapSources(ctx, key, src); err != nil {
		t.Fatal(err)
	}
	e.Recheck()
	got, _ := e.svc.Tenant(ctx, key)
	return got
}

func (e *env) served(tenant, mapName string) bool {
	_, ok := e.reg.OwnedMapEntry(tenant, mapName)
	return ok
}

func (e *env) settle(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if err := e.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if ok() {
			return
		}
		if time.Now().After(end) {
			t.Fatal("never: " + what)
		}
	}
}

var open = access.MapSource{Repository: repo, TenantAdds: true}

func TestPut_ServedAtOnceAndAfterARestart(t *testing.T) {
	e := newEnv(t)
	acme := e.tenant(t, "acme", open)
	ref := e.files.add(t, repo+"/docs", "zebra crossing", opts{})
	i, err := e.Put(ctx, acme, "docs", ref, false)
	if err != nil || i.Nodes != 1 || i.Label != "map.acme/docs" {
		t.Fatalf("%+v %v", i, err)
	}
	for life := range 2 {
		if life == 1 {
			e.start(t)
			e.settle(t, "loaded after a restart", func() bool { return e.served("acme", "docs") })
		}
		res, err := e.reg.Resolve(ctx, "map.acme/docs", "")
		if err != nil || res[0].Index.Unembedded() != nil {
			t.Fatalf("life %d: %v", life, err)
		}
		if l, err := e.List(ctx, acme); err != nil || len(l) != 1 || l[0].Loading || l[0].Rebuild || l[0].Ref != ref {
			t.Fatalf("life %d: %+v %v", life, l, err)
		}
	}
	if ok, err := e.Delete(ctx, acme, "docs", false); !ok || err != nil || e.served("acme", "docs") {
		t.Fatalf("%v %v", ok, err)
	}
	e.settle(t, "it stays away", func() bool { return !e.served("acme", "docs") })
}

func TestPut_WhoMayAddFromWhere(t *testing.T) {
	e := newEnv(t)
	admins := access.MapSource{Repository: repo + "/official", Credential: "ops"}
	acme := e.tenant(t, "acme", open, admins)
	free, official := e.files.add(t, repo+"/docs", "a", opts{}), e.files.add(t, repo+"/official/book", "b", opts{})
	for what, ref := range map[string]string{
		"another repository": e.files.add(t, "ghcr.io/other/maps", "c", opts{}), "a look-alike": e.files.add(t, repo+"-old", "c", opts{}),
		"an admin's source": official,
	} {
		if _, err := e.Put(ctx, acme, "x", ref, false); !errors.Is(err, tenantmaps.ErrNotAllowed) {
			t.Errorf("%s: %v", what, err)
		}
	}
	if len(e.files.logins) != 0 {
		t.Error("a registry was called for a reference that is not allowed")
	}
	if _, err := e.Put(ctx, acme, "book", official, true); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(e.files.logins) != "[ops]" {
		t.Errorf("the most specific source has another login: %v", e.files.logins)
	}
	if _, err := e.Put(ctx, acme, "book", free, false); !errors.Is(err, tenantmaps.ErrNotAllowed) {
		t.Errorf("an agent replaced an admin's map: %v", err)
	}
	if _, err := e.Delete(ctx, acme, "book", false); !errors.Is(err, tenantmaps.ErrNotAllowed) || !e.served("acme", "book") {
		t.Errorf("an agent removed an admin's map: %v", err)
	}
	if _, err := e.Put(ctx, acme, "one", free, false); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Put(ctx, acme, "two", free, false); !errors.Is(err, engine.ErrTooManyMaps) {
		t.Errorf("over the limit: %v", err)
	}
}

func TestPut_ABadVersionLeavesTheOldOne(t *testing.T) {
	e := newEnv(t)
	acme := e.tenant(t, "acme", open)
	good := e.files.add(t, repo, "good", opts{})
	if _, err := e.Put(ctx, acme, "docs", good, false); err != nil {
		t.Fatal(err)
	}
	garbage := repo + "@sha256:" + strings.Repeat("b", 64)
	e.files.b[garbage] = []byte("garbage")
	other := fp
	other.Model = "other"
	for what, c := range map[string]struct {
		ref  string
		want error
	}{
		"not in the registry": {repo + "@sha256:" + strings.Repeat("c", 64), mapregistry.ErrUnavailable},
		"garbage":             {garbage, nil},
		"no vectors":          {e.files.add(t, repo, "bare", opts{bare: true}), tenantmaps.ErrNoVectors},
		"another model":       {e.files.add(t, repo, "other", opts{model: other}), engine.ErrOtherModel},
	} {
		if _, err := e.Put(ctx, acme, "docs", c.ref, false); err == nil || (c.want != nil && !errors.Is(err, c.want)) {
			t.Errorf("%s: %v", what, err)
		}
		if l, _ := e.List(ctx, acme); len(l) != 1 || l[0].Ref != good || l[0].Error != "" {
			t.Errorf("%s: the list says %+v", what, l)
		}
	}
	if !e.served("acme", "docs") {
		t.Error("the old version is gone")
	}
}

func TestKeys_EachTenantsOwnOnly(t *testing.T) {
	e := newEnv(t)
	shared := access.MapSource{Repository: repo, TenantAdds: true, Encrypted: true}
	a, b := e.tenant(t, "aa", shared), e.tenant(t, "bb", shared)
	e.keys["aa"], _ = age.GenerateX25519Identity()
	e.keys["bb"], _ = age.GenerateX25519Identity()
	ref := e.files.add(t, repo, "of aa", opts{key: e.keys["aa"]})
	if _, err := e.Put(ctx, a, "docs", ref, false); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Put(ctx, b, "docs", ref, false); !errors.Is(err, engine.ErrMapKey) || e.served("bb", "docs") {
		t.Errorf("another tenant opened it: %v", err)
	}
	if _, err := e.Put(ctx, b, "docs", e.files.add(t, repo, "plain", opts{}), false); err == nil {
		t.Error("a map that is not encrypted was taken")
	}
}

// Recheck, DropOnChange in docs/tla/TenantMaps.tla.
func TestWithdrawnSource_DropsTheMapAlsoDuringAPull(t *testing.T) {
	e := newEnv(t)
	acme := e.tenant(t, "acme", open)
	ref := e.files.add(t, repo, "text", opts{})
	if _, err := e.Put(ctx, acme, "docs", ref, false); err != nil {
		t.Fatal(err)
	}
	e.tenant(t, "acme")
	if e.served("acme", "docs") {
		t.Fatal("served after its source was withdrawn")
	}
	if l, _ := e.List(ctx, acme); len(l) != 1 || l[0].Error == "" {
		t.Errorf("%+v", l)
	}

	acme = e.tenant(t, "acme", open)
	e.settle(t, "back with its source", func() bool { return e.served("acme", "docs") })
	e.start(t)
	var once sync.Once
	pulled := make(chan struct{})
	e.files.during = func() {
		once.Do(func() { e.tenant(t, "acme"); close(pulled) })
	}
	if err := e.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	<-pulled
	for range 20 {
		time.Sleep(5 * time.Millisecond)
		if e.served("acme", "docs") {
			t.Fatal("a source withdrawn during the pull left the map served")
		}
	}

	acme = e.tenant(t, "acme", open)
	once = sync.Once{}
	pulled = make(chan struct{})
	if _, err := e.Put(ctx, acme, "new", e.files.add(t, repo, "new", opts{}), false); !errors.Is(err, tenantmaps.ErrGone) || e.served("acme", "new") {
		t.Fatalf("a source withdrawn while a map was checked: %v", err)
	}
}

// A source that starts to ask for encryption drops a map that is not encrypted.
func TestWithdrawnSource_EncryptionAskedForLater(t *testing.T) {
	e := newEnv(t)
	acme := e.tenant(t, "acme", open)
	if _, err := e.Put(ctx, acme, "docs", e.files.add(t, repo, "plain", opts{}), false); err != nil {
		t.Fatal(err)
	}
	strict := open
	strict.Encrypted = true
	e.tenant(t, "acme", strict)
	if e.served("acme", "docs") {
		t.Fatal("still served")
	}
	time.Sleep(20 * time.Millisecond)
	if err := e.Sync(ctx); err != nil || e.served("acme", "docs") {
		t.Fatal("served again")
	}
}

// Life in docs/tla/TenantMaps.tla: a reference that lands after its tenant was deleted.
func TestLife_ANewTenantDoesNotGetAnEarlierOnesMap(t *testing.T) {
	e := newEnv(t)
	old := e.tenant(t, "acme", open)
	ref := e.files.add(t, repo, "of the old one", opts{})
	if err := e.svc.DeleteTenant(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if err := e.DeleteTenant(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	now := e.tenant(t, "acme", open)
	if old.LifeID() == now.LifeID() {
		t.Fatal("two tenants with one life")
	}
	if _, err := e.notes.PutMapRef(ctx, tenantmaps.Ref{Tenant: "acme", Name: "docs", Ref: ref, Life: old.LifeID(), At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if err := e.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if l, _ := e.List(ctx, now); e.served("acme", "docs") || len(l) != 0 {
		t.Fatalf("the new tenant has it: %+v", l)
	}
	if why := e.Missing("acme", "docs"); why != "" {
		t.Errorf("the new tenant is told of it: %s", why)
	}
	if err := e.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if l, _ := e.notes.MapRefs(ctx); len(l) != 0 {
		t.Fatalf("left behind: %+v", l)
	}
}

func TestSync_ARegistryThatIsAway(t *testing.T) {
	e := newEnv(t)
	acme := e.tenant(t, "acme", open)
	if _, err := e.Put(ctx, acme, "docs", e.files.add(t, repo, "text", opts{}), false); err != nil {
		t.Fatal(err)
	}
	e.files.down = true
	if err := e.Sync(ctx); err != nil || !e.served("acme", "docs") {
		t.Fatal("a loaded map went with the registry")
	}
	e.start(t)
	e.settle(t, "says why", func() bool { return e.Missing("acme", "docs") == mapregistry.ErrUnavailable.Error() })
	if e.Missing("acme", "nothing") != "" {
		t.Error("a map that does not exist is said to be missing")
	}
	calls := len(e.files.logins)
	for range 5 {
		_ = e.Sync(ctx)
	}
	if len(e.files.logins) != calls {
		t.Error("the registry is asked again without a pause")
	}
}

func TestSync_AnotherModelIsServedByItsWords(t *testing.T) {
	e := newEnv(t)
	acme := e.tenant(t, "acme", open)
	old := engine.EmbedFingerprint{Model: "old", Dims: 7}
	if _, err := e.notes.PutMapRef(ctx, tenantmaps.Ref{Tenant: "acme", Name: "docs", Ref: e.files.add(t, repo, "zebra", opts{model: old}), Life: acme.LifeID(), At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	e.settle(t, "served", func() bool { return e.served("acme", "docs") })
	if l, err := e.List(ctx, acme); err != nil || len(l) != 1 || !l[0].Rebuild {
		t.Fatalf("%+v %v", l, err)
	}
}

func TestUploads_AreListedAndRemovedButNotServed(t *testing.T) {
	sc := runtime.NewScheme()
	if err := mcell.AddToScheme(sc); err != nil {
		t.Fatal(err)
	}
	e := newEnvOn(t, fake.NewClientBuilder().WithScheme(sc).Build()) // uploads are listed as metadata alone
	acme := e.tenant(t, "acme", open)
	for _, l := range []string{"map.acme/docs", "map.acme/other", "map.gone/docs"} {
		if err := e.notes.PutMap(ctx, l, []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if l, _ := e.List(ctx, acme); len(l) != 2 || !l[0].Uploaded || e.served("acme", "docs") {
		t.Fatalf("%+v", l)
	}
	if _, err := e.Put(ctx, acme, "docs", e.files.add(t, repo, "new", opts{}), false); err != nil {
		t.Fatal(err)
	}
	if ok, err := e.Delete(ctx, acme, "other", false); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if l, _ := e.notes.Maps(ctx); len(l) != 0 {
		t.Fatalf("uploads left: %+v", l)
	}
}

// Two servers add the same map at once: one of them is told.
func TestPut_TwoAtOnce(t *testing.T) {
	e := newEnv(t)
	acme := e.tenant(t, "acme", open)
	ref, other := e.files.add(t, repo, "mine", opts{}), e.files.add(t, repo, "theirs", opts{})
	var once sync.Once
	e.files.during = func() {
		once.Do(func() {
			if _, err := e.notes.PutMapRef(ctx, tenantmaps.Ref{Tenant: "acme", Name: "docs", Ref: other, Life: acme.LifeID(), At: time.Now()}); err != nil {
				t.Error(err)
			}
		})
	}
	if _, err := e.Put(ctx, acme, "docs", ref, false); !errors.Is(err, tenantmaps.ErrChanged) {
		t.Fatal(err)
	}
	e.settle(t, "the other one's", func() bool { return e.served("acme", "docs") })
	if l, _ := e.List(ctx, acme); l[0].Ref != other {
		t.Fatalf("%+v", l)
	}
}

// hooked is a store in which something happens after the references were read.
type hooked struct {
	tenantmaps.Store
	listed func()
}

func (h *hooked) MapRefs(ctx context.Context) ([]tenantmaps.Ref, error) {
	l, err := h.Store.MapRefs(ctx)
	if f := h.listed; f != nil {
		h.listed = nil
		f()
	}
	return l, err
}

func TestDelete_NotAMapThatAnAdminAddsMeanwhile(t *testing.T) {
	e := newEnv(t)
	acme := e.tenant(t, "acme", access.MapSource{Repository: repo})
	ref := tenantmaps.Ref{Tenant: "acme", Name: "docs", Ref: e.files.add(t, repo, "text", opts{}), Life: acme.LifeID(), At: time.Now()}
	e.Store = &hooked{Store: e.notes, listed: func() {
		if _, err := e.notes.PutMapRef(ctx, ref); err != nil {
			t.Error(err)
		}
	}}
	if ok, err := e.Delete(ctx, acme, "docs", false); ok || err != nil {
		t.Errorf("%v %v", ok, err)
	}
	if l, _ := e.notes.MapRefs(ctx); len(l) != 1 {
		t.Fatal("an agent removed an admin's map")
	}
}

// What an earlier tenant of the key left does not stand in the way of the new one.
func TestLife_AnEarlierTenantsReferenceBlocksNothing(t *testing.T) {
	e := newEnv(t)
	acme := e.tenant(t, "acme", open, access.MapSource{Repository: repo + "/official"})
	for _, n := range []string{"one", "two"} {
		if _, err := e.notes.PutMapRef(ctx, tenantmaps.Ref{Tenant: "acme", Name: n, Ref: e.files.add(t, repo+"/official", n, opts{}), Life: "earlier", At: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.Put(ctx, acme, "one", e.files.add(t, repo, "mine", opts{}), false); err != nil {
		t.Errorf("put: %v", err)
	}
	if _, err := e.Delete(ctx, acme, "two", false); err != nil {
		t.Errorf("delete: %v", err)
	}
}

func TestPut_EncryptionAskedForDuringThePullLeavesTheOldVersion(t *testing.T) {
	e := newEnv(t)
	e.keys["acme"], _ = age.GenerateX25519Identity()
	acme := e.tenant(t, "acme", open)
	good := e.files.add(t, repo, "old", opts{key: e.keys["acme"]})
	if _, err := e.Put(ctx, acme, "docs", good, false); err != nil {
		t.Fatal(err)
	}
	strict := open
	strict.Encrypted = true
	var once sync.Once
	e.files.during = func() { once.Do(func() { e.tenant(t, "acme", strict) }) }
	if _, err := e.Put(ctx, acme, "docs", e.files.add(t, repo, "plain", opts{}), false); err == nil {
		t.Error("a map that is not encrypted was taken")
	}
	if l, _ := e.List(ctx, acme); len(l) != 1 || l[0].Ref != good || !e.served("acme", "docs") {
		t.Fatalf("the old version is gone: %+v", l)
	}
}

func TestDeleteTenant_LeavesTheNextOnesMap(t *testing.T) {
	e := newEnv(t)
	e.tenant(t, "acme", open)
	old, err := e.notes.PutMapRef(ctx, tenantmaps.Ref{Tenant: "acme", Name: "docs", Ref: e.files.add(t, repo, "old", opts{}), Life: "old", At: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	e.Store = &hooked{Store: e.notes, listed: func() {
		old.Life = "new"
		if _, err := e.notes.PutMapRef(ctx, old); err != nil {
			t.Error(err)
		}
	}}
	if err := e.DeleteTenant(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if l, _ := e.notes.MapRefs(ctx); len(l) != 1 || l[0].Life != "new" {
		t.Fatalf("%+v", l)
	}
}
