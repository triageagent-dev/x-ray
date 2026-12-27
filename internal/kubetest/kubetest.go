// Package kubetest is a small Kubernetes API in memory, for tests of code whose
// correctness rests on what the API server promises: one version counter for all
// objects, conditional writes, lists that show one moment over all their pages,
// and watches that go on from a version and end when it is too old. The fake
// client of controller-runtime has none of the last three.
package kubetest

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

// API is a client.WithWatch that is its own server. Only Get, List, Watch,
// Create, Update and Delete are there; another call panics.
type API struct {
	client.WithWatch // nil: what is not implemented

	scheme *runtime.Scheme

	mu      sync.Mutex
	rv      int64
	objs    map[string]client.Object // kind/namespace/name
	log     []event
	tooOld  int64 // a watch from before this version is refused
	watches map[*watcher]bool
	pages   map[string][]client.Object // continue token → the rest of a list
}

type event struct {
	rv        int64
	kind      string
	before    client.Object
	after     client.Object // nil: deleted
	namespace string
}

// New returns an empty cluster that knows the types of s.
func New(s *runtime.Scheme) *API {
	return &API{scheme: s, objs: map[string]client.Object{}, watches: map[*watcher]bool{}, pages: map[string][]client.Object{}}
}

func (a *API) Scheme() *runtime.Scheme { return a.scheme }

func (a *API) kind(o runtime.Object) string {
	gvk, err := apiutil.GVKForObject(o, a.scheme)
	if err != nil {
		panic(err)
	}
	return strings.TrimSuffix(gvk.Kind, "List")
}

func gr(kind string) schema.GroupResource {
	return schema.GroupResource{Resource: strings.ToLower(kind)}
}

func key(kind, ns, name string) string { return kind + "/" + ns + "/" + name }

func deep(o client.Object) client.Object { return o.DeepCopyObject().(client.Object) }

func set(dst, src client.Object) {
	reflect.ValueOf(dst).Elem().Set(reflect.ValueOf(deep(src)).Elem())
}

func (a *API) Get(ctx context.Context, k client.ObjectKey, o client.Object, _ ...client.GetOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	kind := a.kind(o)
	cur, ok := a.objs[key(kind, k.Namespace, k.Name)]
	if !ok {
		return apierrors.NewNotFound(gr(kind), k.Name)
	}
	set(o, cur)
	return nil
}

func (a *API) Create(ctx context.Context, o client.Object, _ ...client.CreateOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	kind := a.kind(o)
	k := key(kind, o.GetNamespace(), o.GetName())
	if _, ok := a.objs[k]; ok {
		return apierrors.NewAlreadyExists(gr(kind), o.GetName())
	}
	if o.GetResourceVersion() != "" {
		return apierrors.NewBadRequest("resourceVersion should not be set on objects to be created")
	}
	a.rv++
	o.SetUID(types.UID("uid-" + strconv.FormatInt(a.rv, 10)))
	o.SetResourceVersion(strconv.FormatInt(a.rv, 10))
	a.objs[k] = deep(o)
	a.emit(event{rv: a.rv, kind: kind, after: a.objs[k], namespace: o.GetNamespace()})
	return nil
}

func (a *API) Update(ctx context.Context, o client.Object, _ ...client.UpdateOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	kind := a.kind(o)
	k := key(kind, o.GetNamespace(), o.GetName())
	cur, ok := a.objs[k]
	if !ok {
		return apierrors.NewNotFound(gr(kind), o.GetName())
	}
	if v := o.GetResourceVersion(); (v != "" && v != cur.GetResourceVersion()) || (o.GetUID() != "" && o.GetUID() != cur.GetUID()) {
		return apierrors.NewConflict(gr(kind), o.GetName(), fmt.Errorf("the object has been modified"))
	}
	a.rv++
	o.SetUID(cur.GetUID())
	o.SetResourceVersion(strconv.FormatInt(a.rv, 10))
	a.objs[k] = deep(o)
	a.emit(event{rv: a.rv, kind: kind, before: cur, after: a.objs[k], namespace: o.GetNamespace()})
	return nil
}

func (a *API) Delete(ctx context.Context, o client.Object, opts ...client.DeleteOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	kind := a.kind(o)
	k := key(kind, o.GetNamespace(), o.GetName())
	cur, ok := a.objs[k]
	if !ok {
		return apierrors.NewNotFound(gr(kind), o.GetName())
	}
	var do client.DeleteOptions
	do.ApplyOptions(opts)
	if p := do.Preconditions; p != nil && ((p.UID != nil && *p.UID != cur.GetUID()) || (p.ResourceVersion != nil && *p.ResourceVersion != cur.GetResourceVersion())) {
		return apierrors.NewConflict(gr(kind), o.GetName(), fmt.Errorf("the preconditions do not hold"))
	}
	a.rv++
	delete(a.objs, k)
	a.emit(event{rv: a.rv, kind: kind, before: cur, namespace: o.GetNamespace()})
	return nil
}

func (a *API) List(ctx context.Context, l client.ObjectList, opts ...client.ListOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var lo client.ListOptions
	lo.ApplyOptions(opts)
	rv := strconv.FormatInt(a.rv, 10)
	var items []client.Object
	if lo.Continue != "" { // the rest of what the first page saw
		rest, ok := a.pages[lo.Continue]
		if !ok {
			return apierrors.NewResourceExpired("the continue token is too old")
		}
		delete(a.pages, lo.Continue)
		rv, _, _ = strings.Cut(lo.Continue, "/")
		items = rest
	} else {
		kind := a.kind(l)
		for k, o := range a.objs {
			if strings.HasPrefix(k, kind+"/") && matches(o, lo.Namespace, lo.LabelSelector) {
				items = append(items, o)
			}
		}
		slices.SortFunc(items, func(x, y client.Object) int { return strings.Compare(x.GetName(), y.GetName()) })
	}
	l.SetContinue("")
	if n := int(lo.Limit); n > 0 && len(items) > n {
		tok := fmt.Sprintf("%s/%d", rv, len(a.pages))
		for a.pages[tok] != nil {
			tok += "x"
		}
		a.pages[tok] = items[n:]
		items = items[:n]
		l.SetContinue(tok)
	}
	l.SetResourceVersion(rv)
	out := make([]runtime.Object, len(items))
	for i, o := range items {
		out[i] = deep(o)
	}
	return meta.SetList(l, out)
}

func matches(o client.Object, ns string, sel labels.Selector) bool {
	return o != nil && (ns == "" || o.GetNamespace() == ns) && (sel == nil || sel.Matches(labels.Set(o.GetLabels())))
}

type watcher struct {
	a    *API
	kind string
	ns   string
	sel  labels.Selector
	mu   sync.Mutex
	buf  []watch.Event
	wake chan struct{}
	stop chan struct{}
	once sync.Once
	out  chan watch.Event
}

func (w *watcher) ResultChan() <-chan watch.Event { return w.out }
func (w *watcher) Stop()                          { w.once.Do(func() { close(w.stop) }) }

func (w *watcher) add(e event) {
	if e.kind != w.kind {
		return
	}
	was, is := matches(e.before, w.ns, w.sel), matches(e.after, w.ns, w.sel)
	var ev watch.Event
	switch {
	case is && was:
		ev = watch.Event{Type: watch.Modified, Object: deep(e.after)}
	case is:
		ev = watch.Event{Type: watch.Added, Object: deep(e.after)}
	case was: // deleted, or it does not match any more
		o := deep(e.before)
		o.SetResourceVersion(strconv.FormatInt(e.rv, 10))
		ev = watch.Event{Type: watch.Deleted, Object: o}
	default:
		return
	}
	w.push(ev)
}

func (w *watcher) push(ev watch.Event) {
	w.mu.Lock()
	w.buf = append(w.buf, ev)
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *watcher) run(ctx context.Context) {
	defer close(w.out)
	defer func() {
		w.a.mu.Lock()
		delete(w.a.watches, w)
		w.a.mu.Unlock()
	}()
	for {
		w.mu.Lock()
		buf := w.buf
		w.buf = nil
		w.mu.Unlock()
		for _, ev := range buf {
			select {
			case w.out <- ev:
			case <-w.stop:
				return
			case <-ctx.Done():
				return
			}
		}
		if len(buf) > 0 {
			continue
		}
		select {
		case <-w.wake:
		case <-w.stop:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (a *API) emit(e event) {
	a.log = append(a.log, e)
	for w := range a.watches {
		w.add(e)
	}
}

func (a *API) Watch(ctx context.Context, l client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var lo client.ListOptions
	lo.ApplyOptions(opts)
	if lo.Raw == nil || lo.Raw.ResourceVersion == "" {
		return nil, apierrors.NewBadRequest("kubetest: a watch needs the version it goes on from")
	}
	from, err := strconv.ParseInt(lo.Raw.ResourceVersion, 10, 64)
	if err != nil {
		return nil, apierrors.NewBadRequest(err.Error())
	}
	w := &watcher{a: a, kind: a.kind(l), ns: lo.Namespace, sel: lo.LabelSelector, wake: make(chan struct{}, 1), stop: make(chan struct{}), out: make(chan watch.Event)}
	if from < a.tooOld { // as the API server says it: an event, not an error of the call
		st := apierrors.NewResourceExpired("too old resource version").Status()
		w.push(watch.Event{Type: watch.Error, Object: &st})
	} else {
		for _, e := range a.log {
			if e.rv > from {
				w.add(e)
			}
		}
	}
	a.watches[w] = true
	go w.run(ctx)
	return w, nil
}

// DropWatches ends every open watch, as the API server does now and then. With
// forget, no watch can go on from a version before now.
func (a *API) DropWatches(forget bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if forget {
		a.log, a.tooOld = nil, a.rv+1
		a.rv++
	}
	for w := range a.watches {
		w.Stop()
	}
}

// Bookmark tells every watch how far the cluster is.
func (a *API) Bookmark() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for w := range a.watches {
		gvk := schema.GroupVersionKind{}
		for g := range a.scheme.AllKnownTypes() {
			if g.Kind == w.kind {
				gvk = g
			}
		}
		o, err := a.scheme.New(gvk)
		if err != nil {
			continue
		}
		o.(metav1.Object).SetResourceVersion(strconv.FormatInt(a.rv, 10))
		w.push(watch.Event{Type: watch.Bookmark, Object: o})
	}
}
