package cellstore

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
)

// The maps tenants own (engine.MapStore, ADR-072). An object in etcd holds about
// 1.5 MB, so a map is cut into part cells, and one head cell names the version
// to read. A new version's parts are written first and the head last: a reader,
// or a server killed in the middle, finds the old version or the new one whole.
const (
	storeMapHead = "tenant-map"
	storeMapPart = "tenant-map-part"
	annMapSHA    = labelPrefix + "sha256"
	annMapParts  = labelPrefix + "parts"
	annMapBytes  = labelPrefix + "bytes"
	labelMapVer  = labelPrefix + "map-version"
	kindMap      = "tenant_map"

	mapPartBytes = 700_000 // about 933 KB as base64
	maxCellMap   = 24 << 20
)

// MaxMapBytes implements engine.MapStore: a map takes its share of an etcd that
// holds a few GB for the whole cluster.
func (n *Notes) MaxMapBytes() int { return maxCellMap }

func mapHeadName(label string) string { return "tm-" + sum(label)[:30] }
func mapPartName(label, ver string, i int) string {
	return fmt.Sprintf("tm-%s-%s-%d", sum(label)[:30], ver, i)
}

func (n *Notes) mapCell(name, store, label, ver string) *mcell.MemoryCell {
	return &mcell.MemoryCell{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: n.ns,
			Labels:      map[string]string{labelKind: store, labelMap: sum(label)[:32], labelMapVer: ver},
			Annotations: map[string]string{annMap: label},
		},
		Spec: mcell.MemoryCellSpec{
			ID: name, Kind: kindMap, Scope: "private", Subject: label,
			Title: label, Content: "a tenant's map", Confidence: "1.0", Status: "active",
			CreatedAt: now(), UpdatedAt: now(),
		},
	}
}

// Maps implements engine.MapStore.
func (n *Notes) Maps(ctx context.Context) ([]engine.StoredMap, error) {
	heads, err := n.list(ctx, client.MatchingLabels{labelKind: storeMapHead})
	if err != nil {
		return nil, err
	}
	out := make([]engine.StoredMap, 0, len(heads))
	for _, h := range heads {
		size, _ := strconv.Atoi(h.Annotations[annMapBytes])
		out = append(out, engine.StoredMap{Label: h.Annotations[annMap], Bytes: size, UpdatedAt: h.Spec.UpdatedAt.Time})
	}
	return out, nil
}

// LoadMap implements engine.MapStore.
func (n *Notes) LoadMap(ctx context.Context, label string) ([]byte, error) {
	var head mcell.MemoryCell
	if err := n.c.Get(ctx, client.ObjectKey{Namespace: n.ns, Name: mapHeadName(label)}, &head); err != nil {
		return nil, err
	}
	parts, err := strconv.Atoi(head.Annotations[annMapParts])
	if err != nil || parts < 1 || parts > maxCellMap/mapPartBytes+1 {
		return nil, fmt.Errorf("map %s: head cell names %q parts", label, head.Annotations[annMapParts])
	}
	var out []byte
	for i := range parts {
		var c mcell.MemoryCell
		if err := n.c.Get(ctx, client.ObjectKey{Namespace: n.ns, Name: mapPartName(label, head.Labels[labelMapVer], i)}, &c); err != nil {
			return nil, fmt.Errorf("map %s, part %d of %d: %w", label, i+1, parts, err)
		}
		b, err := base64.StdEncoding.DecodeString(c.Spec.Data["part"].Bytes)
		if err != nil {
			return nil, fmt.Errorf("map %s, part %d of %d: %w", label, i+1, parts, err)
		}
		out = append(out, b...)
	}
	if got := sum(string(out)); got != head.Annotations[annMapSHA] {
		return nil, fmt.Errorf("map %s: its parts do not add up to what was written", label)
	}
	return out, nil
}

// PutMap implements engine.MapStore.
func (n *Notes) PutMap(ctx context.Context, label string, snapshot []byte) error {
	if len(snapshot) > maxCellMap {
		return fmt.Errorf("map %s takes %d bytes, at most %d fit", label, len(snapshot), maxCellMap)
	}
	sha := sum(string(snapshot))
	// The time is in the version, so a second write of the same bytes never
	// meets the parts a failed one left.
	ver := sum(sha + "\x00" + strconv.FormatInt(time.Now().UnixNano(), 10))[:12]
	parts := 0
	for rest := snapshot; parts == 0 || len(rest) > 0; parts++ {
		cut := min(len(rest), mapPartBytes)
		c := n.mapCell(mapPartName(label, ver, parts), storeMapPart, label, ver)
		c.Spec.Data = map[string]mcell.DataEntry{"part": {Bytes: b64(rest[:cut]), Mime: "application/octet-stream"}}
		if err := n.c.Create(ctx, c); err != nil {
			_ = n.dropMapParts(context.WithoutCancel(ctx), label, func(v string) bool { return v == ver })
			return err
		}
		rest = rest[cut:]
	}
	head := n.mapCell(mapHeadName(label), storeMapHead, label, ver)
	head.Annotations[annMapSHA], head.Annotations[annMapParts], head.Annotations[annMapBytes] = sha, strconv.Itoa(parts), strconv.Itoa(len(snapshot))
	if err := n.upsert(ctx, head); err != nil {
		// The write may have landed all the same: the new parts go only when the
		// head is seen not to name them.
		cctx := context.WithoutCancel(ctx)
		var cur mcell.MemoryCell
		if gerr := n.c.Get(cctx, client.ObjectKeyFromObject(head), &cur); client.IgnoreNotFound(gerr) == nil && cur.Labels[labelMapVer] != ver {
			_ = n.dropMapParts(cctx, label, func(v string) bool { return v == ver })
		}
		return err
	}
	// The map is stored; parts of an older version that stay are swept later.
	_ = n.dropMapParts(ctx, label, func(v string) bool { return v != ver })
	return nil
}

// DeleteMap implements engine.MapStore: the parts first, so a deletion that
// fails on the way leaves a head to find and delete again, and no content that
// nothing names.
func (n *Notes) DeleteMap(ctx context.Context, label string) error {
	if err := n.dropMapParts(ctx, label, func(string) bool { return true }); err != nil {
		return err
	}
	return client.IgnoreNotFound(n.c.Delete(ctx, &mcell.MemoryCell{ObjectMeta: metav1.ObjectMeta{Name: mapHeadName(label), Namespace: n.ns}}))
}

// listMapParts lists part cells without their content.
func (n *Notes) listMapParts(ctx context.Context, sel client.MatchingLabels) ([]metav1.PartialObjectMetadata, error) {
	l := &metav1.PartialObjectMetadataList{}
	l.SetGroupVersionKind(mcell.GroupVersion.WithKind("MemoryCellList"))
	err := n.c.List(ctx, l, client.InNamespace(n.ns), sel)
	return l.Items, err
}

func (n *Notes) dropMapParts(ctx context.Context, label string, drop func(version string) bool) error {
	parts, err := n.listMapParts(ctx, client.MatchingLabels{labelKind: storeMapPart, labelMap: sum(label)[:32]})
	if err != nil {
		return err
	}
	for _, p := range parts {
		if !drop(p.Labels[labelMapVer]) {
			continue
		}
		if err := n.c.Delete(ctx, &mcell.MemoryCell{ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: n.ns}}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// leftoverMapPart is the age at which a part no head names is taken for one a
// killed server left, and not for one being written now.
const leftoverMapPart = time.Hour

// SweepMaps removes part cells that no head names.
func (n *Notes) SweepMaps(ctx context.Context) error {
	heads, err := n.listMapParts(ctx, client.MatchingLabels{labelKind: storeMapHead})
	if err != nil {
		return err
	}
	live := map[string]bool{}
	for _, h := range heads {
		live[h.Labels[labelMap]+"/"+h.Labels[labelMapVer]] = true
	}
	parts, err := n.listMapParts(ctx, client.MatchingLabels{labelKind: storeMapPart})
	if err != nil {
		return err
	}
	for _, p := range parts {
		if live[p.Labels[labelMap]+"/"+p.Labels[labelMapVer]] || time.Since(p.CreationTimestamp.Time) < leftoverMapPart {
			continue
		}
		if err := n.c.Delete(ctx, &mcell.MemoryCell{ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: n.ns}}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}
