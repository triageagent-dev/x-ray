package cellstore

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/tenantmaps"
)

// The references to tenants' maps (tenantmaps.Store, ADR-074): a small cell a map,
// that names a file in a registry and holds nothing of it.
const storeMapRef = "tenant-map-ref"

func mapRefName(label string) string { return "tr-" + sum(label)[:30] }

func (n *Notes) mapRefCell(r tenantmaps.Ref) (*mcell.MemoryCell, error) {
	label := engine.OwnedMapLabel(r.Tenant, r.Name)
	c := n.mapCell(mapRefName(label), storeMapRef, label, "")
	delete(c.Labels, labelMapVer)
	c.Labels[LabelShard] = strconv.Itoa(ShardOf(label))
	b, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	c.Spec.Content = "a tenant's map in a registry"
	c.Spec.Data = map[string]mcell.DataEntry{"record": {Bytes: b64(b), Mime: "application/json"}}
	return c, nil
}

// MapRefs implements tenantmaps.Store. A cell that cannot be read is reported and
// does not hide the others.
func (n *Notes) MapRefs(ctx context.Context) ([]tenantmaps.Ref, error) {
	cells, err := n.list(ctx, client.MatchingLabels{labelKind: storeMapRef})
	if err != nil {
		return nil, err
	}
	var out []tenantmaps.Ref
	for _, c := range cells {
		var r tenantmaps.Ref
		if err := decode(c, &r); err != nil {
			continue
		}
		if c.Name != mapRefName(engine.OwnedMapLabel(r.Tenant, r.Name)) {
			continue // a cell somebody made by hand under another name could stand in for a map
		}
		r.Version = c.ResourceVersion
		out = append(out, r)
	}
	return out, nil
}

// PutMapRef implements tenantmaps.Store.
func (n *Notes) PutMapRef(ctx context.Context, r tenantmaps.Ref) (tenantmaps.Ref, error) {
	c, err := n.mapRefCell(r)
	if err != nil {
		return r, err
	}
	if r.Version == "" {
		err = n.c.Create(ctx, c)
	} else {
		c.ResourceVersion = r.Version
		err = n.c.Update(ctx, c)
	}
	if apierrors.IsAlreadyExists(err) || apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return r, tenantmaps.ErrChanged
	}
	if err != nil {
		return r, fmt.Errorf("store the reference: %w", err)
	}
	r.Version = c.ResourceVersion
	return r, nil
}

// DeleteMapRef implements tenantmaps.Store. With a version it deletes that one only.
func (n *Notes) DeleteMapRef(ctx context.Context, r tenantmaps.Ref) (bool, error) {
	c := &mcell.MemoryCell{ObjectMeta: metav1.ObjectMeta{Name: mapRefName(engine.OwnedMapLabel(r.Tenant, r.Name)), Namespace: n.ns}}
	var opts []client.DeleteOption
	if r.Version != "" {
		opts = append(opts, client.Preconditions{ResourceVersion: &r.Version})
	}
	err := n.c.Delete(ctx, c, opts...)
	if apierrors.IsConflict(err) {
		return false, tenantmaps.ErrChanged
	}
	return err == nil, client.IgnoreNotFound(err)
}

var _ tenantmaps.Store = (*Notes)(nil)
