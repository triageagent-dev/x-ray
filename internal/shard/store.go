package shard

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	coordv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// MapName is the cell that holds the shard map.
const MapName = "xray-shard-map"

// Store reads and writes the shard map, one MemoryCell, and the leases. It makes
// its own client (Connect), so nobody can hand it one that reads from a cache: the
// rules hold only for what the API server has now.
type Store struct {
	c  client.Client
	ns string
}

// Connect returns the store in namespace ns of the cluster of cfg.
func Connect(cfg *rest.Config, ns string) (Store, error) {
	sc := runtime.NewScheme()
	if err := errors.Join(mcell.AddToScheme(sc), coordv1.AddToScheme(sc)); err != nil {
		return Store{}, err
	}
	c, err := client.New(cfg, client.Options{Scheme: sc}) // no cache: Options.Cache is not set
	if err != nil {
		return Store{}, fmt.Errorf("shard store: %w", err)
	}
	return Store{c: c, ns: ns}, nil
}

// Stored is a shard map as it was read, with the version a write is conditional on.
type Stored struct {
	Map  Map
	cell *mcell.MemoryCell // nil: there is none yet
}

// Read returns the map, an empty one when there is none.
func (s Store) Read(ctx context.Context) (*Stored, error) {
	var c mcell.MemoryCell
	err := s.c.Get(ctx, client.ObjectKey{Namespace: s.ns, Name: MapName}, &c)
	if apierrors.IsNotFound(err) {
		return &Stored{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("shard map: %w", err)
	}
	raw, err := base64.StdEncoding.DecodeString(c.Spec.Data["map"].Bytes)
	if err != nil {
		return nil, fmt.Errorf("shard map: %w", err)
	}
	var hs []Holders
	if err := json.Unmarshal(raw, &hs); err != nil {
		return nil, fmt.Errorf("shard map: %w", err)
	}
	if len(hs) != Count {
		return nil, fmt.Errorf("shard map has %d shards, this version knows %d", len(hs), Count)
	}
	out := &Stored{cell: &c}
	copy(out.Map[:], hs)
	return out, nil
}

// Write stores m if the map is still the one in from. A conflict means that
// somebody else changed it: read it and decide again.
func (s Store) Write(ctx context.Context, from *Stored, m *Map) error {
	raw, err := json.Marshal(m[:])
	if err != nil {
		return err
	}
	data := map[string]mcell.DataEntry{"map": {Bytes: base64.StdEncoding.EncodeToString(raw), Mime: "application/json"}}
	if from.cell != nil {
		c := from.cell.DeepCopy()
		c.Spec.Data = data
		c.Spec.UpdatedAt = metav1.Now()
		return s.c.Update(ctx, c)
	}
	return s.c.Create(ctx, &mcell.MemoryCell{
		ObjectMeta: metav1.ObjectMeta{Name: MapName, Namespace: s.ns, Labels: map[string]string{labelPrefix + "store": "shard-map"}},
		Spec: mcell.MemoryCellSpec{
			ID: MapName, Kind: "x-ray-shard-map", Scope: "private", Subject: "shards", Title: "Shard map",
			Content: "Which replica holds which shard (ADR-073).", Confidence: "1.0", Status: "active",
			CreatedAt: metav1.Now(), UpdatedAt: metav1.Now(), Data: data,
		},
	})
}

// GiveUp takes id out of shard s after it stopped answering for it, and hands a
// primary's place to next (see Holders.Leave). It tries again when another write
// came first.
func (s Store) GiveUp(ctx context.Context, sh int, id, next string) error {
	for {
		st, err := s.Read(ctx)
		if err != nil {
			return err
		}
		if !st.Map[sh].Holds(id) {
			return nil
		}
		m := st.Map.clone()
		m[sh].Leave(id, next)
		if err := s.Write(ctx, st, m); !apierrors.IsConflict(err) {
			return err
		}
	}
}

// ForTest returns a store on a client of a test, which must answer as the API
// server does (internal/kubetest).
func ForTest(c client.Client, ns string) Store { return Store{c: c, ns: ns} }
