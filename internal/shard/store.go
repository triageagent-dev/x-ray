package shard

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
)

// MapName is the cell that holds the shard map.
const MapName = "xray-shard-map"

// MapStore reads and writes the shard map, one MemoryCell. Its client must read
// from the API server and not from a cache.
type MapStore struct {
	C  client.Client
	NS string
}

// Stored is a shard map as it was read, with the version a write is conditional on.
type Stored struct {
	Map  Map
	cell *mcell.MemoryCell // nil: there is none yet
}

// Read returns the map, an empty one when there is none.
func (s MapStore) Read(ctx context.Context) (*Stored, error) {
	var c mcell.MemoryCell
	err := s.C.Get(ctx, client.ObjectKey{Namespace: s.NS, Name: MapName}, &c)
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
func (s MapStore) Write(ctx context.Context, from *Stored, m *Map) error {
	raw, err := json.Marshal(m[:])
	if err != nil {
		return err
	}
	data := map[string]mcell.DataEntry{"map": {Bytes: base64.StdEncoding.EncodeToString(raw), Mime: "application/json"}}
	if from.cell != nil {
		c := from.cell.DeepCopy()
		c.Spec.Data = data
		c.Spec.UpdatedAt = metav1.Now()
		return s.C.Update(ctx, c)
	}
	return s.C.Create(ctx, &mcell.MemoryCell{
		ObjectMeta: metav1.ObjectMeta{Name: MapName, Namespace: s.NS, Labels: map[string]string{labelPrefix + "store": "shard-map"}},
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
func (s MapStore) GiveUp(ctx context.Context, sh int, id, next string) error {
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
