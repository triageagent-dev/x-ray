// Package shard spreads tenants over the replicas of a server (ADR-073). A
// tenant belongs to one of a fixed number of shards; the shard map names the
// replica that writes a shard and the ones that also answer its searches; a
// lease per replica says which replicas may still be trusted to act on that.
//
// The protocol is modelled in docs/tla/Shard.tla. The names of its rules stand
// next to the code that keeps them.
package shard

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"slices"
	"strings"
	"time"
)

// Count is the number of shards. It is part of what is stored: a cell carries
// the number of its shard, so another count means labelling every cell again.
const Count = 64

var ( // never changed outside of tests (SpeedUpForTest)
	// RenewEvery is how often a replica renews its lease.
	RenewEvery = 2 * time.Second
	// TrustFor is how long a replica acts on its lease after it sent the last
	// renewal that succeeded (SelfStop).
	TrustFor = 10 * time.Second
	// WaitFor is how long a lease must stay unchanged before the leader takes it
	// that its owner has stopped. It is longer than TrustFor by more than two
	// clocks can drift apart in that time.
	WaitFor = 15 * time.Second
)

// SpeedUpForTest divides every waiting time by n and returns what undoes it. Call it
// before anything of this package runs.
func SpeedUpForTest(n time.Duration) (undo func()) {
	all := []*time.Duration{&RenewEvery, &TrustFor, &WaitFor, &readMapEvery, &callTimeout, &stallAfter, &askEvery}
	was := make([]time.Duration, len(all))
	for i, d := range all {
		was[i] = *d
		*d /= n
	}
	return func() {
		for i, d := range all {
			*d = was[i]
		}
	}
}

// Of returns the shard of a tenant.
func Of(tenant string) int {
	h := sha256.Sum256([]byte("shard\x00" + tenant))
	return int(binary.BigEndian.Uint64(h[:8]) % Count)
}

// NewID returns the id of one life of a replica: the pod's name and a random
// part. A replica takes a new one at each start and after it lost its lease, so
// nothing given to its former life applies to it.
func NewID(pod string) string {
	b := make([]byte, 5)
	_, _ = rand.Read(b) // never fails (crypto/rand)
	return pod + "-" + hex.EncodeToString(b)
}

// PodOf returns the pod an id is a life of.
func PodOf(id string) string {
	if i := strings.LastIndexByte(id, '-'); i > 0 {
		return id[:i]
	}
	return id
}

// Holders are the replicas of one shard.
type Holders struct {
	// Primary makes the writes of the shard, and answers its searches.
	Primary string `json:"p,omitempty"`
	// Readers follow the store and answer searches. The primary waits for each of
	// them before it confirms a write.
	Readers []string `json:"r,omitempty"`
	// Joining are replicas the leader has given the shard to and the primary has not
	// counted in yet. They answer nothing, and no write waits for them. The primary
	// makes one a reader (AskFirst); the leader never does.
	Joining []string `json:"j,omitempty"`
	// Leaving are holders the leader asks to give the shard up. Each stops
	// answering first and then takes itself out (AskLeave).
	Leaving []string `json:"l,omitempty"`
}

// Holds reports whether id is a holder.
func (h Holders) Holds(id string) bool {
	return id != "" && (h.Primary == id || slices.Contains(h.Readers, id) || slices.Contains(h.Joining, id))
}

func (h Holders) all() []string {
	out := slices.Concat(h.Readers, h.Joining)
	if h.Primary != "" {
		out = append(out, h.Primary)
	}
	return out
}

func (h Holders) clone() Holders {
	return Holders{Primary: h.Primary, Readers: slices.Clone(h.Readers), Joining: slices.Clone(h.Joining), Leaving: slices.Clone(h.Leaving)}
}

// Map says who holds each shard.
type Map [Count]Holders

func (m *Map) clone() *Map {
	out := new(Map)
	for i := range m {
		out[i] = m[i].clone()
	}
	return out
}

// Leave takes id out of shard s, by id itself, after it stopped answering for
// it. A primary hands over to a reader; which one is the caller's choice with
// next, "" for the first.
func (h *Holders) Leave(id, next string) {
	h.Leaving = without(h.Leaving, id)
	if h.Primary != id {
		h.Readers, h.Joining = without(h.Readers, id), without(h.Joining, id)
		return
	}
	h.Primary = ""
	if len(h.Readers) == 0 {
		return
	}
	if !slices.Contains(h.Readers, next) {
		next = h.Readers[0]
	}
	h.Primary, h.Readers = next, without(h.Readers, next)
}

func without(ids []string, id string) []string {
	return slices.DeleteFunc(slices.Clone(ids), func(x string) bool { return x == id })
}
