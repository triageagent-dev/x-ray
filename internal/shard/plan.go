package shard

import (
	"maps"
	"slices"
)

// View is what the leader knows of the replicas when it plans.
type View struct {
	// Live are the replicas that may be given shards.
	Live []string
	// Gone are the ones whose lease was ended and waited out (Evict). Only these
	// are taken out of the map by the leader. An id in the map that is in
	// neither list is left where it is: it may still act.
	Gone map[string]bool
	// Answers reports whether a replica answers searches for a shard, as it says
	// on its lease. nil: unknown.
	Answers func(id string, s int) bool
	// Weight is the size of a shard; nil counts every shard as 1.
	Weight func(s int) int
	// Readers is how many readers a shard should have.
	Readers int
	// MaxMoves is how many shards may be on the move at once, for balance. A lost
	// holder is always replaced.
	MaxMoves int
}

// Plan returns the map that follows from m, or nil when nothing changes. It
// never takes a shard from a replica that may still act on it.
func Plan(m *Map, v View) *Map {
	out := m.clone()
	live := map[string]bool{}
	for _, id := range v.Live {
		if !v.Gone[id] {
			live[id] = true
		}
	}
	answers := func(id string, s int) bool { return v.Answers != nil && v.Answers(id, s) }
	weight := func(s int) int {
		if v.Weight == nil {
			return 1
		}
		return max(1, v.Weight(s))
	}

	load := map[string]int{}
	for id := range live {
		load[id] = 0
	}
	for s := range out {
		h := &out[s]
		dead := func(id string) bool { return v.Gone[id] }
		h.Readers, h.Joining = slices.DeleteFunc(h.Readers, dead), slices.DeleteFunc(h.Joining, dead)
		h.Leaving = slices.DeleteFunc(h.Leaving, func(id string) bool { return dead(id) || !h.Holds(id) })
		if dead(h.Primary) {
			h.Primary = ""
		}
		for _, id := range h.all() {
			if live[id] {
				load[id] += weight(s)
			}
		}
	}
	// lightest returns the live replica with the least load that ok accepts.
	lightest := func(ok func(string) bool) string {
		best := ""
		for _, id := range slices.Sorted(maps.Keys(live)) {
			if ok(id) && (best == "" || load[id] < load[best]) {
				best = id
			}
		}
		return best
	}

	moving := 0
	for s := range out {
		h := &out[s]
		if h.Primary == "" {
			// A reader that answers searches has every confirmed change already. One
			// that is not live here may still be trusted, so it can be promoted too,
			// but only when there is no better one.
			best, rank := "", -1
			for _, id := range h.Readers {
				r := 0
				if live[id] {
					r++
				}
				if answers(id, s) {
					r += 2
				}
				if slices.Contains(h.Leaving, id) {
					r = 0
				}
				if r > rank {
					best, rank = id, r
				}
			}
			if best != "" {
				h.Primary, h.Readers = best, without(h.Readers, best)
			} else if len(h.Joining) > 0 && slices.ContainsFunc(h.Joining, func(id string) bool { return live[id] }) {
				// Nobody answers for the shard any more. One that has begun to load it is as
				// good as any: a primary loads it from the store before it does anything.
				i := slices.IndexFunc(h.Joining, func(id string) bool { return live[id] })
				h.Primary = h.Joining[i]
				h.Joining = without(h.Joining, h.Primary)
			} else if id := lightest(func(string) bool { return true }); id != "" {
				h.Primary = id
				load[id] += weight(s)
			}
		}
		// A holder that is leaving does not count: its place is filled first.
		for h.Primary != "" && h.spare() < v.Readers {
			id := lightest(func(id string) bool { return !h.Holds(id) })
			if id == "" {
				break
			}
			h.Joining = append(h.Joining, id)
			load[id] += weight(s)
		}
		if len(h.Leaving) > 0 || h.spare() > v.Readers {
			moving++
		}
	}

	// Balance, in two plans. First the lightest replica gets a shard of a heavier
	// one as well. When every holder answers searches for it, the new one too, the
	// heaviest is asked to leave. So a move never costs a shard a holder that answers.
	for s := range out {
		h := &out[s]
		if h.Primary == "" || len(h.Leaving) > 0 || slices.ContainsFunc(h.all(), func(id string) bool { return !live[id] || !answers(id, s) }) {
			continue
		}
		heavy := slices.MaxFunc(h.all(), func(a, b string) int { return load[a] - load[b] })
		w := weight(s)
		if h.spare() <= v.Readers {
			if moving >= v.MaxMoves {
				continue
			}
			to := lightest(func(id string) bool { return !h.Holds(id) })
			// The gain must be real, or two replicas would pass a shard back and forth.
			if to == "" || load[heavy]-load[to] <= w {
				continue
			}
			h.Joining = append(h.Joining, to)
			load[to] += w
			moving++
			continue
		}
		h.Leaving = append(h.Leaving, heavy)
		load[heavy] -= w
	}
	if equal(m, out) {
		return nil
	}
	return out
}

// spare is how many holders a shard has besides one, not counting those that leave.
func (h *Holders) spare() int { return len(h.Readers) + len(h.Joining) - len(h.Leaving) }

func equal(a, b *Map) bool {
	for i := range a {
		if a[i].Primary != b[i].Primary || !slices.Equal(a[i].Readers, b[i].Readers) || !slices.Equal(a[i].Joining, b[i].Joining) || !slices.Equal(a[i].Leaving, b[i].Leaving) {
			return false
		}
	}
	return true
}
