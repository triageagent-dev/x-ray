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
		h.Readers = slices.DeleteFunc(h.Readers, dead)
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
			} else if id := lightest(func(string) bool { return true }); id != "" {
				h.Primary = id
				load[id] += weight(s)
			}
		}
		// A holder that is leaving does not count: its place is filled first.
		for h.Primary != "" && len(h.Readers)-len(h.Leaving) < v.Readers {
			id := lightest(func(id string) bool { return !h.Holds(id) })
			if id == "" {
				break
			}
			h.Readers = append(h.Readers, id)
			load[id] += weight(s)
		}
		if len(h.Leaving) > 0 {
			moving++
		}
	}

	// Balance: a holder that is spare is asked to leave; without one, the heaviest
	// replica is asked to give a shard to the lightest, whose place the loop
	// above fills in the next plan. Only a shard that every holder of
	// answers for is touched, so searches always have somewhere to go.
	for s := range out {
		h := &out[s]
		if moving >= v.MaxMoves {
			break
		}
		if h.Primary == "" || len(h.Leaving) > 0 || slices.ContainsFunc(h.all(), func(id string) bool { return !live[id] || !answers(id, s) }) {
			continue
		}
		heavy := slices.MaxFunc(h.all(), func(a, b string) int { return load[a] - load[b] })
		w := weight(s)
		spare := len(h.Readers) > v.Readers
		if !spare {
			to := lightest(func(id string) bool { return !h.Holds(id) })
			// The gain must be real, or two replicas would pass a shard back and forth.
			if to == "" || load[heavy]-load[to] <= w {
				continue
			}
			h.Readers = append(h.Readers, to)
			load[to] += w
		}
		h.Leaving = append(h.Leaving, heavy)
		load[heavy] -= w
		moving++
	}
	if equal(m, out) {
		return nil
	}
	return out
}

func equal(a, b *Map) bool {
	for i := range a {
		if a[i].Primary != b[i].Primary || !slices.Equal(a[i].Readers, b[i].Readers) || !slices.Equal(a[i].Leaving, b[i].Leaving) {
			return false
		}
	}
	return true
}
