package hub

import (
	"encoding/json"
	"testing"
	"time"
)

func TestSubscribeVisible_CutsFramesToTheSubscribersMaps(t *testing.T) {
	ResetForTest()
	defer ResetForTest()
	all, stopAll := Subscribe()
	defer stopAll()
	cc, stopCC := SubscribeVisible(func(l string) bool { return l == "mem.cc" || l == "xray" })
	defer stopCC()

	PublishHit(HitEvent{QNs: []string{"mem.den//a.md::a", "mem.cc//b.md::b", "xray//c.go::C"}, Kinds: []string{"Memory", "Memory", "Func"}, Query: "private words"})
	PublishHit(HitEvent{QNs: []string{"mem.den//only.md::x"}})

	read := func(ch <-chan Frame) []HitEvent {
		var out []HitEvent
		for {
			select {
			case f := <-ch:
				var e HitEvent
				_ = json.Unmarshal(f.Data, &e)
				out = append(out, e)
			case <-time.After(50 * time.Millisecond):
				return out
			}
		}
	}
	if got := read(all); len(got) != 2 || len(got[0].QNs) != 3 || got[0].Query != "private words" {
		t.Fatalf("an unfiltered subscriber must get everything: %+v", got)
	}
	got := read(cc)
	if len(got) != 1 {
		t.Fatalf("a frame with nothing visible must be dropped: %+v", got)
	}
	if len(got[0].QNs) != 2 || got[0].QNs[0] != "mem.cc//b.md::b" || got[0].Kinds[0] != "Memory" || got[0].QNs[1] != "xray//c.go::C" {
		t.Fatalf("frame not cut to the visible maps: %+v", got[0])
	}
	if got[0].Query != "" {
		t.Fatal("a filtered subscriber received another caller's query text")
	}
}
