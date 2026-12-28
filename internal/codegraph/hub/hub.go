// Package hub is a package-level singleton event hub: it broadcasts graph
// "hit" (search) and "change" (incremental update) events to connected
// WebSocket clients so the UI can render a live "graph in use" effect.
//
// Ported from an earlier multi-tenant memory hub, trimmed for a single-process
// local tool: xray-memory has no auth, no tenant/grant filtering, and no
// multi-replica gossip, so those layers (and the userHash-scoped subscribe
// variant they required) are left out entirely — every subscriber sees every
// frame.
package hub

import (
	"encoding/json"
	"strings"
	"sync"
)

// FrameType is the WebSocket envelope's explicit discriminator (see Frame).
// An explicit field beats shape-sniffing the payload: HitEvent and
// ChangeEvent don't overlap today, but a client should never have to guess
// which one it received from field presence alone.
type FrameType string

const (
	// FrameHit marks a Frame whose Data is a HitEvent.
	FrameHit FrameType = "hit"
	// FrameChange marks a Frame whose Data is a ChangeEvent.
	FrameChange FrameType = "change"
)

// Frame is the one wire envelope every subscriber receives over GET /ws:
// `{"type": "hit"|"change", "data": <payload>}`. json.RawMessage lets
// broadcast marshal the payload once and every subscriber decode it
// independently, without a second round of re-marshaling per client.
type Frame struct {
	Type FrameType       `json:"type"`
	Data json.RawMessage `json:"data"`
}

// HitEvent is broadcast whenever a search resolves (over any surface — MCP,
// HTTP /search, or a direct in-process call, see index.Index.Search's own
// comment for why that one call site is authoritative).
type HitEvent struct {
	QNs   []string `json:"qns"`
	Query string   `json:"query,omitempty"`
	// Kinds is the per-hit node kind, parallel to QNs (same order, same
	// length) — one of "Func" "Test" "Class" "Type" "File" "Doc" "Section"
	// "Manifest". Added so a client can resolve a hit's category even when
	// that node isn't currently drawn on a bounded graph view. Additive
	// (omitempty): a caller that only has QNs still compiles and behaves as
	// before with Kinds left nil. A client that finds Kinds shorter than QNs
	// must fall back to QN-only behavior rather than index out of range.
	Kinds []string `json:"kinds,omitempty"`
}

// ChangeEvent is broadcast whenever the graph is updated in place, carrying
// the paths that were actually re-indexed — never the skipped (CGO-free
// build, minified) or unowned ones, since those describe no real graph
// change a client needs to react to.
type ChangeEvent struct {
	Op    string   `json:"op"` // "update"
	Paths []string `json:"paths,omitempty"`
}

// clients is the fan-out subscriber set. Package-level state guarded by its own mutex — one hub per process,
// no instance threaded through server construction, mirroring the reference
// implementation's own package-level singleton.
var (
	mu      sync.RWMutex
	clients = map[chan Frame]func(label string) bool{} // value: what the subscriber may see; nil sees all
)

// Subscribe registers a new fan-out subscriber and returns a receive-only
// channel of Frame envelopes plus an unsubscribe func the caller must invoke
// exactly once (typically via defer) when the connection closes.
//
// The channel is buffered at 8 and every send to it is non-blocking (see
// broadcast) — a slow reader drops frames rather than stalling a publisher.
// This is a live "in use" indicator, not a durable event log: a dropped frame
// just means one search's highlight animation is missed, not a correctness
// problem, and a publisher (every search request) must never be made to wait
// on a WebSocket write.
func Subscribe() (<-chan Frame, func()) { return SubscribeVisible(nil) }

// SubscribeVisible is Subscribe for a subscriber that may see only some maps:
// a frame is cut to the nodes whose map label visible accepts, and dropped
// when none is left. nil sees everything.
func SubscribeVisible(visible func(label string) bool) (<-chan Frame, func()) {
	ch := make(chan Frame, 8)
	mu.Lock()
	clients[ch] = visible
	mu.Unlock()
	return ch, func() { unsubscribe(ch) }
}

// LabelOf is the map label of a qualified name or path ("label//rest").
func LabelOf(qn string) string {
	if i := strings.Index(qn, "//"); i >= 0 {
		return qn[:i]
	}
	return qn
}

// visibleCopy cuts an event to what visible accepts; ok is false when nothing
// of a non-empty event is left.
func visibleCopy(v any, visible func(string) bool) (any, bool) {
	switch e := v.(type) {
	case HitEvent:
		// The query text stays off a filtered subscriber's feed: the search may
		// have come from another tenant, even when it hit a shared map.
		var out HitEvent
		for i, qn := range e.QNs {
			if !visible(LabelOf(qn)) {
				continue
			}
			out.QNs = append(out.QNs, qn)
			if i < len(e.Kinds) {
				out.Kinds = append(out.Kinds, e.Kinds[i])
			}
		}
		if len(out.QNs) == 0 && len(e.QNs) > 0 {
			return nil, false
		}
		return out, true
	case ChangeEvent:
		out := ChangeEvent{Op: e.Op}
		for _, p := range e.Paths {
			if visible(LabelOf(p)) {
				out.Paths = append(out.Paths, p)
			}
		}
		if len(out.Paths) == 0 && len(e.Paths) > 0 {
			return nil, false
		}
		return out, true
	}
	return v, true
}

func unsubscribe(ch chan Frame) {
	mu.Lock()
	delete(clients, ch)
	mu.Unlock()
	close(ch)
}

// PublishHit broadcasts a search's hits to all connected subscribers.
func PublishHit(evt HitEvent) { broadcast(FrameHit, evt) }

// PublishChange broadcasts a graph-update event to all connected subscribers.
func PublishChange(evt ChangeEvent) { broadcast(FrameChange, evt) }

// broadcast marshals v and sends it to every connected subscriber tagged with
// kind, non-blocking (a full subscriber channel drops the frame rather than
// stalling the publisher — see Subscribe's doc comment). Skips the
// marshal/lock entirely when there are no subscribers, since PublishHit/
// PublishChange are called from every search/update regardless of whether
// anyone is watching.
func broadcast(kind FrameType, v any) {
	mu.RLock()
	n := len(clients)
	if n == 0 {
		mu.RUnlock()
		return
	}
	b, err := json.Marshal(v)
	if err != nil {
		mu.RUnlock()
		return
	}
	f := Frame{Type: kind, Data: b}
	for ch, visible := range clients {
		out := f
		if visible != nil {
			cut, ok := visibleCopy(v, visible)
			if !ok {
				continue
			}
			cb, err := json.Marshal(cut)
			if err != nil {
				continue
			}
			out = Frame{Type: kind, Data: cb}
		}
		select {
		case ch <- out:
		default:
		}
	}
	mu.RUnlock()
}

// ResetForTest restores the hub to its zero state (no clients) so tests don't leak state across each other through this
// package-level singleton.
func ResetForTest() {
	mu.Lock()
	clients = map[chan Frame]func(label string) bool{}
	mu.Unlock()
}
