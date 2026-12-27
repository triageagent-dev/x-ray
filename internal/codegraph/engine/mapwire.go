package engine

// The form a map travels in from a person's machine to their tenant
// (ADR-072): gzip over one JSON record per line, a node or an edge each. It is
// not the snapshot file. A snapshot is gob, which its own documentation says is
// not hardened against hostile input, and an upload comes from outside. Here
// every record is small, and the reader counts them as they arrive, so what one
// upload can make the server hold is bounded before it is held.
//
// It carries no vectors: the server embeds with its own model, so whoever sends
// the map needs no embedder, and no vector of another model can get in. It also
// carries no path of the sender's machine.

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

const (
	mapWireVersion = 1
	// maxWireRecord bounds one line, so the text of one node.
	maxWireRecord = 1 << 20
	maxWireRel    = 1024
)

// ErrMapTooLarge is an upload over one of the server's limits.
var ErrMapTooLarge = errors.New("map is too large")

// mapRecord is one line: the head (V), the file the next records belong to
// (File), a node or an edge.
type mapRecord struct {
	V             int              `json:"v,omitempty"`
	Summary       string           `json:"summary,omitempty"`
	SummarySource string           `json:"summarySource,omitempty"`
	Facts         int              `json:"facts,omitempty"`
	File          string           `json:"file,omitempty"`
	Node          *parser.NodeInfo `json:"node,omitempty"`
	Edge          *parser.EdgeInfo `json:"edge,omitempty"`
}

// EncodeMapUpload writes s as an upload.
func EncodeMapUpload(w io.Writer, s *Snapshot) error {
	gz := gzip.NewWriter(w)
	bw := bufio.NewWriter(gz)
	put := func(r mapRecord) error {
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if len(b) >= maxWireRecord {
			return fmt.Errorf("%w: one node or edge of %s is %d bytes, at most %d fit", ErrMapTooLarge, recordName(r), len(b), maxWireRecord-1)
		}
		if _, err := bw.Write(b); err != nil {
			return err
		}
		return bw.WriteByte('\n')
	}
	// The label is the sender's; the server gives the map its own.
	summary := strings.TrimPrefix(s.Header.Summary, s.Header.Label+": ")
	if err := put(mapRecord{V: mapWireVersion, Summary: summary, SummarySource: s.Header.SummarySource, Facts: s.Header.Facts}); err != nil {
		return err
	}
	rels := make([]string, 0, len(s.Body.Files))
	for rel := range s.Body.Files {
		rels = append(rels, rel)
	}
	sort.Strings(rels)
	for _, rel := range rels {
		if err := put(mapRecord{File: rel}); err != nil {
			return err
		}
		res := s.Body.Files[rel]
		for i := range res.Nodes {
			if err := put(mapRecord{Node: &res.Nodes[i]}); err != nil {
				return err
			}
		}
		for i := range res.Edges {
			if err := put(mapRecord{Edge: &res.Edges[i]}); err != nil {
				return err
			}
		}
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	return gz.Close()
}

func recordName(r mapRecord) string {
	switch {
	case r.Node != nil:
		return r.Node.FilePath
	case r.Edge != nil:
		return r.Edge.File
	}
	return "the map"
}

// MapLimits bounds what a tenant may keep. The zero value refuses every upload.
type MapLimits struct {
	MaxMaps  int   // maps per tenant
	MaxBytes int64 // one upload as sent, compressed
	MaxNodes int   // nodes of one map; it may have ten times as many edges
}

// inflated is how many times its compressed size an upload may unpack to. Text
// compresses about 4 to 8 times.
const inflated = 16

// decodeMapUpload reads an upload into a snapshot with no label, vectors or path.
func decodeMapUpload(r io.Reader, lim MapLimits) (*Snapshot, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("not a map upload: %w", err)
	}
	defer gz.Close()
	maxText := lim.MaxBytes * inflated
	lr := &io.LimitedReader{R: gz, N: maxText + 1}
	sc := bufio.NewScanner(lr)
	sc.Buffer(make([]byte, 64<<10), maxWireRecord)

	s := &Snapshot{Header: SnapshotHeader{Version: snapshotVersion}, Body: SnapshotBody{Files: map[string]parser.Result{}}}
	line, rel, nodes, edges := 0, "", 0, 0
	for sc.Scan() {
		if lr.N <= 0 {
			break
		}
		line++
		var rec mapRecord
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if line == 1 {
			if rec.V != mapWireVersion {
				return nil, fmt.Errorf("map upload version %d; this server reads %d", rec.V, mapWireVersion)
			}
			s.Header.Summary, s.Header.SummarySource, s.Header.Facts = rec.Summary, rec.SummarySource, rec.Facts
			continue
		}
		switch {
		case rec.File != "":
			if len(rec.File) > maxWireRel || strings.Contains(rec.File, "//") || strings.ContainsRune(rec.File, 0) {
				return nil, fmt.Errorf("line %d: %.80q is not a file name", line, rec.File)
			}
			rel = rec.File
			if _, dup := s.Body.Files[rel]; dup {
				return nil, fmt.Errorf("line %d: file %.80q is listed twice", line, rel)
			}
			s.Body.Files[rel] = parser.Result{}
		case rel == "":
			return nil, fmt.Errorf("line %d: a node or edge before any file", line)
		case rec.Node != nil:
			if rec.Node.Kind == "" || rec.Node.Kind == memoryKind {
				return nil, fmt.Errorf("line %d: a map holds no node of kind %q; a memory is saved with remember", line, rec.Node.Kind)
			}
			if nodes++; nodes > lim.MaxNodes {
				return nil, fmt.Errorf("%w: more than %d nodes", ErrMapTooLarge, lim.MaxNodes)
			}
			res := s.Body.Files[rel]
			res.Nodes = append(res.Nodes, *rec.Node)
			s.Body.Files[rel] = res
		case rec.Edge != nil:
			if edges++; edges > 10*lim.MaxNodes {
				return nil, fmt.Errorf("%w: more than %d edges", ErrMapTooLarge, 10*lim.MaxNodes)
			}
			res := s.Body.Files[rel]
			res.Edges = append(res.Edges, *rec.Edge)
			s.Body.Files[rel] = res
		default:
			return nil, fmt.Errorf("line %d: neither a file, a node nor an edge", line)
		}
	}
	if err := sc.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return nil, fmt.Errorf("%w: line %d is over %d bytes", ErrMapTooLarge, line+1, maxWireRecord)
		}
		return nil, fmt.Errorf("after line %d: %w", line, err)
	}
	if lr.N <= 0 {
		return nil, fmt.Errorf("%w: it unpacks to more than %d MiB", ErrMapTooLarge, maxText>>20)
	}
	if nodes == 0 {
		return nil, fmt.Errorf("the map has no nodes")
	}
	return s, nil
}
