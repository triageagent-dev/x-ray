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
//
// The same lines, as version 2, are the file a map has in a registry (ADR-074):
// there the head names the model and every node may bring its vector.

import (
	"bufio"
	"compress/gzip"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"

	"filippo.io/age"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

const (
	mapWireVersion     = 1
	mapArtifactVersion = 2
	// maxWireRecord bounds one line, so the text of one node.
	maxWireRecord = 1 << 20
	maxWireRel    = 1024
)

var (
	// ErrMapTooLarge is an upload over one of the server's limits.
	ErrMapTooLarge = errors.New("map is too large")
	// ErrOtherModel is a map whose vectors were made for another embedding setup.
	ErrOtherModel = errors.New("the map was embedded for another model")
	// ErrMapKey is an encrypted map that the given key does not open.
	ErrMapKey = errors.New("the map is not encrypted for this key")
)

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
	// Version 2 only. The head: the setup the vectors were made with, and the
	// summary's. Vec is that of this node, or in the head that of the summary.
	Model *EmbedFingerprint `json:"model,omitempty"`
	Vec   wireVec           `json:"vec,omitempty"`
}

// wireVec is a vector as base64 of its little-endian float32 numbers.
type wireVec []float32

func (v wireVec) MarshalJSON() ([]byte, error) {
	b := make([]byte, 0, 4*len(v))
	for _, x := range v {
		b = binary.LittleEndian.AppendUint32(b, math.Float32bits(x))
	}
	return json.Marshal(b)
}

func (v *wireVec) UnmarshalJSON(j []byte) error {
	var b []byte
	if err := json.Unmarshal(j, &b); err != nil {
		return err
	}
	if len(b)%4 != 0 {
		return errors.New("a vector is not a row of 4-byte numbers")
	}
	out := make(wireVec, len(b)/4)
	for i := range out {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	*v = out
	return nil
}

// check refuses a vector that search cannot compare with: of another length, or
// with a length in space that is zero or no number.
func (v wireVec) check(dims int) error {
	if len(v) != dims {
		return fmt.Errorf("a vector has %d numbers, not %d", len(v), dims)
	}
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 || math.IsNaN(sum) || sum > math.MaxFloat32 {
		return errors.New("a vector is zero, too large or holds something that is no number")
	}
	return nil
}

// EncodeMapUpload writes s as an upload.
func EncodeMapUpload(w io.Writer, s *Snapshot) error { return encodeMap(w, s, mapWireVersion, false) }

// EncodeMapArtifact writes s as the file a map has in a registry. With vectors,
// every node must have one in s.Body.Cache, made as s.Header.Fingerprint says.
// recipient is an age public key to encrypt for, "" for none.
func EncodeMapArtifact(w io.Writer, s *Snapshot, vectors bool, recipient string) error {
	if recipient == "" {
		return encodeMap(w, s, mapArtifactVersion, vectors)
	}
	to, err := age.ParseX25519Recipient(strings.TrimSpace(recipient))
	if err != nil {
		return fmt.Errorf("the public key to encrypt for: %w", err)
	}
	aw, err := age.Encrypt(w, to)
	if err != nil {
		return err
	}
	if err := encodeMap(aw, s, mapArtifactVersion, vectors); err != nil {
		return err
	}
	return aw.Close()
}

func encodeMap(w io.Writer, s *Snapshot, version int, vectors bool) error {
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
	nodes := 0
	for _, res := range s.Body.Files {
		nodes += len(res.Nodes)
	}
	head := mapRecord{V: version, Summary: summary, SummarySource: s.Header.SummarySource, Facts: s.Header.Facts}
	if vectors {
		head.Model, head.Vec = &s.Header.Fingerprint, s.Header.SummaryVec
		if err := head.Vec.check(s.Header.Fingerprint.Dims); err != nil {
			return fmt.Errorf("the summary: %w", err)
		}
	}
	if nodes == 0 {
		return errors.New("the map has no nodes")
	}
	if err := put(head); err != nil {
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
			if version == mapArtifactVersion && res.Nodes[i].Kind == memoryKind {
				return errors.New("this map holds notes; a memory does not go into a registry")
			}
			rec := mapRecord{Node: &res.Nodes[i]}
			if vectors {
				rec.Vec = s.Body.Cache[index.NodeText(res.Nodes[i])]
				if err := rec.Vec.check(s.Header.Fingerprint.Dims); err != nil {
					return fmt.Errorf("%s: %w", res.Nodes[i].Qualified(), err)
				}
			}
			if err := put(rec); err != nil {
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

// vectorRoom is what the vectors of a full map may take on top of its text, packed
// and unpacked. A vector is base64 in the lines, and gzip gets most of that back.
func (l MapLimits) vectorRoom(dims int) (packed, unpacked int64) {
	line := int64(base64.StdEncoding.EncodedLen(4*dims)) + 16 // with its name in the record
	return int64(l.MaxNodes+1) * (4*int64(dims) + 4*int64(dims)/16 + 16), int64(l.MaxNodes+1) * line
}

// ArtifactBytes is the largest file of a map in a registry that is read: MaxBytes
// for the text, and room for the vectors of MaxNodes nodes.
func (l MapLimits) ArtifactBytes(dims int) int64 {
	packed, _ := l.vectorRoom(dims)
	return l.MaxBytes + packed
}

// MapArtifactOptions say what DecodeMapArtifact takes.
type MapArtifactOptions struct {
	// Identity opens an encrypted map, and only one encrypted for it (ErrMapKey).
	Identity *age.X25519Identity
	// MustEncrypt refuses a map that is not encrypted.
	MustEncrypt bool
	// OtherModel takes a map embedded for another model, without its vectors.
	OtherModel bool
}

// maxDims bounds the vectors of another model, which are read past.
const maxDims = 4096

// DecodeMapArtifact reads the file a map has in a registry, which comes from
// outside: what it can make the reader hold is bounded by lim. The snapshot has no
// label and no path. fp is the setup of this server; vectors made with another one
// are refused with ErrOtherModel. A map without vectors has an empty Cache.
func DecodeMapArtifact(r io.Reader, lim MapLimits, fp EmbedFingerprint, o MapArtifactOptions) (*Snapshot, error) {
	// age gives nothing before it has read 64 KiB, so the room for vectors is there
	// from the start and goes when the head says that there are none.
	most := lim.ArtifactBytes(fp.Dims)
	in := &io.LimitedReader{R: r, N: most + 1}
	room := func(dims int) {
		now := lim.MaxBytes
		if dims > 0 {
			now = lim.ArtifactBytes(dims)
		}
		in.N += now - most
		most = now
	}
	br, encrypted, err := sniffEncrypted(in)
	if err != nil {
		return nil, fmt.Errorf("not a map: %w", err)
	}
	var plain io.Reader = br
	switch {
	case encrypted && o.Identity == nil:
		return nil, fmt.Errorf("%w: there is none", ErrMapKey)
	case encrypted:
		if plain, err = age.Decrypt(br, o.Identity); err != nil {
			var other *age.NoIdentityMatchError
			if errors.As(err, &other) {
				return nil, ErrMapKey
			}
			return nil, fmt.Errorf("decrypt the map: %w", err)
		}
	case o.MustEncrypt:
		return nil, errors.New("the map is not encrypted, and only encrypted ones are taken here")
	}
	s, err := decodeMap(plain, lim, mapArtifactVersion, fp, o.OtherModel, room)
	if in.N <= 0 {
		return nil, fmt.Errorf("%w: the file is over %s", ErrMapTooLarge, sizeText(most))
	}
	return s, err
}

// decodeMapUpload reads an upload into a snapshot with no label, vectors or path.
func decodeMapUpload(r io.Reader, lim MapLimits) (*Snapshot, error) {
	return decodeMap(r, lim, mapWireVersion, EmbedFingerprint{}, false, func(int) {})
}

// sizeText is n for an error message.
func sizeText(n int64) string {
	if n < 1<<20 {
		return fmt.Sprintf("%d KiB", (n+1023)>>10)
	}
	return fmt.Sprintf("%d MiB", n>>20)
}

// decodeMap calls room when it has read the head, with the length of the vectors that
// follow, 0 for none.
func decodeMap(r io.Reader, lim MapLimits, version int, fp EmbedFingerprint, otherModel bool, room func(dims int)) (*Snapshot, error) {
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
	line, rel, nodes, edges, dims, keep := 0, "", 0, 0, 0, false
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
			if rec.V != version {
				return nil, fmt.Errorf("map format version %d; expected %d", rec.V, version)
			}
			s.Header.Summary, s.Header.SummarySource, s.Header.Facts = rec.Summary, rec.SummarySource, rec.Facts
			if rec.Model != nil && version == mapArtifactVersion {
				keep = *rec.Model == fp
				if !keep && (!otherModel || rec.Model.Dims < 1 || rec.Model.Dims > maxDims) {
					return nil, fmt.Errorf("%w: %+v, this server has %+v", ErrOtherModel, *rec.Model, fp)
				}
				dims = rec.Model.Dims
				if err := rec.Vec.check(dims); err != nil {
					return nil, fmt.Errorf("line %d: %w", line, err)
				}
				_, vecs := lim.vectorRoom(dims)
				maxText += vecs
				lr.N += vecs
				if keep {
					s.Header.Fingerprint, s.Header.SummaryVec = fp, rec.Vec
					s.Body.Cache = map[string][]float32{}
				}
			} else if len(rec.Vec) > 0 {
				return nil, fmt.Errorf("line %d: a vector in a map that names no model", line)
			}
			room(dims)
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
			// A file costs memory also when nothing is in it.
			if len(s.Body.Files) >= lim.MaxNodes {
				return nil, fmt.Errorf("%w: more than %d files", ErrMapTooLarge, lim.MaxNodes)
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
			if dims > 0 {
				if err := rec.Vec.check(dims); err != nil {
					return nil, fmt.Errorf("line %d: %w", line, err)
				}
				if keep {
					s.Body.Cache[index.NodeText(*rec.Node)] = rec.Vec
				}
			} else if len(rec.Vec) > 0 {
				return nil, fmt.Errorf("line %d: a vector in a map that names no model", line)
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
		return nil, fmt.Errorf("%w: it unpacks to more than %s", ErrMapTooLarge, sizeText(maxText))
	}
	if nodes == 0 {
		return nil, fmt.Errorf("the map has no nodes")
	}
	s.Header.Nodes, s.Header.Edges = nodes, edges
	s.Header.NoEmbed = version == mapArtifactVersion && !keep // an upload is embedded by the server
	return s, nil
}
