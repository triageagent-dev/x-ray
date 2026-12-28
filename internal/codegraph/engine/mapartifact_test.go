package engine

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"

	"filippo.io/age"
	"github.com/rs/zerolog"

	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/index"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/parser"
)

var artifactFP = EmbedFingerprint{Model: "m", Dims: 4, MaxInputChars: 100}

// vecMap is a map of n nodes with a vector each.
func vecMap(n int, fp EmbedFingerprint) *Snapshot {
	vec := func() []float32 {
		v := make([]float32, fp.Dims)
		for i := range v {
			v[i] = rand.Float32() - 0.5
		}
		return v
	}
	s := &Snapshot{Header: SnapshotHeader{Label: "mine", RepoPath: "/Users/someone/secret-path", Summary: "mine: a handbook", Fingerprint: fp, SummaryVec: vec()},
		Body: SnapshotBody{Files: map[string]parser.Result{}, Cache: map[string][]float32{}}}
	for i := range n {
		rel := fmt.Sprintf("docs/%d.md", i)
		node := parser.NodeInfo{Kind: "Section", Name: "s", FilePath: rel, Content: fmt.Sprintf("text %d", i)}
		s.Body.Files[rel] = parser.Result{Nodes: []parser.NodeInfo{node}}
		s.Body.Cache[index.NodeText(node)] = vec()
	}
	return s
}

func TestMapArtifact_KeepsVectorsAndNoPath(t *testing.T) {
	in := vecMap(3, artifactFP)
	var b bytes.Buffer
	if err := EncodeMapArtifact(&b, in, true, ""); err != nil {
		t.Fatal(err)
	}
	gz, _ := gzip.NewReader(bytes.NewReader(b.Bytes()))
	var text bytes.Buffer
	_, _ = text.ReadFrom(gz)
	if strings.Contains(text.String(), "secret-path") {
		t.Error("the file names a path of the sender")
	}
	out, err := DecodeMapArtifact(&b, roomy, artifactFP, MapArtifactOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(out.Body.Cache) != fmt.Sprint(in.Body.Cache) || fmt.Sprint(out.Header.SummaryVec) != fmt.Sprint(in.Header.SummaryVec) || out.Header.Fingerprint != artifactFP || out.Header.Nodes != 3 || out.Header.NoEmbed {
		t.Fatalf("got %+v", out)
	}

	b.Reset()
	if err := EncodeMapArtifact(&b, in, false, ""); err != nil {
		t.Fatal(err)
	}
	if out, err = DecodeMapArtifact(&b, roomy, artifactFP, MapArtifactOptions{}); err != nil || len(out.Body.Cache) != 0 || len(out.Body.Files) != 3 || out.Header.Nodes != 3 || !out.Header.NoEmbed {
		t.Fatalf("without vectors: %+v %v", out, err)
	}

	for text := range in.Body.Cache {
		delete(in.Body.Cache, text)
		break
	}
	if err := EncodeMapArtifact(&b, in, true, ""); err == nil {
		t.Error("a map with a node that has no vector was written as one with vectors")
	}
}

func TestMapArtifact_OpensWithItsTenantsKeyOnly(t *testing.T) {
	mine, _ := age.GenerateX25519Identity()
	other, _ := age.GenerateX25519Identity()
	var b, plain bytes.Buffer
	if err := EncodeMapArtifact(&b, vecMap(2, artifactFP), true, mine.Recipient().String()); err != nil {
		t.Fatal(err)
	}
	if err := EncodeMapArtifact(&plain, vecMap(2, artifactFP), true, ""); err != nil {
		t.Fatal(err)
	}
	open := func(b []byte, id *age.X25519Identity) error {
		_, err := DecodeMapArtifact(bytes.NewReader(b), roomy, artifactFP, MapArtifactOptions{Identity: id, MustEncrypt: true})
		return err
	}
	if err := open(b.Bytes(), mine); err != nil {
		t.Fatal(err)
	}
	if err := open(b.Bytes(), other); !errors.Is(err, ErrMapKey) {
		t.Errorf("another tenant's key: %v", err)
	}
	if err := open(b.Bytes(), nil); !errors.Is(err, ErrMapKey) {
		t.Errorf("no key: %v", err)
	}
	if err := open(plain.Bytes(), mine); err == nil {
		t.Error("a map that is not encrypted was taken where only encrypted ones are")
	}
	for _, cut := range []int{1, 20, b.Len() / 2} {
		if open(b.Bytes()[:b.Len()-cut], mine) == nil {
			t.Errorf("a file that lost its last %d bytes was taken for a whole one", cut)
		}
	}
}

func TestMapArtifact_HostileInputIsRefusedAndBounded(t *testing.T) {
	vec := func(x ...float32) string { j, _ := json.Marshal(wireVec(x)); return string(j) }
	good := vec(1, 0, 0, 0)
	head := func(fp EmbedFingerprint, v string) string {
		j, _ := json.Marshal(fp)
		return `{"v":2,"model":` + string(j) + `,"vec":` + v + `}`
	}
	node := func(v string) string {
		return `{"node":{"Kind":"Section","Name":"n","FilePath":"a.md"},"vec":` + v + `}`
	}
	file, h := `{"file":"a.md"}`, head(artifactFP, good)
	nan, inf := float32(math.NaN()), float32(math.Inf(1))
	otherFP := artifactFP
	otherFP.Model = "other"
	lim := MapLimits{MaxBytes: 64 << 10, MaxNodes: 5}
	bomb := []string{h}
	for i := range 2999 {
		bomb = append(bomb, fmt.Sprintf(`{"file":"%d%s"}`, i, strings.Repeat("x", 900)))
	}
	files := []string{h}
	for i := range lim.MaxNodes + 1 {
		files = append(files, fmt.Sprintf(`{"file":"%d.md"}`, i))
	}
	for name, tc := range map[string]struct {
		lines []string
		want  error
	}{
		"an upload":                       {[]string{`{"v":1}`, file, node(good)}, nil},
		"files with nothing in them":      {files, ErrMapTooLarge},
		"a summary's vector and no model": {[]string{`{"v":2,"vec":` + good + `}`, file, `{"node":{"Kind":"Section","Name":"n","FilePath":"a.md"}}`}, nil},
		"another model":                   {[]string{head(otherFP, good), file, node(good)}, ErrOtherModel},
		"no vector for the summary":       {[]string{head(artifactFP, `""`), file, node(good)}, nil},
		"a node without a vector":         {[]string{h, file, `{"node":{"Kind":"Section","Name":"n","FilePath":"a.md"}}`}, nil},
		"a vector and no model":           {[]string{`{"v":2}`, file, node(good)}, nil},
		"a short vector":                  {[]string{h, file, node(vec(1, 0, 0))}, nil},
		"a long vector":                   {[]string{h, file, node(vec(1, 0, 0, 0, 0))}, nil},
		"a vector that is no numbers":     {[]string{h, file, node(`"AAA="`)}, nil},
		"NaN":                             {[]string{h, file, node(vec(1, nan, 0, 0))}, nil},
		"infinity":                        {[]string{h, file, node(vec(1, inf, 0, 0))}, nil},
		"a zero vector":                   {[]string{h, file, node(vec(0, 0, 0, 0))}, nil},
		"numbers too large to compare":    {[]string{h, file, node(vec(math.MaxFloat32, math.MaxFloat32, 0, 0))}, nil},
		"a memory":                        {[]string{h, file, `{"node":{"Kind":"Memory","Name":"n"},"vec":` + good + `}`}, nil},
		"too many nodes":                  {[]string{h, file, node(good), node(good), node(good), node(good), node(good), node(good)}, ErrMapTooLarge},
		"unpacks too far":                 {bomb, ErrMapTooLarge},
		"one line over the limit":         {[]string{h, file, strings.Repeat(" ", 2*maxWireRecord)}, ErrMapTooLarge},
	} {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		_, _ = w.Write([]byte(strings.Join(tc.lines, "\n")))
		w.Close()
		_, err := DecodeMapArtifact(&b, lim, artifactFP, MapArtifactOptions{})
		if err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
			t.Errorf("%s: %v", name, err)
		}
	}

	noise := make([]byte, 80<<10)
	rand.New(rand.NewSource(1)).Read(noise)
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	j, _ := json.Marshal(mapRecord{Node: &parser.NodeInfo{Kind: "Section", Body: fmt.Sprintf("%x", noise)}})
	_, _ = w.Write([]byte(h + "\n" + file + "\n" + string(j)))
	w.Close()
	if _, err := DecodeMapArtifact(&b, lim, artifactFP, MapArtifactOptions{}); !errors.Is(err, ErrMapTooLarge) {
		t.Errorf("a file over the limit: %v", err)
	}
	if snap, err := EncodeSnapshot(&Snapshot{}); err != nil {
		t.Fatal(err)
	} else if _, err := DecodeMapArtifact(bytes.NewReader(snap), lim, artifactFP, MapArtifactOptions{}); err == nil {
		t.Error("a snapshot file was taken")
	}
}

// The limit on the text leaves room for the vectors of as many nodes as are allowed.
func TestMapArtifact_AFullMapFits(t *testing.T) {
	fp := EmbedFingerprint{Model: "m", Dims: 768}
	in := vecMap(2000, fp)
	var b bytes.Buffer
	if err := EncodeMapArtifact(&b, in, true, ""); err != nil {
		t.Fatal(err)
	}
	lim := MapLimits{MaxBytes: 64 << 10, MaxNodes: 2000}
	if int64(b.Len()) <= lim.MaxBytes {
		t.Fatal("the vectors are not what makes this file large")
	}
	if out, err := DecodeMapArtifact(&b, lim, fp, MapArtifactOptions{}); err != nil || len(out.Body.Cache) != 2000 {
		t.Fatal(err)
	}
}

func TestMapArtifact_HoldsNoNotes(t *testing.T) {
	in := vecMap(1, artifactFP)
	in.Body.Files["notes.md"] = parser.Result{Nodes: []parser.NodeInfo{{Kind: memoryKind, Name: "n", FilePath: "notes.md", Content: "a private note"}}}
	if err := EncodeMapArtifact(io.Discard, in, false, ""); err == nil {
		t.Fatal("a map with a note was written for a registry")
	}
}

func TestMapModel_TellsAnotherModelByItsVectors(t *testing.T) {
	ctx := context.Background()
	r, _ := ownedRegistry(t, filepath.Join(t.TempDir(), "x.db"), "nomic-embed-text")
	m, err := r.MapModel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Check(ctx, &stubEmbedder{dims: 32}); err != nil {
		t.Errorf("the same model: %v", err)
	}
	if err := m.Check(ctx, &stubEmbedder{dims: 16}); !errors.Is(err, ErrOtherModel) {
		t.Errorf("another length: %v", err)
	}
	for i := range m.Probe { // a model that says something else about the sentence
		m.Probe[i] = float32(i%3) - 1
	}
	if err := m.Check(ctx, &stubEmbedder{dims: 32}); !errors.Is(err, ErrOtherModel) {
		t.Errorf("other vectors: %v", err)
	}
}

// The room for vectors is not there for the text of a map that has none.
func TestMapArtifact_WithoutVectorsNoRoomForThem(t *testing.T) {
	lim := MapLimits{MaxBytes: 64 << 10, MaxNodes: 5000}
	fp := EmbedFingerprint{Model: "m", Dims: 768}
	lines := []string{`{"v":2}`}
	for i := range 2000 {
		lines = append(lines, fmt.Sprintf(`{"file":"%d%s"}`, i, strings.Repeat("x", 900)))
	}
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	_, _ = w.Write([]byte(strings.Join(lines, "\n")))
	w.Close()
	if _, err := DecodeMapArtifact(&b, lim, fp, MapArtifactOptions{}); !errors.Is(err, ErrMapTooLarge) || strings.Contains(err.Error(), " 0 ") {
		t.Fatal(err)
	}
}

func TestMapArtifact_AnEmptyMapIsNotWritten(t *testing.T) {
	if err := EncodeMapArtifact(io.Discard, vecMap(0, artifactFP), true, ""); err == nil {
		t.Fatal("a map that no server reads was written")
	}
}

func TestEmbedMap_ReplacesVectorsOfAnotherLength(t *testing.T) {
	ctx, fp := context.Background(), EmbedFingerprint{Model: "m", Dims: 32}
	in := vecMap(2, fp)
	for text := range in.Body.Cache {
		in.Body.Cache[text] = []float32{}
		break
	}
	in.Header.SummaryVec = []float32{1}
	if err := EmbedMap(ctx, in, fp, &stubEmbedder{dims: 32}); err != nil {
		t.Fatal(err)
	}
	if err := EncodeMapArtifact(io.Discard, in, true, ""); err != nil {
		t.Fatal(err)
	}
}

func TestMapModel_WithoutAnEmbedder(t *testing.T) {
	if _, err := NewRegistry(nil, artifactFP, 1, 0, false, zerolog.Nop()).MapModel(context.Background()); err == nil {
		t.Fatal("no error")
	}
}

// age gives nothing before it has read 64 KiB: a small limit must not count that.
func TestMapArtifact_ASmallLimitAndAnEncryptedMap(t *testing.T) {
	id, _ := age.GenerateX25519Identity()
	fp := EmbedFingerprint{Model: "m", Dims: 768}
	lim := MapLimits{MaxBytes: 64 << 10, MaxNodes: 2000}
	for _, vectors := range []bool{true, false} {
		var b bytes.Buffer
		if err := EncodeMapArtifact(&b, vecMap(2000, fp), vectors, id.Recipient().String()); err != nil {
			t.Fatal(err)
		}
		if _, err := DecodeMapArtifact(&b, lim, fp, MapArtifactOptions{Identity: id}); err != nil {
			t.Errorf("vectors %v: %v", vectors, err)
		}
	}
}

func TestMapArtifact_OfAnotherModelWithoutItsVectors(t *testing.T) {
	old := EmbedFingerprint{Model: "old", Dims: 9}
	var b bytes.Buffer
	if err := EncodeMapArtifact(&b, vecMap(3, old), true, ""); err != nil {
		t.Fatal(err)
	}
	out, err := DecodeMapArtifact(bytes.NewReader(b.Bytes()), roomy, artifactFP, MapArtifactOptions{OtherModel: true})
	if err != nil || len(out.Body.Cache) != 0 || len(out.Header.SummaryVec) != 0 || !out.Header.NoEmbed || out.Header.Nodes != 3 {
		t.Fatalf("%+v %v", out, err)
	}
	huge := vecMap(1, EmbedFingerprint{Model: "huge", Dims: maxDims + 1})
	b.Reset()
	if err := EncodeMapArtifact(&b, huge, true, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeMapArtifact(&b, roomy, artifactFP, MapArtifactOptions{OtherModel: true}); !errors.Is(err, ErrOtherModel) {
		t.Errorf("vectors of any length are read past: %v", err)
	}
}
