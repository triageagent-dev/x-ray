// Package memfiles writes a memory as the Markdown file Claude Code keeps it
// in: <dir>/<project>/memory/<name>.md, plus that project's line in MEMORY.md
// (ADR-070). X-Ray's map is the store; these files are a copy that Claude
// Code's own loader still reads at the start of a session.
//
// The index, MEMORY.md, is curated by hand. A write touches only the line
// whose link is the file it wrote and never reorders or removes another.
package memfiles

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

// File is one memory.
type File struct {
	Project     string // Claude Code's project directory name, e.g. -Users-den-code-triageagent-dev
	Name        string // the file name without .md
	Type        string // user | feedback | project | reference
	Description string // one line
	Title       string // the MEMORY.md link text; Name when empty
	Body        string
}

var nameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$`)

// projectRE also admits a leading "-", which Claude Code's directory names
// start with (the path with "/" turned into "-").
var projectRE = regexp.MustCompile(`^[A-Za-z0-9-][A-Za-z0-9._-]{0,199}$`)

// ValidTypes are the memory types Claude Code uses.
var ValidTypes = []string{"user", "feedback", "project", "reference"}

// ValidateName refuses anything that could leave the memory directory: a
// separator, a leading dot, "..", an empty name.
func ValidateName(kind, s string) error {
	re := nameRE
	if kind == "project" {
		re = projectRE
	}
	if !re.MatchString(s) || strings.Contains(s, "..") {
		return fmt.Errorf("%s %q is not a plain name: use letters, digits, '.', '_' and '-', no separator, no '..'", kind, s)
	}
	return nil
}

// IsIndexName reports whether a memory of this name would be the index file,
// MEMORY.md, on a file system that ignores case (macOS by default).
func IsIndexName(name string) bool { return strings.EqualFold(name, "MEMORY") }

// NoLinks refuses a path below root that passes through a symbolic link: a
// link planted in the memory directory would otherwise send a write, or a read,
// to wherever it points (audit T7). Components that do not exist yet are fine.
func NoLinks(root string, parts ...string) error {
	p := root
	for _, part := range parts {
		p = filepath.Join(p, part)
		st, err := os.Lstat(p)
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%s is a symbolic link; memory files are not written or read through links", p)
		}
	}
	return nil
}

// ValidateType accepts one of ValidTypes.
func ValidateType(t string) error {
	for _, v := range ValidTypes {
		if t == v {
			return nil
		}
	}
	return fmt.Errorf("type %q must be one of %s", t, strings.Join(ValidTypes, ", "))
}

// Writer writes memories under Dir.
type Writer struct {
	Dir string

	mu sync.Mutex // one index update at a time
}

var (
	writersMu sync.Mutex
	writers   = map[string]*Writer{}
)

// WriterFor is the one Writer of dir in this process. The tool handler and the
// directory sync of a tenant both write the index; two Writers would hold two
// locks and could lose each other's line (audit T8).
func WriterFor(dir string) *Writer {
	dir = filepath.Clean(dir)
	writersMu.Lock()
	defer writersMu.Unlock()
	if w := writers[dir]; w != nil {
		return w
	}
	w := &Writer{Dir: dir}
	writers[dir] = w
	return w
}

func (w *Writer) memDir(project string) string { return filepath.Join(w.Dir, project, "memory") }

// Write puts the memory's file and its line in MEMORY.md.
func (w *Writer) Write(f File) error {
	if err := ValidateName("project", f.Project); err != nil {
		return err
	}
	if err := ValidateName("name", f.Name); err != nil {
		return err
	}
	// Writing a memory named MEMORY (any case) would overwrite the index
	// (audit T7). Only writes are refused: an older such memory can still be
	// removed.
	if IsIndexName(f.Name) {
		return fmt.Errorf("name %q is reserved: MEMORY.md is the index", f.Name)
	}
	if err := ValidateType(f.Type); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := NoLinks(w.Dir, f.Project, "memory", f.Name+".md"); err != nil {
		return err
	}
	if err := NoLinks(w.Dir, f.Project, "memory", "MEMORY.md"); err != nil {
		return err
	}
	dir := w.memDir(f.Project)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := atomicWrite(filepath.Join(dir, f.Name+".md"), []byte(render(f))); err != nil {
		return err
	}
	return w.updateIndex(dir, f.Name, indexLine(f))
}

// Remove deletes the memory's file and its line in MEMORY.md. A memory that
// is already gone is not an error.
func (w *Writer) Remove(project, name string) error {
	if err := ValidateName("project", project); err != nil {
		return err
	}
	if err := ValidateName("name", name); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := NoLinks(w.Dir, project, "memory", "MEMORY.md"); err != nil {
		return err
	}
	if err := NoLinks(w.Dir, project, "memory", name+".md"); err != nil {
		return err
	}
	dir := w.memDir(project)
	if err := os.Remove(filepath.Join(dir, name+".md")); err != nil && !os.IsNotExist(err) {
		return err
	}
	return w.updateIndex(dir, name, "")
}

// Render is the file's exact text, Claude Code's own layout: a frontmatter
// block, then the body.
func Render(f File) string { return render(f) }

// Hash identifies a file's text; a map node carries the hash of the file it
// was last written to or read from, so a changed file is told from an
// unchanged one without comparing text.
func Hash(text string) string {
	h := sha256.Sum256([]byte(text))
	return hex.EncodeToString(h[:])
}

func render(f File) string {
	var b strings.Builder
	b.WriteString("---\n")
	b.WriteString("name: " + f.Name + "\n")
	b.WriteString("description: " + quote(oneLine(f.Description)) + "\n")
	b.WriteString("metadata:\n  type: " + f.Type + "\n")
	b.WriteString("---\n\n")
	b.WriteString(strings.TrimRight(f.Body, "\n"))
	b.WriteString("\n")
	return b.String()
}

func indexLine(f File) string {
	title := oneLine(f.Title)
	if title == "" {
		title = f.Name
	}
	line := "- [" + title + "](" + f.Name + ".md)"
	if h := oneLine(f.Description); h != "" {
		if len([]rune(h)) > 150 {
			h = string([]rune(h)[:147]) + "..."
		}
		line += " — " + h
	}
	return line
}

// updateIndex replaces the line that links name.md with line, appends it when
// there is none, or drops the line when line is empty. Every other line is
// kept byte for byte, in order.
func (w *Writer) updateIndex(dir, name, line string) error {
	path := filepath.Join(dir, "MEMORY.md")
	raw, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	link := "](" + name + ".md)"
	var lines []string
	if len(raw) > 0 {
		lines = strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	}
	out := make([]string, 0, len(lines)+1)
	placed := false
	for _, l := range lines {
		if strings.HasPrefix(strings.TrimSpace(l), "- [") && strings.Contains(l, link) {
			if line != "" && !placed {
				out = append(out, line)
				placed = true
			}
			continue
		}
		out = append(out, l)
	}
	if line != "" && !placed {
		out = append(out, line)
	}
	if len(out) == 0 {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	return atomicWrite(path, []byte(strings.Join(out, "\n")+"\n"))
}

func atomicWrite(path string, b []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".xray-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		os.Remove(name)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(name)
		return err
	}
	if err := os.Chmod(name, 0o600); err != nil {
		os.Remove(name)
		return err
	}
	if err := os.Rename(name, path); err != nil {
		os.Remove(name)
		return err
	}
	return nil
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

func quote(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return `"` + s + `"`
}

// Parse reads a memory file: its frontmatter (name, description, and the type
// either top-level or under metadata) and its body. A file with no frontmatter
// is a memory of type reference whose name is fallbackName. Unknown frontmatter
// keys are ignored.
func Parse(text, fallbackName string) File {
	f := File{Name: fallbackName, Type: "reference"}
	rest := strings.TrimLeft(text, "\ufeff")
	lines := strings.Split(rest, "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) != "---" {
		f.Body = strings.TrimSpace(text)
		f.Description = firstLine(f.Body)
		return f
	}
	end := -1
	for i := 1; i < len(lines); i++ {
		if strings.TrimSpace(lines[i]) == "---" {
			end = i
			break
		}
	}
	if end < 0 {
		f.Body = strings.TrimSpace(text)
		f.Description = firstLine(f.Body)
		return f
	}
	inMeta := false
	for _, l := range lines[1:end] {
		indented := strings.HasPrefix(l, " ") || strings.HasPrefix(l, "\t")
		k, v, ok := strings.Cut(strings.TrimSpace(l), ":")
		if !ok {
			continue
		}
		k, v = strings.TrimSpace(k), unquote(strings.TrimSpace(v))
		if !indented {
			inMeta = k == "metadata"
		}
		switch {
		case !indented && k == "name" && v != "":
			f.Name = v
		case !indented && k == "description":
			f.Description = v
		case !indented && k == "type" && v != "":
			f.Type = v
		case indented && inMeta && k == "type" && v != "":
			f.Type = v
		}
	}
	f.Body = strings.TrimSpace(strings.Join(lines[end+1:], "\n"))
	if f.Description == "" {
		f.Description = firstLine(f.Body)
	}
	return f
}

func firstLine(s string) string {
	for _, l := range strings.Split(s, "\n") {
		if l = strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(l), "#")); l != "" {
			return l
		}
	}
	return ""
}

func unquote(v string) string {
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		v = v[1 : len(v)-1]
		v = strings.ReplaceAll(v, `\"`, `"`)
		v = strings.ReplaceAll(v, `\\`, `\`)
		return v
	}
	if len(v) >= 2 && v[0] == '\'' && v[len(v)-1] == '\'' {
		return strings.ReplaceAll(v[1:len(v)-1], "''", "'")
	}
	return v
}
