//go:build linux || darwin

package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/izhl/z-harness/api/ports"
)

var (
	sourceName  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*\.go$`)
	libraryPath = regexp.MustCompile(`^[a-z][a-z0-9_]*(/[a-z0-9_]+)*$`)
	errProject  = errors.New("expected one reviewed standard-library package with only regular Go files")
)

type project map[string]snapshot

func (p project) revision() string {
	// File revisions already bind the workspace, executor profile and file identities.
	b, _ := json.Marshal(p)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func (w *workspace) project() (project, error) {
	executor, err := executorID()
	if err != nil || executor != w.repair.executor {
		return nil, ports.ErrBinding
	}
	dir, err := os.Stat(w.root.Name())
	locked, e := w.lock.Stat()
	if err != nil || e != nil || !os.SameFile(dir, locked) {
		return nil, errProject
	}
	d, err := w.root.Open(".")
	if err != nil {
		return nil, errProject
	}
	defer d.Close()
	names, err := d.Readdirnames(65)
	if err != nil || len(names) == 0 || len(names) > 64 {
		return nil, errProject
	}
	files := make(project)
	total := 0
	var pkg string
	for _, name := range names {
		if len(name) > 128 || !sourceName.MatchString(name) {
			return nil, errProject
		}
		s, f, err := w.inspect(arguments{Path: name}, false)
		if err != nil || f == nil {
			return nil, errProject
		}
		f.Close()
		total += len(s.Content)
		unit, err := parser.ParseFile(token.NewFileSet(), name, s.Content, parser.ImportsOnly)
		if err != nil || total > 512<<10 {
			return nil, errProject
		}
		for _, imp := range unit.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil || !libraryPath.MatchString(path) {
				return nil, errProject
			}
			if info, err := os.Stat(filepath.Join("/usr/local/go/src", path)); err != nil || !info.IsDir() {
				return nil, errProject
			}
		}
		base := unit.Name.Name
		if strings.HasSuffix(name, "_test.go") {
			base = strings.TrimSuffix(base, "_test")
		}
		if pkg != "" && pkg != base {
			return nil, errProject
		}
		pkg = base
		files[name] = s
	}
	return files, nil
}

// Compare the exact bytes outside ordinary function bodies, preserving build
// constraints, declarations, imports, signatures and initialization code.
func editableShape(name, src string) string {
	set := token.NewFileSet()
	file, err := parser.ParseFile(set, name, src, parser.SkipObjectResolution)
	if err != nil {
		return ""
	}
	var shape strings.Builder
	offset := 0
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil || fn.Name.Name == "init" || strings.HasPrefix(fn.Name.Name, "Test") {
			continue
		}
		start := set.PositionFor(fn.Body.Lbrace, false).Offset + 1
		end := set.PositionFor(fn.Body.Rbrace, false).Offset
		body := src[start:end]
		if strings.Contains(body, "//go:") || strings.Contains(body, "//line ") || strings.Contains(body, "/*line ") {
			return ""
		}
		shape.WriteString(src[offset:start])
		shape.WriteByte(0)
		offset = end
	}
	shape.WriteString(src[offset:])
	return shape.String()
}

func (p project) edit(a arguments) (string, error) {
	s, found := p[a.Path]
	if !found || strings.HasSuffix(a.Path, "_test.go") {
		return "", ports.ErrDenied
	}
	after, err := s.proposed("edit", a)
	if err != nil || s.Content == after {
		return "", ports.ErrDenied
	}
	if before := editableShape(a.Path, s.Content); before == "" || before != editableShape(a.Path, after) {
		return "", ports.ErrDenied
	}
	total := len(after) - len(s.Content)
	for _, entry := range p {
		total += len(entry.Content)
	}
	if total > 512<<10 {
		return "", ports.ErrDenied
	}
	return after, nil
}
