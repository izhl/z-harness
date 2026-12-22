// Package architecture 验证仓库内的依赖方向和对外契约。
package architecture

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const module = "github.com/izhl/z-harness"

// 表中记录跨层直接依赖，同一实现层内的普通子包仍受 Go 无环检查约束。
var edges = map[string][]string{
	".":                      {"api", "internal/agent"},
	"api":                    {"api/ports"},
	"api/ports":              {},
	"cmd":                    {".", "api", "api/ports"},
	"examples":               {".", "api", "api/ports"},
	"internal/agent":         {"api", "api/ports", "internal/request", "internal/projection", "internal/tools", "internal/policy", "internal/model", "internal/event", "internal/sessionlog", "internal/sandbox", "internal/credentials", "internal/realtime", "internal/observability", "internal/invariant"},
	"internal/tools":         {"api/ports", "internal/event", "internal/policy", "internal/sandbox", "internal/strictjson"},
	"internal/request":       {"api/ports", "internal/projection", "internal/event", "internal/strictjson"},
	"internal/model":         {"api/ports", "internal/strictjson"},
	"internal/policy":        {"api", "api/ports"},
	"internal/projection":    {"api/ports", "internal/event"},
	"internal/event":         {"api/ports", "internal/strictjson"},
	"internal/sessionlog":    {"api/ports"},
	"internal/sandbox":       {"api/ports"},
	"internal/credentials":   {"api/ports"},
	"internal/strictjson":    {},
	"internal/realtime":      {"api/ports"},
	"internal/observability": {"api/ports"},
	"internal/invariant":     {"api/ports", "internal/event"},
}

func layer(local string) string {
	prefix, rest, _ := strings.Cut(local, "/")
	switch prefix {
	case "cmd", "examples":
		return prefix
	case "internal":
		name, _, _ := strings.Cut(rest, "/")
		return "internal/" + name
	default:
		return local
	}
}

func allowed(from, to string) bool {
	target := layer(to)
	allowedLayers, known := edges[layer(from)]
	return known && (layer(from) == target || slices.Contains(allowedLayers, target))
}

func standard(importPath string) bool {
	if !fs.ValidPath(importPath) || strings.Contains(importPath, ".") || importPath == "vendor" || strings.HasPrefix(importPath, "vendor/") {
		return false
	}
	meta, err := os.Stat(filepath.Join(runtime.GOROOT(), "src", filepath.FromSlash(importPath)))
	return err == nil && meta.IsDir()
}

type sourceFile struct {
	relative string
	layer    string
}

// 解析所有目标平台的生产源码，避免只有特定构建标签开启时才出现的反向依赖。
func TestImportLayers(t *testing.T) {
	root := filepath.Join("..", "..")
	sentinels := map[string]sourceFile{}
	err := filepath.WalkDir(root, func(file string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if file != root && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, file)
		if err != nil {
			return err
		}
		src := sourceFile{filepath.ToSlash(rel), layer(filepath.ToSlash(filepath.Dir(rel)))}
		if _, known := edges[src.layer]; !known {
			t.Errorf("%s: unreviewed package layer %s", src.relative, src.layer)
		}
		unit, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		src.checkImports(t, unit)
		src.checkErrors(t, unit, sentinels)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func (src sourceFile) checkImports(t *testing.T, unit *ast.File) {
	t.Helper()
	for _, spec := range unit.Imports {
		target, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case target == module:
			target = "."
		case strings.HasPrefix(target, module+"/"):
			target = strings.TrimPrefix(target, module+"/")
		case standard(target):
			continue
		default:
			t.Errorf("%s: non-standard dependency %q", src.relative, target)
			continue
		}
		if !allowed(src.layer, target) {
			t.Errorf("%s: forbidden dependency %s -> %s", src.relative, src.layer, target)
		}
	}
}

// 共享错误的比较依赖对象身份。重新 errors.New 同一文本会令 errors.Is 失效。
func (src sourceFile) checkErrors(t *testing.T, unit *ast.File, seen map[string]sourceFile) {
	t.Helper()
	alias := ""
	for _, spec := range unit.Imports {
		name, _ := strconv.Unquote(spec.Path.Value)
		if name == "errors" {
			alias = path.Base(name)
			if spec.Name != nil {
				alias = spec.Name.Name
			}
		}
	}
	if alias == "" {
		return
	}
	ast.Inspect(unit, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) != 1 {
			return true
		}
		fn, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || fn.Sel.Name != "New" {
			return true
		}
		pkg, ok := fn.X.(*ast.Ident)
		if !ok || pkg.Name != alias {
			return true
		}
		literal, ok := call.Args[0].(*ast.BasicLit)
		if !ok || literal.Kind != token.STRING {
			return true
		}
		message, _ := strconv.Unquote(literal.Value)
		if previous, ok := seen[message]; ok && (src.layer == "api/ports" || previous.layer == "api/ports") {
			t.Errorf("%s and %s: duplicate error %q, reuse the shared sentinel", src.relative, previous.relative, message)
		}
		seen[message] = src
		return true
	})
}

// 显式反例避免误删叶子包、接口和组装入口的方向约束。
func TestForbiddenImports(t *testing.T) {
	for _, edge := range [][2]string{
		{"api", "internal/agent"}, {"api/ports", "api"}, {"internal/sandbox", "internal/tools"},
		{"internal/credentials", "internal/agent"}, {"internal/event", "internal/projection"},
		{"internal/projection", "internal/request"}, {"internal/sessionlog/jsonl", "."},
		{"internal/model/native", "internal/agent"}, {"cmd/harness", "internal/event"},
		{"examples/embed", "internal/sessionlog/jsonl"},
	} {
		if allowed(edge[0], edge[1]) {
			t.Errorf("accepted forbidden dependency: %s -> %s", edge[0], edge[1])
		}
	}
}
