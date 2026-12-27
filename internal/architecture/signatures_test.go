package architecture

import (
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func public(name string) bool {
	return name == module || name == module+"/api" || name == module+"/api/ports"
}

// 读编译器导出数据，包含推导出来的变量类型、方法和导入别名。
// 使用当前工具链与只读模块图，检查不依赖下载或第三方分析器。
func exportedPackages(t *testing.T, target string) types.Importer {
	t.Helper()
	goCmd := filepath.Join(runtime.GOROOT(), "bin", "go")
	cmd := exec.CommandContext(t.Context(), goCmd, "list", "-mod=readonly", "-deps", "-export", "-f", "{{.ImportPath}}\t{{.Export}}", ".", "./api/...")
	cmd.Dir = filepath.Join("..", "..")
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off", "GOTOOLCHAIN=local")
	if target != "" {
		goos, arch, _ := strings.Cut(target, "/")
		cmd.Env = append(cmd.Env, "GOOS="+goos, "GOARCH="+arch, "CGO_ENABLED=0")
	}
	cmd.Stderr = os.Stderr
	output, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for _, line := range strings.Split(string(output), "\n") {
		name, filename, ok := strings.Cut(line, "\t")
		if ok && filename != "" {
			files[name] = filename
		}
	}
	return importer.ForCompiler(token.NewFileSet(), "gc", func(name string) (io.ReadCloser, error) {
		return os.Open(files[name])
	})
}

// 递归检查回调、集合、泛型参数、嵌入接口和指针接收者方法。
func TestPublicSignatures(t *testing.T) {
	checkSignatures(t, "")
	for _, target := range []string{"linux/amd64", "linux/arm64", "darwin/arm64"} {
		t.Run(target, func(t *testing.T) { checkSignatures(t, target) })
	}
}

func checkSignatures(t *testing.T, target string) {
	t.Helper()
	packages := exportedPackages(t, target)
	for _, name := range []string{module, module + "/api", module + "/api/ports"} {
		pkg, err := packages.Import(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkPackage(pkg); err != nil {
			t.Error(err)
		}
	}
}

func checkPackage(pkg *types.Package) error {
	for _, name := range pkg.Scope().Names() {
		object := pkg.Scope().Lookup(name)
		if !object.Exported() {
			continue
		}
		walker := typeWalker{seen: map[types.Type]bool{}}
		walker.visit(object.Type())
		if walker.err != nil {
			return fmt.Errorf("%s.%s: %w", pkg.Path(), name, walker.err)
		}
	}
	return nil
}

type typeWalker struct {
	seen map[types.Type]bool
	err  error
}

func (walker *typeWalker) visit(typ types.Type) {
	if walker.err != nil || walker.seen[typ] {
		return
	}
	walker.seen[typ] = true
	switch value := typ.(type) {
	case *types.Named:
		if walker.local(value.Obj(), value.TypeArgs(), value.TypeParams()) {
			walker.visit(value.Underlying())
			for i := 0; i < value.NumMethods(); i++ {
				if method := value.Method(i); method.Exported() {
					walker.visit(method.Type())
				}
			}
		}
	case *types.Alias:
		if walker.local(value.Obj(), value.TypeArgs(), value.TypeParams()) {
			walker.visit(value.Rhs())
		}
	case *types.Map:
		walker.visit(value.Key())
		walker.visit(value.Elem())
	case interface{ Elem() types.Type }:
		walker.visit(value.Elem())
	case *types.Signature:
		walker.constraints(value.TypeParams())
		walker.visit(value.Params())
		walker.visit(value.Results())
	case *types.Tuple:
		for i := 0; i < value.Len(); i++ {
			walker.visit(value.At(i).Type())
		}
	case *types.Struct:
		for i := 0; i < value.NumFields(); i++ {
			walker.member(value.Field(i))
		}
	case *types.Interface:
		for i := 0; i < value.NumExplicitMethods(); i++ {
			walker.member(value.ExplicitMethod(i))
		}
		for i := 0; i < value.NumEmbeddeds(); i++ {
			walker.visit(value.EmbeddedType(i))
		}
	case *types.TypeParam:
		walker.visit(value.Constraint())
	case *types.Union:
		for i := 0; i < value.Len(); i++ {
			walker.visit(value.Term(i).Type())
		}
	case *types.Basic:
	default:
		walker.err = fmt.Errorf("unhandled signature type %T", typ)
	}
}

func (walker *typeWalker) member(object types.Object) {
	if !object.Exported() {
		walker.err = fmt.Errorf("unexported field or interface method %s", object.Name())
		return
	}
	walker.visit(object.Type())
}

func (walker *typeWalker) constraints(params *types.TypeParamList) {
	for i := 0; i < params.Len(); i++ {
		walker.visit(params.At(i).Constraint())
	}
}

// 标准库的公开类型视为不透明类型。仍需检查调用方传入的类型实参。
func (walker *typeWalker) local(obj *types.TypeName, args *types.TypeList, params *types.TypeParamList) bool {
	if obj.Pkg() == nil {
		return false
	}
	if !obj.Exported() {
		walker.err = fmt.Errorf("unexported type %s", obj.Name())
		return false
	}
	for i := 0; i < args.Len(); i++ {
		walker.visit(args.At(i))
	}
	name := obj.Pkg().Path()
	if public(name) {
		walker.constraints(params)
		return true
	}
	if !standard(name) || strings.Contains("/"+name+"/", "/internal/") {
		walker.err = fmt.Errorf("private dependency %s.%s", name, obj.Name())
	}
	return false
}

// 反例同样经过 go/types 类型检查，确保隐藏在容器和回调内的类型不会漏检。
func TestRejectPrivateTypes(t *testing.T) {
	for _, decl := range []string{
		"type Exported = *hidden",
		"type Box[T any] struct{ Value T }; var Exported Box[hidden]",
		"type Public struct{}; func (*Public) Register(fn func([]map[string]*hidden)){}",
		"type Public interface{ closed() }",
		"type Public struct{ field string }",
		"func newHidden() hidden{return hidden{}}; var Exported = newHidden()",
	} {
		files := token.NewFileSet()
		unit, err := parser.ParseFile(files, "probe.go", "package api; type hidden struct{}; "+decl, 0)
		if err != nil {
			t.Fatal(err)
		}
		pkg, err := new(types.Config).Check(module+"/api", files, []*ast.File{unit}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if checkPackage(pkg) == nil {
			t.Errorf("accepted unconstructible type: %s", decl)
		}
	}
	hidden := types.NewPackage(module+"/internal/agent", "agent")
	name := types.NewTypeName(token.NoPos, hidden, "State", nil)
	privateType := types.NewNamed(name, types.NewStruct(nil, nil), nil)
	pkg := types.NewPackage(module, "core")
	pkg.Scope().Insert(types.NewVar(token.NoPos, pkg, "State", types.NewPointer(privateType)))
	if checkPackage(pkg) == nil {
		t.Error("public name from internal package escaped")
	}
}
