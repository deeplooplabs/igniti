//go:build ignore

// doccheck 核对文档里引用的 orbit 自有标识符在代码中确实存在：
//
//   - 反引号里的 `pkg.Symbol`：pkg 是本仓库某个包名（或文档约定的 import 别名）时，
//     Symbol 必须是该包的导出符号；写成 `pkg.Symbol(` 的必须是函数。
//   - `pkg.Type.Method`：Type 必须是类型，且拥有该方法。
//   - `pkg.Var.Method`（如 `webstarter.Starter.Get`）：Var 是包级变量时，按它的类型核对方法——
//     变量声明里写的类型，或初始化它的构造函数的首个返回值。类型来自第三方、核对不了的不报。
//
// 它挡的是"文档写了不存在的名字""把类型当函数调用"这类漂移；签名与行为是否一致仍需人工评审。
//
// 不扫描的对象：历史记录 MESSAGING-REDESIGN.md 与迁移对照 MIGRATION.md（有意引用旧名）。
// 与标准库或官方库同名的自有包 http / grpc / log 的裸写形式无法区分归属，只核对带别名的写法
// （orbithttp / orbitgrpc / orbitlog）；与自有包同名的第三方符号和有意提到的"不存在的 API"走白名单。
// contrib/log/zap（包名 zap）与 contrib/log/zerolog（包名 zerolog）同理：裸写 zap.X / zerolog.X
// 说的多半是上游库，只核对 orbitzap / orbitzerolog 的写法。
// contrib/telemetry/slog（包名 slog）同理：裸写 slog.X 说的多半是标准库 log/slog，只核对 otelslog 的写法。
//
// 用法：go run scripts/doccheck/main.go [额外的 markdown 文件...]
package main

import (
	"bufio"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// alias → 自有包名：与标准库或第三方库同名的包，文档统一用别名引用。
var alias = map[string]string{
	"orbithttp":    "http",
	"orbitgrpc":    "grpc",
	"orbitlog":     "log",
	"orbitzap":     "zap",
	"orbitzerolog": "zerolog",
	"orbitsql":     "sql",
	"otelslog":     "slog",
}

// 与标准库或第三方库同名的自有包：裸写 `http.X` 无法判断是哪一个，只核对别名写法。
var ambiguous = map[string]bool{"http": true, "grpc": true, "log": true, "zap": true, "zerolog": true, "sql": true, "slog": true}

// 与自有包同名的标准库或第三方包里、文档会引用到的符号：不算漂移。
// 遇到新的误报，先确认它确实属于对方的包，再补进这里。
var foreign = map[string]map[string]bool{
	// runtime/debug
	"debug": set("ReadBuildInfo", "Stack"),
	// github.com/segmentio/kafka-go（package kafka）
	"kafka": set("Reader", "Writer", "WriteErrors", "ReaderConfig", "WriterConfig", "Transport", "Dialer",
		"Conn", "Partition", "Message", "Client", "Balancer", "Murmur2Balancer", "Logger", "ErrorLogger",
		"SASLMechanism", "Compression"),
	// github.com/google/wire
	"wire": set("Build", "NewSet", "Bind", "Inject", "Provide", "StructFields", "FieldsOf", "Value",
		"InterfaceValue", "Var", "Key"),
	// go.uber.org/zap（package zap）
	"zap": set("NewProductionEncoderConfig", "NewDevelopmentEncoderConfig"),
	// github.com/rs/zerolog（package zerolog）
	"zerolog": set("NewSlogHandler", "NewConsoleWriter", "SetGlobalLevel", "TimeFieldFormat",
		"DurationFieldUnit", "DurationFieldInteger", "TimestampFieldName", "LevelFieldName", "MessageFieldName"),
}

// 文档有意提到的、明确不做的 API。
var intentional = map[string]bool{"orbit.Get": true, "orbit.Default": true}

func set(names ...string) map[string]bool {
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}
	return m
}

// 有意引用旧名的文档。
var skippedDocs = map[string]bool{
	"docs/MESSAGING-REDESIGN.md": true,
	"docs/MIGRATION.md":          true,
}

type pkgInfo struct {
	syms    map[string]string          // 导出名 → "func" / "type" / "other"
	methods map[string]map[string]bool // 类型名 → 方法名
	funcs   map[string]string          // 导出函数名 → 首个返回值的类型名（去掉指针与类型参数）
	vars    map[string]varDecl         // 导出变量名 → 声明

	varTypes map[string]typeRef // 导出变量名 → 它的类型所在的包（resolveVarTypes 配上）
}

// varDecl 是一个包级变量的声明：类型与初始化表达式都可能是 nil。
type varDecl struct {
	typ  ast.Expr
	init ast.Expr
}

// typeRef 是一个类型在哪个包里：包名，加上去掉指针与类型参数的类型名。
type typeRef struct{ pkg, name string }

func main() {
	root, err := repoRoot()
	if err != nil {
		fail(err)
	}
	pkgs, err := collectPackages(root)
	if err != nil {
		fail(err)
	}
	resolveVarTypes(pkgs)
	docs, err := defaultDocs(root, os.Args[1:])
	if err != nil {
		fail(err)
	}
	var problems []string
	for _, doc := range docs {
		problems = append(problems, checkDoc(root, doc, pkgs)...)
	}
	if len(problems) > 0 {
		for _, p := range problems {
			fmt.Println(p)
		}
		fmt.Fprintf(os.Stderr, "doccheck: %d 处文档引用与代码不符\n", len(problems))
		os.Exit(1)
	}
	fmt.Printf("doccheck: %d 份文档的自有标识符引用全部存在\n", len(docs))
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "doccheck:", err)
	os.Exit(1)
}

func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.work")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("找不到 go.work，请在仓库内运行")
		}
		dir = parent
	}
}

// collectPackages 解析全部非测试源文件，按包名汇总导出符号与方法。
func collectPackages(root string) (map[string]*pkgInfo, error) {
	pkgs := map[string]*pkgInfo{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root {
				name := d.Name()
				if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "scripts" || name == "vendor" {
					return filepath.SkipDir
				}
			}
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return fmt.Errorf("解析 %s: %w", path, err)
		}
		if f.Name.Name == "main" {
			return nil
		}
		p := pkgs[f.Name.Name]
		if p == nil {
			p = &pkgInfo{
				syms:     map[string]string{},
				methods:  map[string]map[string]bool{},
				funcs:    map[string]string{},
				vars:     map[string]varDecl{},
				varTypes: map[string]typeRef{},
			}
			pkgs[f.Name.Name] = p
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					if !d.Name.IsExported() {
						continue
					}
					p.syms[d.Name.Name] = "func"
					if d.Type.Results != nil && len(d.Type.Results.List) > 0 {
						// 只记本包的类型：返回别包类型的函数，方法的归属要回到那个包去找，这里用不上
						if t := typeOf(d.Type.Results.List[0].Type, f.Name.Name); t.name != "" && t.pkg == f.Name.Name {
							p.funcs[d.Name.Name] = t.name
						}
					}
					continue
				}
				recv := receiverName(d.Recv.List[0].Type)
				if p.methods[recv] == nil {
					p.methods[recv] = map[string]bool{}
				}
				p.methods[recv][d.Name.Name] = true
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() {
							p.syms[s.Name.Name] = "type"
						}
					case *ast.ValueSpec:
						for i, n := range s.Names {
							if !n.IsExported() {
								continue
							}
							p.syms[n.Name] = "other"
							if d.Tok != token.VAR {
								continue
							}
							decl := varDecl{typ: s.Type}
							switch {
							case len(s.Values) == len(s.Names):
								decl.init = s.Values[i]
							case len(s.Values) == 1:
								decl.init = s.Values[0]
							}
							p.vars[n.Name] = decl
						}
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return pkgs, nil
}

// typeOf 认出一个表达式写的是哪个包里的哪个类型：去掉指针、括号与类型参数；限定名 `pkg.T` 归 pkg，
// 不带限定符的归 current。认不出（接口、结构体字面量、第三方类型等）返回空 name。
func typeOf(expr ast.Expr, current string) typeRef {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return typeOf(t.X, current)
	case *ast.ParenExpr:
		return typeOf(t.X, current)
	case *ast.IndexExpr:
		return typeOf(t.X, current)
	case *ast.IndexListExpr:
		return typeOf(t.X, current)
	case *ast.Ident:
		return typeRef{current, t.Name}
	case *ast.SelectorExpr:
		if pkg, ok := t.X.(*ast.Ident); ok {
			return typeRef{pkg.Name, t.Sel.Name}
		}
	}
	return typeRef{}
}

// resolveVarTypes 给每个包级变量配上类型所在的包：声明里写了类型就用它；否则看初始化表达式——
// 构造函数调用的首个返回值，或 `T{...}` / `&T{...}` 的 T。全部包解析完才能跨包找构造函数，
// 所以单独一遍。推不出的变量留着不配，引用它的方法时不报。
func resolveVarTypes(pkgs map[string]*pkgInfo) {
	for pkgName, p := range pkgs {
		for v, d := range p.vars {
			switch {
			case d.typ != nil:
				p.varTypes[v] = typeOf(d.typ, pkgName)
			case d.init != nil:
				if t, ok := initType(d.init, pkgName, pkgs); ok {
					p.varTypes[v] = t
				}
			}
		}
	}
}

// initType 是初始化表达式给出的类型；认不出返回 ok == false。
func initType(expr ast.Expr, current string, pkgs map[string]*pkgInfo) (typeRef, bool) {
	call := func(fun ast.Expr) (typeRef, bool) {
		fn := typeOf(fun, current)
		if fn.name == "" || fn.pkg == "" {
			return typeRef{}, false
		}
		owner := pkgs[fn.pkg]
		switch {
		case owner == nil:
			return typeRef{}, false
		case owner.syms[fn.name] == "type": // 类型转换 T(...)
			return fn, true
		case owner.funcs[fn.name] != "":
			return typeRef{fn.pkg, owner.funcs[fn.name]}, true
		}
		return typeRef{}, false
	}
	switch t := expr.(type) {
	case *ast.CallExpr:
		return call(t.Fun)
	case *ast.CompositeLit:
		if r := typeOf(t.Type, current); r.name != "" {
			return r, true
		}
	case *ast.UnaryExpr:
		if t.Op == token.AND {
			return initType(t.X, current, pkgs)
		}
	}
	return typeRef{}, false
}

// receiverName 取接收者的类型名，兼容指针与泛型接收者（如 *Watcher[T]）。
func receiverName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return receiverName(t.X)
	case *ast.IndexExpr:
		return receiverName(t.X)
	case *ast.IndexListExpr:
		return receiverName(t.X)
	case *ast.Ident:
		return t.Name
	}
	return ""
}

func defaultDocs(root string, extra []string) ([]string, error) {
	seen := map[string]bool{}
	var docs []string
	add := func(rel string) {
		if !seen[rel] && !skippedDocs[rel] {
			seen[rel] = true
			docs = append(docs, rel)
		}
	}
	add("README.md")
	entries, err := os.ReadDir(filepath.Join(root, "docs"))
	if err == nil {
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".md") {
				add("docs/" + e.Name())
			}
		}
	}
	examples, err := filepath.Glob(filepath.Join(root, "_examples", "*", "README.md"))
	if err == nil {
		for _, p := range examples {
			rel, _ := filepath.Rel(root, p)
			add(rel)
		}
	}
	top, _ := filepath.Glob(filepath.Join(root, "_examples", "README.md"))
	for _, p := range top {
		rel, _ := filepath.Rel(root, p)
		add(rel)
	}
	for _, e := range extra {
		rel, err := filepath.Rel(root, e)
		if err != nil || strings.HasPrefix(rel, "..") {
			return nil, fmt.Errorf("文档必须在仓库内: %s", e)
		}
		add(rel)
	}
	sort.Strings(docs)
	return docs, nil
}

var (
	tickRe = regexp.MustCompile("`([^`\n]+)`")
	// pkg.Symbol 或 pkg.Type.Method；\b 避免 myconfig.X 被当成 config.X。
	refRe = regexp.MustCompile(`\b([a-z][a-z0-9_]*)\.([A-Z][A-Za-z0-9_]*)(?:\.([A-Z][A-Za-z0-9_]*))?`)
)

func checkDoc(root, rel string, pkgs map[string]*pkgInfo) []string {
	data, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		return []string{fmt.Sprintf("%s: %v", rel, err)}
	}
	var out []string
	sc := bufio.NewScanner(strings.NewReader(string(data)))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	line := 0
	for sc.Scan() {
		line++
		for _, tick := range tickRe.FindAllStringSubmatch(sc.Text(), -1) {
			span := tick[1]
			for _, loc := range refRe.FindAllStringSubmatchIndex(span, -1) {
				if p := checkRef(span, loc, pkgs); p != "" {
					out = append(out, fmt.Sprintf("%s:%d: `%s` — %s", rel, line, span, p))
				}
			}
		}
	}
	return out
}

func checkRef(span string, loc []int, pkgs map[string]*pkgInfo) string {
	name, viaAlias := span[loc[2]:loc[3]], false
	if target, ok := alias[name]; ok {
		name, viaAlias = target, true
	}
	p, ours := pkgs[name]
	if !ours || (ambiguous[name] && !viaAlias) {
		return ""
	}
	sym := span[loc[4]:loc[5]]
	if intentional[name+"."+sym] {
		return ""
	}
	called := loc[1] < len(span) && span[loc[1]] == '('
	if loc[6] >= 0 { // pkg.Type.Method，或 pkg.Var.Method
		method := span[loc[6]:loc[7]]
		owner, typ := p, sym
		if p.syms[sym] != "type" {
			_, isVar := p.vars[sym]
			vt := p.varTypes[sym]
			if vt.name == "" {
				if isVar {
					return "" // 变量的类型推不出来（多半来自第三方）：核对不了
				}
				return fmt.Sprintf("%s.%s 不是类型", name, sym)
			}
			owner, typ = pkgs[vt.pkg], vt.name
		}
		if owner == nil || owner.methods[typ] == nil {
			return "" // 类型的定义不在本仓库：核对不了
		}
		if !owner.methods[typ][method] {
			return fmt.Sprintf("类型 %s.%s 没有方法 %s", name, sym, method)
		}
		return ""
	}
	kind, ok := p.syms[sym]
	if !ok {
		if foreign[name][sym] {
			return ""
		}
		return fmt.Sprintf("自有包 %s 没有导出符号 %s", name, sym)
	}
	if called && kind != "func" {
		return fmt.Sprintf("%s.%s 是%s，不能当函数调用", name, sym, map[string]string{"type": "类型", "other": "常量或变量"}[kind])
	}
	return ""
}
