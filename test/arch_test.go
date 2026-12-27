package arch_test

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const (
	modulePrefix   = "github.com/muxi-Infra/MAgent/pkg/"
	internalPrefix = "github.com/muxi-Infra/MAgent/internal/"
	cmdPrefix      = "github.com/muxi-Infra/MAgent/cmd/"
)

type goPackage struct {
	ImportPath string   `json:"ImportPath"`
	Imports    []string `json:"Imports"`
}

// dependencyRule 定义某一层包禁止依赖的前缀列表。
type dependencyRule struct {
	sourcePrefix    string
	forbiddenPrefix []string
}

// TestPackageDependencyBoundaries 守护架构文档定义的单向依赖与隔离边界。
func TestPackageDependencyBoundaries(t *testing.T) {
	pkgs := listPackages(t, modulePrefix+"...")
	if len(pkgs) == 0 {
		t.Fatal("未发现任何 pkg/* 包")
	}

	rules := []dependencyRule{
		{
			// pkg/schema 是共用基础包，不允许依赖任何其他兄弟包。
			sourcePrefix: modulePrefix + "schema",
			forbiddenPrefix: []string{
				modulePrefix + "ai",
				modulePrefix + "agent",
				modulePrefix + "session",
				modulePrefix + "runtime",
			},
		},
		{
			// pkg/ai 不允许反向依赖上层包。
			sourcePrefix: modulePrefix + "ai",
			forbiddenPrefix: []string{
				modulePrefix + "agent",
				modulePrefix + "session",
				modulePrefix + "runtime",
			},
		},
		{
			// pkg/agent 不允许反向依赖 session/runtime，也不允许直接依赖具体 provider 实现。
			sourcePrefix: modulePrefix + "agent",
			forbiddenPrefix: []string{
				modulePrefix + "session",
				modulePrefix + "runtime",
				modulePrefix + "ai/providers",
			},
		},
		{
			// pkg/session 不允许反向依赖可选组装层 runtime。
			sourcePrefix: modulePrefix + "session",
			forbiddenPrefix: []string{
				modulePrefix + "runtime",
			},
		},
		{
			// pkg/runtime 不允许直接依赖具体存储适配器，应通过 store.Factory 交互。
			sourcePrefix: modulePrefix + "runtime",
			forbiddenPrefix: []string{
				modulePrefix + "session/store/jsonl",
				modulePrefix + "session/store/mysql",
			},
		},
	}

	checkPackageBoundaries(t, pkgs, rules, "依赖越界")
}

// TestInternalDependencyBoundaries 守护中台 internal/* 各并行包之间的无环单向依赖边界。
func TestInternalDependencyBoundaries(t *testing.T) {
	pkgs := listPackages(t, internalPrefix+"...")
	if len(pkgs) == 0 {
		t.Fatal("未发现任何 internal/* 包")
	}

	rules := []dependencyRule{
		{
			sourcePrefix: internalPrefix + "config",
			forbiddenPrefix: []string{
				internalPrefix + "storage",
				internalPrefix + "auth",
				internalPrefix + "sandbox",
				internalPrefix + "registry",
				internalPrefix + "service",
				internalPrefix + "httpapi",
				modulePrefix,
				cmdPrefix,
			},
		},
		{
			sourcePrefix: internalPrefix + "storage",
			forbiddenPrefix: []string{
				internalPrefix + "auth",
				internalPrefix + "sandbox",
				internalPrefix + "registry",
				internalPrefix + "service",
				internalPrefix + "httpapi",
				cmdPrefix,
			},
		},
		{
			sourcePrefix: internalPrefix + "auth",
			forbiddenPrefix: []string{
				internalPrefix + "storage",
				internalPrefix + "sandbox",
				internalPrefix + "registry",
				internalPrefix + "service",
				internalPrefix + "httpapi",
				modulePrefix,
				cmdPrefix,
			},
		},
		{
			sourcePrefix: internalPrefix + "sandbox",
			forbiddenPrefix: []string{
				internalPrefix + "auth",
				internalPrefix + "registry",
				internalPrefix + "service",
				internalPrefix + "httpapi",
				cmdPrefix,
			},
		},
		{
			sourcePrefix: internalPrefix + "registry",
			forbiddenPrefix: []string{
				internalPrefix + "service",
				internalPrefix + "httpapi",
				cmdPrefix,
			},
		},
		{
			sourcePrefix: internalPrefix + "service",
			forbiddenPrefix: []string{
				internalPrefix + "registry",
				internalPrefix + "sandbox",
				internalPrefix + "httpapi",
				cmdPrefix,
			},
		},
		{
			sourcePrefix: internalPrefix + "httpapi",
			forbiddenPrefix: []string{
				cmdPrefix,
			},
		},
	}

	checkPackageBoundaries(t, pkgs, rules, "中台依赖越界")
}

func checkPackageBoundaries(t *testing.T, pkgs []goPackage, rules []dependencyRule, label string) {
	t.Helper()
	for _, pkg := range pkgs {
		for _, rule := range rules {
			if !matchPrefix(pkg.ImportPath, rule.sourcePrefix) {
				continue
			}
			for _, imp := range pkg.Imports {
				for _, forbidden := range rule.forbiddenPrefix {
					if matchPrefix(imp, forbidden) {
						t.Errorf("%s: %s 不允许导入 %s（命中禁止前缀 %s）", label, pkg.ImportPath, imp, forbidden)
					}
				}
			}
		}
	}
}

func listPackages(t *testing.T, pattern string) []goPackage {
	t.Helper()

	cmd := exec.Command("go", "list", "-json", pattern)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("执行 go list 失败: %v", err)
	}

	var pkgs []goPackage
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p goPackage
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("解析 go list 输出失败: %v", err)
		}
		pkgs = append(pkgs, p)
	}
	return pkgs
}

// matchPrefix 按完整包路径段匹配，兼容末尾带或不带 "/" 的前缀，避免把 pkg/ai 误匹配成 pkg/ai_extra。
func matchPrefix(path, prefix string) bool {
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix == "" {
		return false
	}
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}

func TestMatchPrefix(t *testing.T) {
	cases := []struct {
		path   string
		prefix string
		want   bool
	}{
		{path: "github.com/muxi-Infra/MAgent/pkg/ai", prefix: modulePrefix, want: true},
		{path: "github.com/muxi-Infra/MAgent/pkg/ai/providers/openai", prefix: modulePrefix + "ai", want: true},
		{path: "github.com/muxi-Infra/MAgent/pkg/ai_extra", prefix: modulePrefix + "ai", want: false},
		{path: "github.com/muxi-Infra/MAgent/cmd/magent", prefix: cmdPrefix, want: true},
		{path: "github.com/muxi-Infra/MAgent/internal/service", prefix: internalPrefix + "service", want: true},
		{path: "github.com/muxi-Infra/MAgent/internal/service_extra", prefix: internalPrefix + "service", want: false},
		{path: "github.com/muxi-Infra/MAgent/pkg/ai", prefix: "", want: false},
		{path: "github.com/muxi-Infra/MAgent/pkg/ai", prefix: "/", want: false},
	}
	for _, tc := range cases {
		if got := matchPrefix(tc.path, tc.prefix); got != tc.want {
			t.Errorf("matchPrefix(%q, %q) = %v, want %v", tc.path, tc.prefix, got, tc.want)
		}
	}
}

// TestNoScatteredEntryTypeSwitches 禁止在白名单之外的业务文件中散落对 store.*Entry 的类型 switch。
func TestNoScatteredEntryTypeSwitches(t *testing.T) {
	allowed := map[string]bool{
		"pkg/session/store/codec.go":           true,
		"pkg/session/transcript/transcript.go": true,
		"pkg/session/compaction/compaction.go": true,
		"pkg/session/history.go":               true,
	}

	root := filepath.Clean("..")
	sessionDir := filepath.Join(root, "pkg", "session")
	fset := token.NewFileSet()

	err := filepath.WalkDir(sessionDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if allowed[rel] {
			return nil
		}

		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			ts, ok := n.(*ast.TypeSwitchStmt)
			if !ok || ts.Body == nil {
				return true
			}
			for _, stmt := range ts.Body.List {
				cc, ok := stmt.(*ast.CaseClause)
				if !ok {
					continue
				}
				for _, expr := range cc.List {
					if isStoreEntryStarExpr(expr) {
						pos := fset.Position(cc.Pos())
						t.Errorf("%s:%d 禁止新增散落的 store.*Entry 类型 switch，请复用 store.MarshalEntry/UnmarshalEntry/CloneEntry/SetBase 或 transcript.CanProject", rel, pos.Line)
						return false
					}
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("扫描 pkg/session 失败: %v", err)
	}
}

func isStoreEntryStarExpr(expr ast.Expr) bool {
	star, ok := expr.(*ast.StarExpr)
	if !ok {
		return false
	}
	switch x := star.X.(type) {
	case *ast.SelectorExpr:
		pkgIdent, ok := x.X.(*ast.Ident)
		return ok && pkgIdent.Name == "store" && strings.HasSuffix(x.Sel.Name, "Entry")
	case *ast.Ident:
		return strings.HasSuffix(x.Name, "Entry")
	default:
		return false
	}
}
