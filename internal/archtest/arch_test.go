// Package archtest checks that the pure packages stay pure (spec 14.2 and
// 16.2): no I/O, no networking or database packages, no wall clock and no
// unseeded randomness. It runs with go test ./..., so locally and in CI.
//
// Map iteration order cannot be checked here. The determinism tests (INV-7)
// cover it from Phase 3.
package archtest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const module = "github.com/0xuntamed/flowgate"

// purePackages must pass every rule.
var purePackages = []string{
	module + "/internal/sched",
	module + "/internal/limiter",
	module + "/internal/backendmodel",
}

// bannedDeps may not appear anywhere in a pure package's dependency tree. A
// path matches if it equals an entry or starts with entry + "/".
var bannedDeps = []string{
	"net",
	"database/sql",
	"github.com/jackc/pgx",
	module + "/internal/edge",
	module + "/internal/record",
	module + "/internal/config",
	module + "/internal/platform",
}

// bannedImports may not be imported directly. They cannot be banned from the
// whole tree, because fmt itself imports os.
var bannedImports = []string{"os", "syscall", "log", "log/slog", "crypto/rand", "math/rand"}

// bannedTimeCalls read or wait on the wall clock.
var bannedTimeCalls = []string{"Now", "Since", "Until", "Sleep", "After", "AfterFunc", "Tick", "NewTimer", "NewTicker"}

// allowedRandNames are the parts of math/rand/v2 that need an explicit seed.
var allowedRandNames = []string{"New", "NewPCG", "NewChaCha8", "NewZipf", "Rand", "PCG", "ChaCha8", "Source", "Zipf"}

type violation struct {
	Rule   string // import, dependency or call
	Detail string
	Pos    string
}

func (v violation) String() string { return fmt.Sprintf("%s %s at %s", v.Rule, v.Detail, v.Pos) }

func TestPurePackagesAreClean(t *testing.T) {
	for _, p := range listPackages(t, purePackages...) {
		t.Run(path.Base(p.ImportPath), func(t *testing.T) {
			assert.Empty(t, check(t, p), "pure package %s breaks the purity rules", p.ImportPath)
		})
	}
}

// TestCheckerCatchesViolations proves the check works, using fixture packages
// that each break one rule.
func TestCheckerCatchesViolations(t *testing.T) {
	want := map[string]string{
		"timenow":        "call time.Now",
		"globalrand":     "call rand.IntN",
		"aliasrand":      "call mrand.Uint64",
		"directos":       "import os",
		"transitivehttp": "dependency net/http",
		"httphelper":     "import net/http",
		"clean":          "",
	}
	var paths []string
	for name := range want {
		paths = append(paths, module+"/testdata/archtest/"+name)
	}
	slices.Sort(paths)

	for _, p := range listPackages(t, paths...) {
		name := path.Base(p.ImportPath)
		t.Run(name, func(t *testing.T) {
			var got []string
			for _, v := range check(t, p) {
				got = append(got, v.Rule+" "+v.Detail)
			}
			if want[name] == "" {
				assert.Empty(t, got)
				return
			}
			assert.Contains(t, got, want[name])
		})
	}
}

type pkgInfo struct {
	ImportPath string
	Dir        string
	GoFiles    []string
	Imports    []string
	Deps       []string
	Error      *struct{ Err string }
}

func listPackages(t *testing.T, paths ...string) []pkgInfo {
	t.Helper()
	cmd := exec.Command("go", append([]string{"list", "-json"}, paths...)...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "go list: %s", stderr.String())

	var pkgs []pkgInfo
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p pkgInfo
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else {
			require.NoError(t, err)
		}
		require.Nil(t, p.Error, "package %s", p.ImportPath)
		pkgs = append(pkgs, p)
	}
	require.Len(t, pkgs, len(paths))
	return pkgs
}

func check(t *testing.T, p pkgInfo) []violation {
	t.Helper()
	var vs []violation
	for _, imp := range p.Imports {
		if slices.Contains(bannedImports, imp) || matches(imp, bannedDeps) {
			vs = append(vs, violation{Rule: "import", Detail: imp, Pos: p.ImportPath})
		}
	}
	for _, dep := range p.Deps {
		if matches(dep, bannedDeps) && !slices.Contains(p.Imports, dep) {
			vs = append(vs, violation{Rule: "dependency", Detail: dep, Pos: p.ImportPath})
		}
	}
	fset := token.NewFileSet()
	for _, name := range p.GoFiles {
		f, err := parser.ParseFile(fset, filepath.Join(p.Dir, name), nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		vs = append(vs, checkCalls(fset, f)...)
	}
	return vs
}

func checkCalls(fset *token.FileSet, f *ast.File) []violation {
	var vs []violation
	local := map[string]string{} // local name → import path, for time and math/rand/v2
	for _, imp := range f.Imports {
		p, _ := strconv.Unquote(imp.Path.Value)
		if p != "time" && p != "math/rand/v2" {
			continue
		}
		name := defaultName(p)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name == "." {
			vs = append(vs, violation{Rule: "import", Detail: "dot import of " + p, Pos: fset.Position(imp.Pos()).String()})
			continue
		}
		local[name] = p
	}
	ast.Inspect(f, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		x, ok := sel.X.(*ast.Ident)
		if !ok {
			return true
		}
		var banned bool
		switch local[x.Name] {
		case "time":
			banned = slices.Contains(bannedTimeCalls, sel.Sel.Name)
		case "math/rand/v2":
			banned = !slices.Contains(allowedRandNames, sel.Sel.Name)
		}
		if banned {
			vs = append(vs, violation{Rule: "call", Detail: x.Name + "." + sel.Sel.Name, Pos: fset.Position(sel.Pos()).String()})
		}
		return true
	})
	return vs
}

var versionSuffix = regexp.MustCompile(`^v[0-9]+$`)

// defaultName is the name a package gets when imported without an alias.
func defaultName(importPath string) string {
	parts := strings.Split(importPath, "/")
	if len(parts) > 1 && versionSuffix.MatchString(parts[len(parts)-1]) {
		return parts[len(parts)-2]
	}
	return parts[len(parts)-1]
}

func matches(p string, list []string) bool {
	for _, banned := range list {
		if p == banned || strings.HasPrefix(p, banned+"/") {
			return true
		}
	}
	return false
}
