// Command purity checks that the repository's pure packages stay pure
// (docs/PLAN.md §4.1). It parses every non-test Go file of the checked
// packages with go/parser and fails on:
//
//   - an import outside the allow-list (other checked packages are allowed),
//   - a go statement,
//   - a select statement,
//   - a channel type, send or receive,
//   - an import of time, math/rand or math/rand/v2.
//
// Run it from the repository root with `go run ./scripts/purity`. A checked
// package that does not exist yet is reported with an explicit SKIP line.
package main

import (
	"bufio"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// checkedPackages are the module-relative directories that must stay pure.
var checkedPackages = []string{
	"internal/raft",
	"internal/client/clientsm",
}

// stdlibAllowList is the set of standard-library imports a pure package may use.
var stdlibAllowList = []string{
	"encoding/binary",
	"errors",
	"fmt",
	"hash/crc32",
	"hash/fnv",
	"math",
	"math/bits",
	"slices",
	"sort",
	"strings",
}

// bannedImports get a specific message even though the allow-list excludes them.
var bannedImports = map[string]string{
	"time":         "time is forbidden: time advances only through Tick (§4.1)",
	"math/rand":    "math/rand is forbidden: randomness is injected through Rand (§4.1)",
	"math/rand/v2": "math/rand/v2 is forbidden: randomness is injected through Rand (§4.1)",
}

// Violation is one purity rule broken at a source position.
type Violation struct {
	Pos token.Position
	Msg string
}

// String formats the violation as "file:line:col: message".
func (v Violation) String() string {
	return fmt.Sprintf("%s: %s", v.Pos, v.Msg)
}

// allowedImports builds the import allow-list for a module.
func allowedImports(modulePath string) map[string]bool {
	allowed := make(map[string]bool)
	for _, p := range stdlibAllowList {
		allowed[p] = true
	}
	for _, p := range checkedPackages {
		allowed[modulePath+"/"+p] = true
	}
	return allowed
}

// CheckFile parses one Go source file and returns every purity violation in
// it, in source order.
func CheckFile(fset *token.FileSet, filename string, src []byte, allowed map[string]bool) ([]Violation, error) {
	f, err := parser.ParseFile(fset, filename, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var out []Violation
	add := func(pos token.Pos, msg string) {
		out = append(out, Violation{Pos: fset.Position(pos), Msg: msg})
	}
	for _, imp := range f.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			return nil, fmt.Errorf("%s: bad import path %s", fset.Position(imp.Pos()), imp.Path.Value)
		}
		if msg, ok := bannedImports[path]; ok {
			add(imp.Pos(), msg)
			continue
		}
		if !allowed[path] {
			add(imp.Pos(), fmt.Sprintf("import %q is not in the allow-list", path))
		}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			add(n.Pos(), "go statement is forbidden: no goroutines (§4.1)")
		case *ast.SelectStmt:
			add(n.Pos(), "select statement is forbidden (§4.1)")
		case *ast.ChanType:
			add(n.Pos(), "channel type is forbidden (§4.1)")
		case *ast.SendStmt:
			add(n.Pos(), "channel send is forbidden (§4.1)")
		case *ast.UnaryExpr:
			if n.Op == token.ARROW {
				add(n.Pos(), "channel receive is forbidden (§4.1)")
			}
		}
		return true
	})
	sort.SliceStable(out, func(i, j int) bool { return out[i].Pos.Offset < out[j].Pos.Offset })
	return out, nil
}

// checkDir checks every non-test .go file directly inside dir.
func checkDir(fset *token.FileSet, dir string, allowed map[string]bool) (files int, vs []Violation, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, nil, err
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		path := filepath.Join(dir, name)
		src, err := os.ReadFile(path)
		if err != nil {
			return 0, nil, err
		}
		fv, err := CheckFile(fset, path, src, allowed)
		if err != nil {
			return 0, nil, err
		}
		files++
		vs = append(vs, fv...)
	}
	return files, vs, nil
}

// modulePath reads the module path from root/go.mod.
func modulePath(root string) (string, error) {
	f, err := os.Open(filepath.Join(root, "go.mod"))
	if err != nil {
		return "", err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if rest, ok := strings.CutPrefix(line, "module "); ok {
			return strings.Trim(strings.TrimSpace(rest), `"`), nil
		}
	}
	if err := sc.Err(); err != nil {
		return "", err
	}
	return "", errors.New("go.mod has no module line")
}

func run(root string) (ok bool, err error) {
	mod, err := modulePath(root)
	if err != nil {
		return false, err
	}
	allowed := allowedImports(mod)
	fset := token.NewFileSet()
	ok = true
	for _, pkg := range checkedPackages {
		dir := filepath.Join(root, filepath.FromSlash(pkg))
		if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
			fmt.Printf("SKIP purity %s: package does not exist yet\n", pkg)
			continue
		}
		files, vs, err := checkDir(fset, dir, allowed)
		if err != nil {
			return false, err
		}
		for _, v := range vs {
			fmt.Println(v)
		}
		if len(vs) > 0 {
			ok = false
			fmt.Printf("FAIL purity %s: %d violation(s)\n", pkg, len(vs))
			continue
		}
		fmt.Printf("ok   purity %s (%d files)\n", pkg, files)
	}
	return ok, nil
}

func main() {
	ok, err := run(".")
	if err != nil {
		fmt.Fprintln(os.Stderr, "purity:", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}
