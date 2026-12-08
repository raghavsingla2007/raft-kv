package main

import (
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testModule = "example.com/m"

func TestCheckFile_Rules(t *testing.T) {
	tests := []struct {
		name string
		src  string
		want []string // substrings of the expected violations, in order
	}{
		{
			name: "allowed imports only",
			src: `package p
import (
	"errors"
	"fmt"
	"slices"
	"example.com/m/internal/raft"
)
var _ = errors.New
var _ = fmt.Sprint
var _ = slices.Max[[]int]
var _ raft.T
`,
			want: nil,
		},
		{
			name: "forbidden import",
			src:  "package p\nimport \"os\"\nvar _ = os.Args\n",
			want: []string{`import "os" is not in the allow-list`},
		},
		{
			name: "sync is forbidden",
			src:  "package p\nimport \"sync\"\nvar _ sync.Mutex\n",
			want: []string{`import "sync" is not in the allow-list`},
		},
		{
			name: "time import",
			src:  "package p\nimport \"time\"\nvar _ = time.Now\n",
			want: []string{"time is forbidden"},
		},
		{
			name: "math/rand import",
			src:  "package p\nimport \"math/rand\"\nvar _ = rand.Int\n",
			want: []string{"math/rand is forbidden"},
		},
		{
			name: "math/rand/v2 import",
			src:  "package p\nimport \"math/rand/v2\"\nvar _ = rand.IntN\n",
			want: []string{"math/rand/v2 is forbidden"},
		},
		{
			name: "go statement",
			src:  "package p\nfunc f() { go f() }\n",
			want: []string{"go statement is forbidden"},
		},
		{
			name: "select statement",
			src:  "package p\nfunc f() { select {} }\n",
			want: []string{"select statement is forbidden"},
		},
		{
			name: "channel type, send and receive",
			src:  "package p\nfunc f(c chan int) { c <- 1; <-c }\n",
			want: []string{"channel type", "channel send", "channel receive"},
		},
		{
			name: "words in comments and strings are not violations",
			src:  "package p\n// go select time.Now() <-c\nvar s = \"go func() { select {} }\"\n",
			want: nil,
		},
		{
			name: "unrelated package of the same module",
			src:  "package p\nimport \"example.com/m/internal/sim\"\nvar _ sim.T\n",
			want: []string{`import "example.com/m/internal/sim" is not in the allow-list`},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vs, err := CheckFile(token.NewFileSet(), "x.go", []byte(tt.src), allowedImports(testModule))
			if err != nil {
				t.Fatalf("CheckFile: %v", err)
			}
			if len(vs) != len(tt.want) {
				t.Fatalf("got %d violations %v, want %d (%v)", len(vs), vs, len(tt.want), tt.want)
			}
			for i, w := range tt.want {
				if !strings.Contains(vs[i].Msg, w) {
					t.Errorf("violation %d = %q, want it to contain %q", i, vs[i].Msg, w)
				}
			}
		})
	}
}

func TestCheckFile_ParseError(t *testing.T) {
	if _, err := CheckFile(token.NewFileSet(), "x.go", []byte("package"), allowedImports(testModule)); err == nil {
		t.Fatal("want a parse error")
	}
}

func TestRun_SkipsTestFilesAndMissingPackages(t *testing.T) {
	root := t.TempDir()
	write := func(rel, content string) {
		t.Helper()
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module "+testModule+"\n\ngo 1.27\n")
	write("internal/raft/node.go", "package raft\n\ntype T int\n")
	// Test files may import testing and time; they are not checked.
	write("internal/raft/node_test.go", "package raft\nimport (\"testing\"; \"time\")\nfunc TestX(t *testing.T) { _ = time.Now() }\n")

	ok, err := run(root)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if !ok {
		t.Fatal("run reported violations for a pure package")
	}

	write("internal/raft/bad.go", "package raft\nfunc f() { go f() }\n")
	ok, err = run(root)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if ok {
		t.Fatal("run did not report the go statement")
	}
}
