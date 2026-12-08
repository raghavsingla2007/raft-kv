package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// gitIn runs git in dir with a fixed identity (a throwaway fixture repo).
func gitIn(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("git %v: %v", args, err)
	}
	return strings.TrimSpace(string(out))
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestRun_FindsTheCommitOrFails: a results file whose source_tree is the
// tree of a commit (bench/results/ left out) passes and names the commit;
// one recorded on a tree that was never committed fails, and so does a
// file without source_tree.
func TestRun_FindsTheCommitOrFails(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	dir := t.TempDir()
	gitIn(t, dir, "init", "-q")
	writeFile(t, filepath.Join(dir, "a.go"), "package a\n")
	gitIn(t, dir, "add", "-A")
	tree := gitIn(t, dir, "write-tree")
	c := gitIn(t, dir, "commit-tree", tree, "-m", "one")
	gitIn(t, dir, "update-ref", "HEAD", c)

	good := filepath.Join(dir, "bench/results/good.json")
	writeFile(t, good, `{"source":{"source_tree":"`+tree+`"}}`)
	var out, errb bytes.Buffer
	if code := run(dir, []string{good}, &out, &errb); code != 0 || !strings.Contains(out.String(), c) {
		t.Fatalf("good file: exit %d, out %q, err %q; want 0 and commit %s", code, out.String(), errb.String(), c)
	}
	bad := filepath.Join(dir, "bench/results/bad.json")
	writeFile(t, bad, `{"source":{"source_tree":"4b825dc642cb6eb9a060e54bf8d69288fbee4904"}}`)
	out.Reset()
	if code := run(dir, []string{bad}, &out, &errb); code != 1 || !strings.Contains(out.String(), "FAIL") {
		t.Fatalf("uncommitted tree: exit %d, out %q; want 1 and FAIL", code, out.String())
	}
	none := filepath.Join(dir, "bench/results/none.json")
	writeFile(t, none, `{"source":{"git_commit":"`+c+`"}}`)
	if code := run(dir, []string{none}, &out, &errb); code != 1 {
		t.Fatalf("file without source_tree: exit %d, want 1", code)
	}
	if code := run(dir, nil, &out, &errb); code != 2 {
		t.Fatalf("no argument: exit %d, want 2", code)
	}
}
