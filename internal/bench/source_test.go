package bench

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

// fixtureRepo is a throwaway git repository in a temp dir.
type fixtureRepo struct {
	t   *testing.T
	dir string
}

func newFixtureRepo(t *testing.T) *fixtureRepo {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	r := &fixtureRepo{t: t, dir: t.TempDir()}
	r.git("init", "-q")
	r.write(".gitignore", "/ignored/\n")
	r.write("main.go", "package main\n")
	r.write(ResultsDir+"/old.json", "{}\n")
	return r
}

func (r *fixtureRepo) git(args ...string) string {
	r.t.Helper()
	out, err := git(r.dir, []string{"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid"}, args...)
	if err != nil {
		r.t.Fatal(err)
	}
	return out
}

func (r *fixtureRepo) write(path, content string) {
	r.t.Helper()
	p := filepath.Join(r.dir, path)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

// snapshot records the whole working tree in the fixture repo's history
// with plumbing commands (its own index, a new commit on HEAD) and
// returns the commit.
func (r *fixtureRepo) snapshot(msg string) string {
	r.t.Helper()
	r.git("add", "-A")
	tree := r.git("write-tree")
	args := []string{"commit-tree", tree, "-m", msg}
	if head, err := git(r.dir, nil, "rev-parse", "--verify", "-q", "HEAD"); err == nil {
		args = append(args, "-p", head)
	}
	c := r.git(args...)
	r.git("update-ref", "HEAD", c)
	return c
}

func (r *fixtureRepo) sourceTree() string {
	r.t.Helper()
	tree, err := SourceTree(r.dir)
	if err != nil {
		r.t.Fatal(err)
	}
	return tree
}

// TestSourceTree_IgnoresResultsAndMatchesTheCommit: the source tree does
// not change when results files are added, changes with any source
// change (committed or not, tracked or untracked), ignores ignored files,
// and equals the tree of the commit that adds both the source and the
// results, with the results left out.
func TestSourceTree_IgnoresResultsAndMatchesTheCommit(t *testing.T) {
	r := newFixtureRepo(t)
	t0 := r.sourceTree() // no commit yet
	r.write(ResultsDir+"/new.json", `{"x":1}`)
	r.write("ignored/junk", "x")
	if got := r.sourceTree(); got != t0 {
		t.Fatalf("source tree changed with results or ignored files: %s -> %s", t0, got)
	}
	c1 := r.snapshot("one")
	if got, err := CommitTree(r.dir, c1); err != nil || got != t0 {
		t.Fatalf("CommitTree = %s, %v; want %s", got, err, t0)
	}
	r.write("main.go", "package main // changed\n")
	t1 := r.sourceTree()
	if t1 == t0 {
		t.Fatal("source tree did not change with an uncommitted source change")
	}
	r.write("extra.go", "package main\n")
	t2 := r.sourceTree()
	if t2 == t1 {
		t.Fatal("source tree did not change with an untracked file")
	}
	// The results of a run on the uncommitted tree are committed together
	// with it: the commit matches the recorded source tree.
	r.write(ResultsDir+"/run.json", `{"source":{"source_tree":"`+t2+`"}}`)
	r.write(ResultsDir+"/new.json", `{"x":3}`) // a rerun replaces a results file
	c2 := r.snapshot("two")
	match, err := MatchingCommits(r.dir, t2)
	if err != nil || !slices.Equal(match, []string{c2}) {
		t.Fatalf("MatchingCommits(%s) = %v, %v; want [%s]", t2, match, err, c2)
	}
	if match, err := MatchingCommits(r.dir, t1); err != nil || len(match) != 0 {
		t.Fatalf("MatchingCommits(never committed tree) = %v, %v; want none", match, err)
	}
	// An older commit whose results files differ from both HEAD and the
	// working tree still matches its own tree (regression: git rm --cached
	// refused to drop such staged results without -f).
	r.write(ResultsDir+"/new.json", `{"x":2}`)
	r.write(ResultsDir+"/run.json", `{"changed":true}`)
	if match, err := MatchingCommits(r.dir, t0); err != nil || !slices.Equal(match, []string{c1}) {
		t.Fatalf("MatchingCommits(%s) with changed results = %v, %v; want [%s]", t0, match, err, c1)
	}
	if got := r.sourceTree(); got != t2 {
		t.Fatalf("source tree changed with results files only: %s -> %s", t2, got)
	}
	// The repository's own index and object database are untouched by
	// SourceTree.
	before := r.git("ls-files", "-s")
	objsBefore := r.git("count-objects", "-v")
	r.write("main.go", "package main // changed again\n")
	r.write("brand-new.go", "package main // never added\n")
	r.sourceTree()
	if after := r.git("ls-files", "-s"); after != before {
		t.Fatal("SourceTree changed the repository's index")
	}
	if after := r.git("count-objects", "-v"); after != objsBefore {
		t.Fatalf("SourceTree wrote to the object database:\n%s\nthen\n%s", objsBefore, after)
	}
}

func TestMatchingCommits_RejectsEmptyTree(t *testing.T) {
	if _, err := MatchingCommits(".", ""); err == nil {
		t.Fatal("MatchingCommits accepted an empty tree")
	}
}
