package bench

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// ResultsDir is where results files live. It is left out of the source
// tree hash, so a results file committed after its run still names the
// tree it was produced from.
const ResultsDir = "bench/results"

// SourceTree returns the git tree hash of the working tree in dir as it
// would be committed (tracked and untracked files, .gitignore applied),
// with ResultsDir left out. It is built in a temporary index with a
// temporary object directory (the repository's objects serve as an
// alternate), so nothing in the repository changes: not its index and not
// its object database.
func SourceTree(dir string) (string, error) {
	return withTempIndex(dir, func(g gitFunc) error {
		if _, err := g("rev-parse", "--verify", "-q", "HEAD"); err == nil {
			if _, err := g("read-tree", "HEAD"); err != nil {
				return err
			}
		}
		_, err := g("add", "-A", "--", ".")
		return err
	})
}

// CommitTree returns the tree hash of commit with ResultsDir left out,
// computed the same way as SourceTree.
func CommitTree(dir, commit string) (string, error) {
	return withTempIndex(dir, func(g gitFunc) error {
		_, err := g("read-tree", commit)
		return err
	})
}

// MatchingCommits returns the commits reachable from any ref or HEAD
// whose tree, with ResultsDir left out, is tree, newest first.
func MatchingCommits(dir, tree string) ([]string, error) {
	if tree == "" {
		return nil, errors.New("empty source tree")
	}
	out, err := git(dir, nil, "rev-list", "--all", "HEAD")
	if err != nil {
		return nil, err
	}
	var match []string
	for _, c := range strings.Fields(out) {
		t, err := CommitTree(dir, c)
		if err != nil {
			return nil, err
		}
		if t == tree {
			match = append(match, c)
		}
	}
	return match, nil
}

type gitFunc func(args ...string) (string, error)

// withTempIndex runs fill against a fresh temporary index, removes
// ResultsDir from it and writes the tree. New objects go to a temporary
// object directory; the repository's objects are read through
// GIT_ALTERNATE_OBJECT_DIRECTORIES.
func withTempIndex(dir string, fill func(gitFunc) error) (string, error) {
	objects, err := git(dir, nil, "rev-parse", "--path-format=absolute", "--git-path", "objects")
	if err != nil {
		return "", err
	}
	tmp, err := os.MkdirTemp("", "raftkv-index-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	// Git only accepts an object directory that exists.
	if err := os.MkdirAll(filepath.Join(tmp, "objects"), 0o755); err != nil {
		return "", err
	}
	env := []string{
		"GIT_INDEX_FILE=" + filepath.Join(tmp, "index"),
		"GIT_OBJECT_DIRECTORY=" + filepath.Join(tmp, "objects"),
		"GIT_ALTERNATE_OBJECT_DIRECTORIES=" + objects,
	}
	g := func(args ...string) (string, error) { return git(dir, env, args...) }
	if err := fill(g); err != nil {
		return "", err
	}
	// -f: after read-tree of an older commit, the staged results differ
	// from both the working tree and HEAD, and git rm refuses without it.
	if _, err := g("rm", "-r", "-q", "-f", "--cached", "--ignore-unmatch", "--", ResultsDir); err != nil {
		return "", err
	}
	return g("write-tree")
}

// git runs git in dir with extra environment and returns its trimmed
// standard output.
func git(dir string, env []string, args ...string) (string, error) {
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), env...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("git %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(string(out)), nil
}
