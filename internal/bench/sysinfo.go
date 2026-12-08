// Package bench holds helpers shared by the benchmark and chaos tools: host
// and source metadata for results files (docs/PLAN.md §8, §15). Every
// results file records the hardware, the OS, the Go version, the source
// tree hash (the verifiable reference: `make verify-results` finds the
// commits with that tree) and, as extra information, the commit with a
// dirty flag, so a number can be traced to what produced it.
package bench

import (
	"bufio"
	"bytes"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
)

// Host describes the machine a result was measured on.
type Host struct {
	CPU   string  `json:"cpu"`
	Cores int     `json:"cores"`
	RAMGB float64 `json:"ram_gb"`
	OS    string  `json:"os"`
	Go    string  `json:"go"`
}

// Source identifies the code a result was produced from.
type Source struct {
	// SourceTree is the git tree hash of the working tree with ResultsDir
	// left out (SourceTree), or "" outside a git checkout. Unlike the
	// commit it also pins uncommitted changes: the commit that adds the
	// results file has this tree once ResultsDir is left out.
	SourceTree string `json:"source_tree"`
	// Commit is the full hash of HEAD, or "unknown" outside a git
	// checkout.
	Commit string `json:"git_commit"`
	// Dirty reports uncommitted changes to tracked or untracked files when
	// the result was produced.
	Dirty bool `json:"git_dirty"`
}

// Short returns the abbreviated commit, with "+dirty" if Dirty.
func (s Source) Short() string {
	c := s.Commit
	if len(c) > 7 {
		c = c[:7]
	}
	if s.Dirty {
		c += "+dirty"
	}
	return c
}

// HostInfo describes this machine. Fields it cannot determine are left
// as "unknown" or zero rather than guessed.
func HostInfo() Host {
	h := Host{CPU: "unknown", Cores: runtime.NumCPU(), OS: runtime.GOOS, Go: runtime.Version()}
	switch runtime.GOOS {
	case "darwin":
		if v := run("sysctl", "-n", "machdep.cpu.brand_string"); v != "" {
			h.CPU = v
		}
		if v, err := strconv.ParseFloat(run("sysctl", "-n", "hw.memsize"), 64); err == nil {
			h.RAMGB = v / (1 << 30)
		}
		if name, ver := run("sw_vers", "-productName"), run("sw_vers", "-productVersion"); name != "" {
			h.OS = strings.TrimSpace(name + " " + ver)
		}
	case "linux":
		if v := procField("/proc/cpuinfo", "model name"); v != "" {
			h.CPU = v
		}
		if v := procField("/proc/meminfo", "MemTotal"); v != "" {
			if kb, err := strconv.ParseFloat(strings.TrimSuffix(v, " kB"), 64); err == nil {
				h.RAMGB = kb / (1 << 20)
			}
		}
		if v := osRelease(); v != "" {
			h.OS = v
		}
	}
	return h
}

// SourceInfo reads the source tree hash, the commit and the dirty flag of
// the git checkout in the current directory.
func SourceInfo() Source {
	c := run("git", "rev-parse", "HEAD")
	if c == "" {
		return Source{Commit: "unknown"}
	}
	tree, _ := SourceTree(".")
	return Source{SourceTree: tree, Commit: c, Dirty: run("git", "status", "--porcelain") != ""}
}

// run runs a command and returns its trimmed output, or "" on error.
func run(name string, args ...string) string {
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// procField returns the value of the first "key: value" line of a /proc
// file whose key is key.
func procField(path, key string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return parseField(data, key, ':')
}

// osRelease returns PRETTY_NAME from /etc/os-release.
func osRelease() string {
	data, err := os.ReadFile("/etc/os-release")
	if err != nil {
		return ""
	}
	return strings.Trim(parseField(data, "PRETTY_NAME", '='), `"`)
}

// parseField returns the trimmed value of the first line "key<sep>value".
func parseField(data []byte, key string, sep byte) string {
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), string(sep))
		if ok && strings.TrimSpace(k) == key {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
