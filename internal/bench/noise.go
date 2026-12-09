package bench

import (
	"bufio"
	"fmt"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
)

// Noise is what the host was doing besides the benchmark at one moment
// (docs/PLAN.md §8): numbers measured on a busy laptop are not comparable
// with numbers measured on a quiet one. Fields that cannot be read on this
// OS are -1 (numbers) or empty.
type Noise struct {
	// Load1, Load5 and Load15 are the load averages.
	Load1  float64 `json:"load1"`
	Load5  float64 `json:"load5"`
	Load15 float64 `json:"load15"`
	// SwapUsedMB is the swap in use.
	SwapUsedMB float64 `json:"swap_used_mb"`
	// FreeMemMB is free memory: free plus speculative pages on macOS,
	// MemFree on Linux; AvailableMemMB adds what the OS can reclaim
	// without swapping (inactive and purgeable pages on macOS,
	// MemAvailable on Linux).
	FreeMemMB      float64 `json:"free_mem_mb"`
	AvailableMemMB float64 `json:"available_mem_mb"`
	// VMProcesses lists the running processes that belong to Docker or a
	// virtual machine (Docker Desktop, colima/lima, QEMU, Apple's
	// Virtualization framework, VirtualBox, VMware, Parallels, UTM).
	VMProcesses []string `json:"vm_processes"`
}

// NoiseThresholds are the preflight limits of a quiet host (CLAUDE.md,
// docs/PLAN.md §8): beyond any of them a result is marked noisy.
type NoiseThresholds struct {
	// SwapMB is the most swap in use.
	SwapMB float64
	// LoadPerCore is the largest 1-minute load average per core.
	LoadPerCore float64
}

// DefaultNoiseThresholds: swap over 1 GB, a 1-minute load average over
// half the core count, or Docker or a VM running make a result noisy.
var DefaultNoiseThresholds = NoiseThresholds{SwapMB: 1024, LoadPerCore: 0.5}

// Reasons returns why a host in state n with the given number of cores is
// too noisy for headline numbers, or nil if it is quiet. Unreadable
// values (-1) are reasons too: a result is quiet only if every check
// could be made.
func (t NoiseThresholds) Reasons(n Noise, cores int) []string {
	var out []string
	switch {
	case n.SwapUsedMB < 0:
		out = append(out, "swap use unknown")
	case n.SwapUsedMB > t.SwapMB:
		out = append(out, fmt.Sprintf("swap used %.0f MB > %.0f MB", n.SwapUsedMB, t.SwapMB))
	}
	switch limit := t.LoadPerCore * float64(cores); {
	case n.Load1 < 0:
		out = append(out, "load average unknown")
	case n.Load1 > limit:
		out = append(out, fmt.Sprintf("1-minute load average %.2f > %.1f (half of %d cores)", n.Load1, limit, cores))
	}
	if len(n.VMProcesses) > 0 {
		out = append(out, "Docker or a VM is running: "+strings.Join(n.VMProcesses, ", "))
	}
	return out
}

// ReadNoise reads the host's current noise.
func ReadNoise() Noise {
	n := Noise{Load1: -1, Load5: -1, Load15: -1, SwapUsedMB: -1, FreeMemMB: -1, AvailableMemMB: -1}
	switch runtime.GOOS {
	case "darwin":
		n.Load1, n.Load5, n.Load15 = parseLoad(strings.Trim(run("sysctl", "-n", "vm.loadavg"), "{} "))
		n.SwapUsedMB = parseDarwinSwap(run("sysctl", "-n", "vm.swapusage"))
		n.FreeMemMB, n.AvailableMemMB = parseVMStat(run("vm_stat"))
	case "linux":
		if b, err := os.ReadFile("/proc/loadavg"); err == nil {
			n.Load1, n.Load5, n.Load15 = parseLoad(string(b))
		}
		if b, err := os.ReadFile("/proc/meminfo"); err == nil {
			n.SwapUsedMB, n.FreeMemMB, n.AvailableMemMB = parseMeminfo(b)
		}
	}
	n.VMProcesses = vmProcesses(run("ps", "-axo", "comm="))
	return n
}

// parseLoad parses the first three fields of "0.52 0.58 0.59 ...".
func parseLoad(s string) (l1, l5, l15 float64) {
	f := strings.Fields(s)
	if len(f) < 3 {
		return -1, -1, -1
	}
	vals := [3]float64{-1, -1, -1}
	for i := range vals {
		if v, err := strconv.ParseFloat(f[i], 64); err == nil {
			vals[i] = v
		}
	}
	return vals[0], vals[1], vals[2]
}

var swapUsed = regexp.MustCompile(`used = ([0-9.]+)([KMG])`)

// parseDarwinSwap parses `sysctl vm.swapusage`:
// "total = 6144.00M  used = 5046.81M  free = 1097.19M  (encrypted)".
func parseDarwinSwap(s string) float64 {
	m := swapUsed.FindStringSubmatch(s)
	if m == nil {
		return -1
	}
	v, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return -1
	}
	switch m[2] {
	case "K":
		v /= 1024
	case "G":
		v *= 1024
	}
	return v
}

var pageSize = regexp.MustCompile(`page size of ([0-9]+) bytes`)

// parseVMStat parses macOS `vm_stat` into free (free + speculative) and
// available (free + speculative + inactive + purgeable) megabytes.
func parseVMStat(s string) (free, avail float64) {
	m := pageSize.FindStringSubmatch(s)
	if m == nil {
		return -1, -1
	}
	ps, _ := strconv.ParseFloat(m[1], 64)
	pages := map[string]float64{}
	sc := bufio.NewScanner(strings.NewReader(s))
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if !ok {
			continue
		}
		if n, err := strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(v), "."), 64); err == nil {
			pages[strings.TrimSpace(k)] = n
		}
	}
	mb := func(keys ...string) float64 {
		var t float64
		for _, k := range keys {
			t += pages[k]
		}
		return t * ps / (1 << 20)
	}
	return mb("Pages free", "Pages speculative"), mb("Pages free", "Pages speculative", "Pages inactive", "Pages purgeable")
}

// parseMeminfo parses /proc/meminfo into swap used, MemFree and
// MemAvailable, in megabytes.
func parseMeminfo(b []byte) (swap, free, avail float64) {
	kb := func(key string) float64 {
		v := parseField(b, key, ':')
		n, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(v, "kB")), 64)
		if err != nil {
			return -1
		}
		return n / 1024
	}
	swap = -1
	if t, f := kb("SwapTotal"), kb("SwapFree"); t >= 0 && f >= 0 {
		swap = t - f
	}
	return swap, kb("MemFree"), kb("MemAvailable")
}

// vmPatterns match the command names of Docker and virtual machine
// processes (matched case-insensitively against the executable path).
var vmPatterns = []string{
	"com.docker", "docker desktop", "dockerd", "colima", "limactl", "qemu-system",
	"com.apple.virtualization.virtualmachine", "vboxheadless", "virtualboxvm", "vmware-vmx",
	"prl_vm_app", "utm.app",
}

// vmIgnored are Docker processes that run while Docker is stopped:
// Docker Desktop's privileged network helper is a launchd daemon that
// stays up once Docker Desktop is installed.
var vmIgnored = []string{"com.docker.vmnetd"}

// vmProcesses returns the sorted, de-duplicated base names of the
// processes in a `ps -axo comm=` listing that belong to Docker or a VM.
func vmProcesses(ps string) []string {
	var out []string
	for _, line := range strings.Split(ps, "\n") {
		l := strings.ToLower(strings.TrimSpace(line))
		if l == "" || slices.ContainsFunc(vmIgnored, func(ig string) bool { return strings.HasSuffix(l, ig) }) {
			continue
		}
		for _, p := range vmPatterns {
			if strings.Contains(l, p) {
				name := strings.TrimSpace(line)
				if i := strings.LastIndex(name, "/"); i >= 0 {
					name = name[i+1:]
				}
				out = append(out, name)
				break
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// ProcessRSSMB returns the resident set size of process pid in megabytes,
// or -1 if it cannot be read.
func ProcessRSSMB(pid int) float64 {
	v, err := strconv.ParseFloat(run("ps", "-o", "rss=", "-p", strconv.Itoa(pid)), 64)
	if err != nil {
		return -1
	}
	return v / 1024
}
