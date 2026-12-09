package bench

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// TestRecorder_ExactPercentiles: percentiles are exact nearest-rank values
// over every sample, never interpolated or bucketed.
func TestRecorder_ExactPercentiles(t *testing.T) {
	var r, a, b Recorder
	for i := 1000; i >= 1; i-- { // added out of order
		if i%2 == 0 {
			a.Add(time.Duration(i) * time.Microsecond)
		} else {
			b.Add(time.Duration(i) * time.Microsecond)
		}
	}
	r.Merge(&a)
	r.Merge(&b)
	st := r.Stats()
	want := LatencyStats{Count: 1000, Min: 1, Mean: 500.5, P50: 500, P90: 900, P99: 990, P999: 999, Max: 1000}
	if st != want {
		t.Fatalf("stats %+v, want %+v", st, want)
	}
	if (&Recorder{}).Stats() != (LatencyStats{}) {
		t.Fatal("empty recorder: want zero stats")
	}
	var one Recorder
	one.Add(7 * time.Millisecond)
	if s := one.Stats(); s.P50 != 7000 || s.P999 != 7000 || s.Max != 7000 {
		t.Fatalf("one sample: %+v", s)
	}
	if len(r.Samples()) != 1000 {
		t.Fatal("samples lost")
	}
}

func TestNearestRank(t *testing.T) {
	s := []int{10, 20, 30, 40}
	for _, tt := range []struct {
		p    float64
		want int
	}{{1, 10}, {25, 10}, {26, 20}, {50, 20}, {75, 30}, {99, 40}, {100, 40}} {
		if got := NearestRank(s, tt.p); got != tt.want {
			t.Fatalf("p%v = %d, want %d", tt.p, got, tt.want)
		}
	}
}

func TestNoiseParsers(t *testing.T) {
	if l1, l5, l15 := parseLoad("3.08 3.24 3.22"); l1 != 3.08 || l5 != 3.24 || l15 != 3.22 {
		t.Fatalf("load %v %v %v", l1, l5, l15)
	}
	if l1, _, _ := parseLoad("0.5 1"); l1 != -1 {
		t.Fatal("short load line accepted")
	}
	for _, tt := range []struct {
		in   string
		want float64
	}{
		{"total = 6144.00M  used = 5046.81M  free = 1097.19M  (encrypted)", 5046.81},
		{"total = 2.00G  used = 1.50G  free = 0.50G", 1536},
		{"total = 0.00M  used = 0.00M  free = 0.00M", 0},
		{"garbage", -1},
	} {
		if got := parseDarwinSwap(tt.in); got != tt.want {
			t.Fatalf("parseDarwinSwap(%q) = %v, want %v", tt.in, got, tt.want)
		}
	}
	vm := `Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                                     3905.
Pages active:                                  96457.
Pages inactive:                                87010.
Pages speculative:                              8766.
Pages purgeable:                                 100.
`
	free, avail := parseVMStat(vm)
	if want := (3905.0 + 8766) * 16384 / (1 << 20); free != want {
		t.Fatalf("free %v, want %v", free, want)
	}
	if want := (3905.0 + 8766 + 87010 + 100) * 16384 / (1 << 20); avail != want {
		t.Fatalf("available %v, want %v", avail, want)
	}
	if f, a := parseVMStat("nothing"); f != -1 || a != -1 {
		t.Fatal("vm_stat without page size accepted")
	}
	swap, mfree, mavail := parseMeminfo([]byte("MemTotal: 8000000 kB\nMemFree: 1048576 kB\nMemAvailable: 2097152 kB\nSwapTotal: 4194304 kB\nSwapFree: 3145728 kB\n"))
	if swap != 1024 || mfree != 1024 || mavail != 2048 {
		t.Fatalf("meminfo: swap %v free %v avail %v", swap, mfree, mavail)
	}
}

// TestVMProcesses: Docker and VM processes are found; Docker Desktop's
// permanent install helper and ordinary processes are not.
func TestVMProcesses(t *testing.T) {
	ps := strings.Join([]string{
		"/sbin/launchd",
		"/Library/PrivilegedHelperTools/com.docker.vmnetd",
		"/opt/homebrew/bin/limactl",
		"/opt/homebrew/bin/limactl",
		"/System/Library/Frameworks/Virtualization.framework/Versions/A/XPCServices/com.apple.Virtualization.VirtualMachine.xpc/Contents/MacOS/com.apple.Virtualization.VirtualMachine",
		"/Applications/Docker.app/Contents/MacOS/com.docker.backend",
		"/opt/homebrew/bin/docker",
		"/usr/bin/qemu-system-aarch64",
		"raftkv-server",
	}, "\n")
	got := vmProcesses(ps)
	want := []string{"com.apple.Virtualization.VirtualMachine", "com.docker.backend", "limactl", "qemu-system-aarch64"}
	if !slices.Equal(got, want) {
		t.Fatalf("vmProcesses = %v, want %v", got, want)
	}
}

// TestNoiseReasons: the preflight rule of CLAUDE.md (swap over 1 GB, a
// 1-minute load average over half the cores, Docker or a VM running), and
// an unreadable value is a reason too.
func TestNoiseReasons(t *testing.T) {
	quiet := Noise{Load1: 3.9, SwapUsedMB: 1000, VMProcesses: nil}
	if r := DefaultNoiseThresholds.Reasons(quiet, 8); r != nil {
		t.Fatalf("quiet host: %v", r)
	}
	tests := []struct {
		name string
		n    Noise
		want string
	}{
		{"swap", Noise{Load1: 1, SwapUsedMB: 1025}, "swap used 1025 MB > 1024 MB"},
		{"load", Noise{Load1: 4.01, SwapUsedMB: 0}, "1-minute load average 4.01 > 4.0 (half of 8 cores)"},
		{"vm", Noise{Load1: 1, SwapUsedMB: 0, VMProcesses: []string{"limactl"}}, "Docker or a VM is running: limactl"},
		{"unknown swap", Noise{Load1: 1, SwapUsedMB: -1}, "swap use unknown"},
		{"unknown load", Noise{Load1: -1, SwapUsedMB: 0}, "load average unknown"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := DefaultNoiseThresholds.Reasons(tt.n, 8)
			if len(r) != 1 || r[0] != tt.want {
				t.Fatalf("reasons %q, want [%q]", r, tt.want)
			}
		})
	}
}

// TestSummarize_MedianRep: the reported repetition is the one with the
// median throughput, and every repetition is kept.
func TestSummarize_MedianRep(t *testing.T) {
	reps := []RepResult{
		{Rep: 1, ThroughputOpsS: 300, Elections: 0, LatencyUs: LatencyStats{P50: 1}},
		{Rep: 2, ThroughputOpsS: 100, Elections: 1, LatencyUs: LatencyStats{P50: 2}, Errors: 4},
		{Rep: 3, ThroughputOpsS: 200, Elections: 0, LatencyUs: LatencyStats{P50: 3}, Retries: 5},
	}
	r := Summarize(reps)
	if r.MedianRep != 3 || r.MedianThroughput != 200 || r.LatencyUs.P50 != 3 || r.Retries != 5 || r.Errors != 0 {
		t.Fatalf("summary %+v, want rep 3", r)
	}
	if !slices.Equal(r.ThroughputOpsS, []float64{300, 100, 200}) || !slices.Equal(r.ElectionsDuringRun, []int{0, 1, 0}) || len(r.Reps) != 3 {
		t.Fatalf("summary %+v, want every rep in order", r)
	}
	if two := Summarize(reps[:2]); two.MedianRep != 2 {
		t.Fatalf("two reps: median rep %d, want the lower one (2)", two.MedianRep)
	}
}

func TestResultName(t *testing.T) {
	d := time.Date(2026, 12, 8, 23, 0, 0, 0, time.UTC)
	if got := ResultName(d, "write", 32, true); got != "2026-12-08-write-c32-fsyncon.json" {
		t.Fatal(got)
	}
	if got := ResultName(d, "read-log", 1, false); got != "2026-12-08-read-log-c1-fsyncoff.json" {
		t.Fatal(got)
	}
}

// TestReadNoise_ThisHost: the probes read something on this OS (or report
// -1, never garbage).
func TestReadNoise_ThisHost(t *testing.T) {
	n := ReadNoise()
	for name, v := range map[string]float64{"load1": n.Load1, "swap": n.SwapUsedMB, "free": n.FreeMemMB, "avail": n.AvailableMemMB} {
		if v < -1 {
			t.Fatalf("%s = %v", name, v)
		}
	}
	if rss := ProcessRSSMB(0x7fffffff); rss != -1 {
		t.Fatalf("RSS of a missing process = %v, want -1", rss)
	}
}

func TestDistribute(t *testing.T) {
	d := Distribute([]float64{5, 1, 4, 2, 3})
	if d != (Distribution{N: 5, Min: 1, Mean: 3, Median: 3, P90: 5, P99: 5, Max: 5}) {
		t.Fatalf("%+v", d)
	}
	if Distribute(nil) != (Distribution{}) {
		t.Fatal("empty: want zero")
	}
}
