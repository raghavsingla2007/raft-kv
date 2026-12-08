package bench

import (
	"runtime"
	"testing"
)

func TestParseField(t *testing.T) {
	tests := []struct {
		name, data, key string
		sep             byte
		want            string
	}{
		{"cpuinfo", "processor\t: 0\nmodel name\t: AMD EPYC 7763\nmodel name\t: other\n", "model name", ':', "AMD EPYC 7763"},
		{"meminfo", "MemTotal:       16384256 kB\nMemFree: 1 kB\n", "MemTotal", ':', "16384256 kB"},
		{"os-release", "NAME=\"Ubuntu\"\nPRETTY_NAME=\"Ubuntu 24.04 LTS\"\n", "PRETTY_NAME", '=', `"Ubuntu 24.04 LTS"`},
		{"missing", "a: b\n", "c", ':', ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := parseField([]byte(tt.data), tt.key, tt.sep); got != tt.want {
				t.Fatalf("parseField = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSource_Short(t *testing.T) {
	tests := []struct {
		s    Source
		want string
	}{
		{Source{Commit: "9c98020abcdef0123"}, "9c98020"},
		{Source{Commit: "9c98020abcdef0123", Dirty: true}, "9c98020+dirty"},
		{Source{Commit: "unknown"}, "unknown"},
	}
	for _, tt := range tests {
		if got := tt.s.Short(); got != tt.want {
			t.Fatalf("Short(%+v) = %q, want %q", tt.s, got, tt.want)
		}
	}
}

func TestHostInfo_HasGoVersionAndCores(t *testing.T) {
	h := HostInfo()
	if h.Go != runtime.Version() || h.Cores != runtime.NumCPU() || h.OS == "" {
		t.Fatalf("HostInfo = %+v", h)
	}
}
