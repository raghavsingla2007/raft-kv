package main

import (
	"bytes"
	"net"
	"strings"
	"testing"

	"github.com/raghavsingla2007/raft-kv/internal/raft"
	"github.com/raghavsingla2007/raft-kv/internal/server"
)

// startNode starts a one-node cluster in process and returns its
// -servers value.
func startNode(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n, err := server.StartNode(server.NodeConfig{ID: 1, Peers: map[raft.ID]string{1: lis.Addr().String()},
		Listener: lis, DataDir: t.TempDir(), Fsync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Stop() })
	return "1=" + n.Addr()
}

func cli(args []string, env string) (code int, stdout, stderr string) {
	var o, e bytes.Buffer
	code = run(args, env, &o, &e)
	return code, o.String(), e.String()
}

// TestCLI_PutGetDeleteStatus: the four commands against a running node,
// with the servers from -servers or from the environment.
func TestCLI_PutGetDeleteStatus(t *testing.T) {
	srv := startNode(t)
	steps := []struct {
		args []string
		env  string
		code int
		out  string
	}{
		{[]string{"-servers", srv, "put", "k", "hello world"}, "", 0, "OK\n"},
		{[]string{"get", "k"}, srv, 0, "hello world\n"},
		{[]string{"-servers", srv, "get", "missing"}, "", 0, "(not found)\n"},
		{[]string{"-servers", srv, "delete", "k"}, "", 0, "deleted\n"},
		{[]string{"-servers", srv, "delete", "k"}, "", 0, "(not found)\n"},
		{[]string{"-servers", srv, "get", "k"}, "", 0, "(not found)\n"},
		{[]string{"-servers", srv, "put", "r", "via readindex"}, "", 0, "OK\n"},
		{[]string{"-servers", srv, "-read-mode", "readindex", "get", "r"}, "", 0, "via readindex\n"},
		{[]string{"-servers", srv, "-read-mode", "readindex", "get", "missing"}, "", 0, "(not found)\n"},
	}
	for _, s := range steps {
		code, out, errOut := cli(s.args, s.env)
		if code != s.code || out != s.out {
			t.Fatalf("raftkv %v: exit %d, stdout %q, stderr %q; want %d %q", s.args, code, out, errOut, s.code, s.out)
		}
	}
	code, out, errOut := cli([]string{"-servers", srv, "status"}, "")
	if code != 0 {
		t.Fatalf("status: exit %d\n%s%s", code, out, errOut)
	}
	for _, want := range []string{"ROLE", "TERM", "LEADER", "COMMIT", "APPLIED", "Leader"} {
		if !strings.Contains(out, want) {
			t.Fatalf("status output lacks %q:\n%s", want, out)
		}
	}
}

// TestCLI_NoLeaderReachable: with no server up, an operation fails with a
// clear "no leader reachable" message, says that a write's outcome is
// unknown, and exits 1; status says no server is reachable.
func TestCLI_NoLeaderReachable(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := "1=" + lis.Addr().String()
	lis.Close()
	code, _, errOut := cli([]string{"-servers", srv, "-timeout", "300ms", "put", "k", "v"}, "")
	if code != 1 || !strings.Contains(errOut, "no leader reachable") || !strings.Contains(errOut, "outcome is unknown") {
		t.Fatalf("put: exit %d, stderr %q", code, errOut)
	}
	code, _, errOut = cli([]string{"-servers", srv, "-timeout", "300ms", "get", "k"}, "")
	if code != 1 || !strings.Contains(errOut, "no leader reachable") || strings.Contains(errOut, "outcome is unknown") {
		t.Fatalf("get: exit %d, stderr %q", code, errOut)
	}
	code, out, errOut := cli([]string{"-servers", srv, "-timeout", "300ms", "status"}, "")
	if code != 1 || !strings.Contains(out, "unreachable") || !strings.Contains(errOut, "no server reachable") {
		t.Fatalf("status: exit %d, stdout %q, stderr %q", code, out, errOut)
	}
}

// TestCLI_Usage: bad invocations exit 2 with a message.
func TestCLI_Usage(t *testing.T) {
	for _, args := range [][]string{{}, {"-servers", "1=a:1", "put", "k"}, {"-servers", "1=a:1", "frob"}, {"get", "k"}, {"-servers", "x", "get", "k"}, {"-servers", "1=a:1", "status", "9"}, {"-servers", "1=a:1", "-read-mode", "lease", "get", "k"}} {
		if code, _, errOut := cli(args, ""); code != 2 || errOut == "" {
			t.Fatalf("raftkv %v: exit %d, stderr %q; want 2 and a message", args, code, errOut)
		}
	}
}
