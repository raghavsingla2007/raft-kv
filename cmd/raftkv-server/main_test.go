package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/client"
	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
	"github.com/raghavsingla2007/raft-kv/internal/raft"
)

// serverEnv makes the test binary run as raftkv-server (see TestMain).
const serverEnv = "RAFTKV_SERVER_TEST_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(serverEnv) == "1" {
		os.Exit(run(os.Args[1:], os.Stderr))
	}
	os.Exit(m.Run())
}

func TestParseFlags(t *testing.T) {
	good := []string{"-id", "2", "-peers", "1=a:1,2=b:2,3=c:3", "-data-dir", "/x"}
	o, err := parseFlags(good, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if o.id != 2 || len(o.peers) != 3 || o.peers[raft.ID(2)] != "b:2" || !o.fsync || o.electionTicks != 15 || o.heartbeatTicks != 1 || o.tickMs != 10 || o.readMode != "log" {
		t.Fatalf("parsed %+v", o)
	}
	bad := [][]string{
		{"-peers", "1=a:1", "-data-dir", "/x"},                   // no id
		{"-id", "4", "-peers", "1=a:1,2=b:2", "-data-dir", "/x"}, // id not in peers
		{"-id", "1", "-peers", "1=a:1", "-data-dir", ""},         // no data dir
		{"-id", "1", "-peers", "1=a:1,1=b:2", "-data-dir", "/x"}, // duplicate
		{"-id", "1", "-peers", "x=a:1", "-data-dir", "/x"},       // bad id
		{"-id", "1", "-peers", "1=", "-data-dir", "/x"},          // no address
		{"-id", "1", "-peers", "1=a:1", "-data-dir", "/x", "-election-ticks", "1"},
		{"-id", "1", "-peers", "1=a:1", "-data-dir", "/x", "-tick-ms", "0"},
		{"-id", "1", "-peers", "1=a:1", "-data-dir", "/x", "extra"},
		{"-id", "1", "-peers", "1=a:1", "-data-dir", "/x", "-read-mode", "lease"},
	}
	for _, args := range bad {
		if _, err := parseFlags(args, &bytes.Buffer{}); err == nil {
			t.Fatalf("parseFlags(%v) accepted", args)
		}
	}
}

// TestFsyncFlagHelpSaysUnsafe: the help text of -fsync labels false as
// UNSAFE (docs/PLAN.md §4.6).
func TestFsyncFlagHelpSaysUnsafe(t *testing.T) {
	var out bytes.Buffer
	_, _ = parseFlags([]string{"-h"}, &out)
	if !strings.Contains(out.String(), "UNSAFE") {
		t.Fatalf("help does not say UNSAFE:\n%s", out.String())
	}
}

// TestServer_SingleNodeServesAndShutsDownOnSIGTERM runs the binary (the
// test binary as raftkv-server) as a one-node cluster: it serves a write
// and a read and its Status RPC, then exits 0 on SIGTERM; restarted on the
// same data directory it still has the data.
func TestServer_SingleNodeServesAndShutsDownOnSIGTERM(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	lis.Close()
	dir := t.TempDir()
	start := func() (*exec.Cmd, *bytes.Buffer) {
		cmd := exec.Command(os.Args[0], "-id", "1", "-peers", "1="+addr, "-data-dir", dir)
		cmd.Env = append(os.Environ(), serverEnv+"=1")
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		// Whatever happens to the test, the server does not outlive it.
		t.Cleanup(func() { cmd.Process.Kill() })
		return cmd, &stderr
	}
	stop := func(cmd *exec.Cmd, stderr *bytes.Buffer) {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("exit after SIGTERM: %v\n%s", err, stderr)
			}
		case <-time.After(20 * time.Second):
			cmd.Process.Kill()
			t.Fatalf("no exit within 20 s of SIGTERM\n%s", stderr)
		}
		if !strings.Contains(stderr.String(), "stopped") {
			t.Fatalf("no graceful stop in the log:\n%s", stderr)
		}
	}
	c, err := client.New(client.Config{Servers: map[clientsm.ServerID]string{1: addr}, OpTimeout: 20 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()

	cmd, stderr := start()
	if err := c.Put(ctx, "k", []byte("v")); err != nil {
		cmd.Process.Kill()
		t.Fatalf("Put: %v\n%s", err, stderr)
	}
	st, err := c.Status(ctx, 1)
	if err != nil || st.GetRole() != "Leader" || st.GetCommit() == 0 || st.GetApplied() == 0 {
		cmd.Process.Kill()
		t.Fatalf("Status = %v, %v", st, err)
	}
	stop(cmd, stderr)

	cmd, stderr = start()
	v, found, err := c.Get(ctx, "k")
	if err != nil || !found || string(v) != "v" {
		cmd.Process.Kill()
		t.Fatalf("Get after restart = %q %v %v\n%s", v, found, err, stderr)
	}
	stop(cmd, stderr)
}

// TestServer_ExitsWhenItsParentDies: with -parent-fd, the server shuts
// down by itself (exit status 1, after a graceful stop) as soon as the
// pipe's write end, held only by its parent, is closed: it never outlives
// a test or benchmark process that dies without stopping it.
func TestServer_ExitsWhenItsParentDies(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	lis.Close()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-id", "1", "-peers", "1="+addr, "-data-dir", t.TempDir(), "-parent-fd", "3")
	cmd.Env = append(os.Environ(), serverEnv+"=1")
	cmd.ExtraFiles = []*os.File{pr}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill() })
	pr.Close()
	c, err := client.New(client.Config{Servers: map[clientsm.ServerID]string{1: addr}, OpTimeout: 20 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v\n%s", err, &stderr)
	}
	pw.Close() // as if the parent died
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 1 {
			t.Fatalf("exit %v, want status 1\n%s", err, &stderr)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("still running 20 s after its parent pipe closed\n%s", &stderr)
	}
	if !strings.Contains(stderr.String(), "parent process exited") {
		t.Fatalf("log:\n%s", &stderr)
	}
}
