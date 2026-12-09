package bench

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// ClusterSpec describes a localhost cluster of raftkv-server processes
// (docs/PLAN.md §8): one process per node, each with its WAL in its own
// directory under Dir (created if missing).
//
// No server outlives the process that started it: each runs in its own
// process group, and Stop and Kill signal the whole group; and each gets
// the read end of a pipe whose write end only this process holds
// (raftkv-server -parent-fd), so when this process dies for any reason,
// even SIGKILL or a panic in another goroutine, the pipe reaches EOF and
// every server shuts down by itself.
type ClusterSpec struct {
	// Bin is the raftkv-server binary.
	Bin string
	// Nodes is the cluster size (IDs 1..Nodes).
	Nodes int
	// Dir holds the nodes' data directories (n<ID>) and logs (n<ID>.log).
	Dir string
	// Server flags; zero values take the server's defaults.
	Fsync          bool
	TickMs         int
	ElectionTicks  int
	HeartbeatTicks int
	RequestTimeout time.Duration
	// SnapshotThreshold, if positive, is passed as -snapshot-threshold
	// (otherwise the server's default applies).
	SnapshotThreshold int
	// ExtraArgs are appended to every server's command line.
	ExtraArgs []string
}

// Cluster is a running localhost cluster. Its methods are safe for
// concurrent use.
type Cluster struct {
	spec  ClusterSpec
	ids   []int
	addrs map[int]string

	// parentR and parentW are the parent-death pipe: every server gets
	// parentR; parentW stays open until Stop.
	parentR, parentW *os.File

	mu    sync.Mutex
	procs map[int]*exec.Cmd
	done  map[int]chan struct{} // closed when the process has exited
}

// StartCluster picks a free localhost port per node and starts every
// node.
func StartCluster(spec ClusterSpec) (*Cluster, error) {
	if spec.Bin == "" || spec.Nodes < 1 || spec.Dir == "" {
		return nil, errors.New("bench: cluster needs Bin, Nodes >= 1 and Dir")
	}
	if err := os.MkdirAll(spec.Dir, 0o755); err != nil {
		return nil, err
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	c := &Cluster{spec: spec, addrs: map[int]string{}, procs: map[int]*exec.Cmd{}, done: map[int]chan struct{}{}, parentR: pr, parentW: pw}
	// Reserve every port first, then release them all just before the
	// servers start: a port is free again for at most a few milliseconds.
	var lis []net.Listener
	for id := 1; id <= spec.Nodes; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, l := range lis {
				l.Close()
			}
			pr.Close()
			pw.Close()
			return nil, err
		}
		lis = append(lis, l)
		c.ids = append(c.ids, id)
		c.addrs[id] = l.Addr().String()
	}
	for _, l := range lis {
		l.Close()
	}
	for _, id := range c.ids {
		if err := c.Start(id); err != nil {
			c.Stop()
			return nil, err
		}
	}
	return c, nil
}

// IDs returns the node IDs in order.
func (c *Cluster) IDs() []int { return slices.Clone(c.ids) }

// Addr returns node id's address.
func (c *Cluster) Addr(id int) string { return c.addrs[id] }

// Peers returns the -peers/-servers flag value: "1=host:port,...".
func (c *Cluster) Peers() string {
	parts := make([]string, len(c.ids))
	for i, id := range c.ids {
		parts[i] = fmt.Sprintf("%d=%s", id, c.addrs[id])
	}
	return strings.Join(parts, ",")
}

// Args returns node id's raftkv-server command line (without the binary).
func (c *Cluster) Args(id int) []string {
	s := c.spec
	args := []string{"-id", strconv.Itoa(id), "-peers", c.Peers(), "-data-dir", filepath.Join(s.Dir, fmt.Sprintf("n%d", id)),
		"-fsync=" + strconv.FormatBool(s.Fsync), "-parent-fd", "3"}
	if s.TickMs > 0 {
		args = append(args, "-tick-ms", strconv.Itoa(s.TickMs))
	}
	if s.ElectionTicks > 0 {
		args = append(args, "-election-ticks", strconv.Itoa(s.ElectionTicks))
	}
	if s.HeartbeatTicks > 0 {
		args = append(args, "-heartbeat-ticks", strconv.Itoa(s.HeartbeatTicks))
	}
	if s.RequestTimeout > 0 {
		args = append(args, "-request-timeout", s.RequestTimeout.String())
	}
	if s.SnapshotThreshold > 0 {
		args = append(args, "-snapshot-threshold", strconv.Itoa(s.SnapshotThreshold))
	}
	return append(args, s.ExtraArgs...)
}

// Start starts node id's process (again, after Kill), appending its
// output to its log file.
func (c *Cluster) Start(id int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, running := c.procs[id]; running {
		return fmt.Errorf("bench: node %d is running", id)
	}
	logf, err := os.OpenFile(filepath.Join(c.spec.Dir, fmt.Sprintf("n%d.log", id)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if c.parentR == nil {
		logf.Close()
		return errors.New("bench: cluster stopped")
	}
	cmd := exec.Command(c.spec.Bin, c.Args(id)...)
	cmd.Stdout, cmd.Stderr = logf, logf
	// fd 3 in the child: the parent-death pipe (-parent-fd 3).
	cmd.ExtraFiles = []*os.File{c.parentR}
	// Its own process group, so that signals reach anything it starts and
	// a terminal's ^C reaches only this process, which stops the cluster.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		logf.Close()
		return fmt.Errorf("bench: start node %d: %w", id, err)
	}
	done := make(chan struct{})
	go func() {
		cmd.Wait()
		logf.Close()
		close(done)
	}()
	c.procs[id], c.done[id] = cmd, done
	return nil
}

// PID returns node id's process ID, or 0 if it is not running.
func (c *Cluster) PID(id int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p, ok := c.procs[id]; ok {
		return p.Process.Pid
	}
	return 0
}

// PIDs returns the process ID of every running node, by node ID.
func (c *Cluster) PIDs() map[string]int {
	out := map[string]int{}
	for _, id := range c.ids {
		if pid := c.PID(id); pid != 0 {
			out[strconv.Itoa(id)] = pid
		}
	}
	return out
}

// Kill sends SIGKILL to node id (a crash: nothing is flushed) and waits
// for the process to exit.
func (c *Cluster) Kill(id int) error { return c.signal(id, syscall.SIGKILL, 0) }

// Stop shuts every running node down with SIGTERM (graceful), killing any
// that has not exited after 10 s, and closes the parent-death pipe. It is
// idempotent; tests call it from t.Cleanup.
func (c *Cluster) Stop() {
	var wg sync.WaitGroup
	for _, id := range c.ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.signal(id, syscall.SIGTERM, 10*time.Second)
		}()
	}
	wg.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.parentW != nil {
		c.parentW.Close()
		c.parentR.Close()
		c.parentW, c.parentR = nil, nil
	}
}

// signal sends sig to node id and waits for it to exit; after grace (if
// positive) it sends SIGKILL.
func (c *Cluster) signal(id int, sig syscall.Signal, grace time.Duration) error {
	c.mu.Lock()
	p, ok := c.procs[id]
	done := c.done[id]
	c.mu.Unlock()
	if !ok {
		return fmt.Errorf("bench: node %d is not running", id)
	}
	// The whole process group (the server's pid is its group's ID).
	if err := syscall.Kill(-p.Process.Pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	if grace > 0 {
		select {
		case <-done:
		case <-time.After(grace):
			syscall.Kill(-p.Process.Pid, syscall.SIGKILL)
		}
	}
	<-done
	c.mu.Lock()
	delete(c.procs, id)
	delete(c.done, id)
	c.mu.Unlock()
	return nil
}
