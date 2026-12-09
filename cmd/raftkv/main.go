// Command raftkv is the command-line client of a raft-kv cluster.
//
//	raftkv -servers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 put KEY VALUE
//	raftkv get KEY
//	raftkv delete KEY
//	raftkv status          # every server: role, term, leader, commit, applied
//
// The server list comes from -servers or the RAFTKV_SERVERS environment
// variable. Operations go through internal/client, which drives the pure
// client state machine (retries, leader redirects, backoff, deadline). If
// no leader answers before the deadline, the outcome is unknown and the
// command says so and exits with status 1.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/raghavsingla2007/raft-kv/internal/client"
	"github.com/raghavsingla2007/raft-kv/internal/client/clientsm"
)

func main() {
	os.Exit(run(os.Args[1:], os.Getenv("RAFTKV_SERVERS"), os.Stdout, os.Stderr))
}

const usage = `usage: raftkv [-servers ID=host:port,...] [-timeout D] [-read-mode log|readindex] COMMAND
commands:
  put KEY VALUE   set KEY to VALUE
  get KEY         print KEY's value, or (not found)
  delete KEY      delete KEY (prints whether it existed)
  status [ID]     print every server's (or one server's) role, term, leader, commit and applied index
`

func run(args []string, envServers string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("raftkv", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, usage); fs.PrintDefaults() }
	servers := fs.String("servers", envServers, "every server: `ID=host:port,...` (default $RAFTKV_SERVERS)")
	timeout := fs.Duration("timeout", 10*time.Second, "overall deadline of an operation; when it expires the outcome is unknown")
	readMode := fs.String("read-mode", "log", "how get reads: log (through the Raft log) or readindex (ReadIndex, no log write)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() == 0 {
		fs.Usage()
		return 2
	}
	peers, err := parseServers(*servers)
	if err != nil {
		fmt.Fprintln(stderr, "raftkv:", err)
		return 2
	}
	if *readMode != "log" && *readMode != "readindex" {
		fmt.Fprintf(stderr, "raftkv: -read-mode must be log or readindex, not %q\n", *readMode)
		return 2
	}
	c, err := client.New(client.Config{Servers: peers, OpTimeout: *timeout, ReadIndex: *readMode == "readindex"})
	if err != nil {
		fmt.Fprintln(stderr, "raftkv:", err)
		return 1
	}
	defer c.Close()
	ctx := context.Background()
	cmd, rest := fs.Arg(0), fs.Args()[1:]
	want := map[string]int{"put": 2, "get": 1, "delete": 1}
	if n, ok := want[cmd]; ok && len(rest) != n {
		fmt.Fprintf(stderr, "raftkv: %s takes %d argument(s)\n%s", cmd, n, usage)
		return 2
	}
	switch cmd {
	case "put":
		if err := c.Put(ctx, rest[0], []byte(rest[1])); err != nil {
			return fail(stderr, err)
		}
		fmt.Fprintln(stdout, "OK")
	case "get":
		v, found, err := c.Get(ctx, rest[0])
		if err != nil {
			return fail(stderr, err)
		}
		if !found {
			fmt.Fprintln(stdout, "(not found)")
			return 0
		}
		fmt.Fprintln(stdout, string(v))
	case "delete":
		existed, err := c.Delete(ctx, rest[0])
		if err != nil {
			return fail(stderr, err)
		}
		if existed {
			fmt.Fprintln(stdout, "deleted")
		} else {
			fmt.Fprintln(stdout, "(not found)")
		}
	case "status":
		return status(ctx, c, peers, rest, *timeout, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "raftkv: unknown command %q\n%s", cmd, usage)
		return 2
	}
	return 0
}

// fail prints an operation error; an unknown outcome is spelled out.
func fail(stderr io.Writer, err error) int {
	var ue *client.UnknownError
	if errors.As(err, &ue) {
		fmt.Fprintf(stderr, "raftkv: no leader reachable: %v %q got no answer from a leader within the deadline (%d attempts: %d unreachable, %d answered not leader)\n",
			ue.Op.Kind, ue.Op.Key, ue.Attempts, ue.Unreachable, ue.NotLeader)
		if ue.LastErr != nil {
			fmt.Fprintf(stderr, "raftkv: last error: %v\n", ue.LastErr)
		}
		if ue.Op.Kind != clientsm.Get {
			fmt.Fprintln(stderr, "raftkv: the outcome is unknown: the write may or may not have been applied, and may still be")
		}
		return 1
	}
	fmt.Fprintln(stderr, "raftkv:", err)
	return 1
}

// status prints each server's state; it fails if no server answers or
// none is the leader.
func status(ctx context.Context, c *client.Client, peers map[clientsm.ServerID]string, args []string, timeout time.Duration, stdout, stderr io.Writer) int {
	ids := make([]clientsm.ServerID, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	if len(args) > 1 {
		fmt.Fprint(stderr, "raftkv: status takes at most one server ID\n", usage)
		return 2
	}
	if len(args) == 1 {
		id, err := strconv.ParseUint(args[0], 10, 64)
		if _, ok := peers[clientsm.ServerID(id)]; err != nil || !ok {
			fmt.Fprintf(stderr, "raftkv: unknown server %q\n", args[0])
			return 2
		}
		ids = []clientsm.ServerID{clientsm.ServerID(id)}
	}
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tADDRESS\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tLAST INDEX")
	answered, leaders := 0, 0
	for _, id := range ids {
		cctx, cancel := context.WithTimeout(ctx, min(timeout, 2*time.Second))
		st, err := c.Status(cctx, id)
		cancel()
		if err != nil {
			fmt.Fprintf(tw, "%d\t%s\tunreachable: %s\n", id, peers[id], shortErr(err))
			continue
		}
		answered++
		if st.GetRole() == "Leader" {
			leaders++
		}
		lead := "none"
		if st.GetLeader() != 0 {
			lead = strconv.FormatUint(st.GetLeader(), 10)
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%d\t%s\t%d\t%d\t%d\n", id, peers[id], st.GetRole(), st.GetTerm(), lead, st.GetCommit(), st.GetApplied(), st.GetLastIndex())
	}
	tw.Flush()
	switch {
	case answered == 0:
		fmt.Fprintln(stderr, "raftkv: no server reachable")
		return 1
	case leaders == 0 && len(ids) > 1:
		fmt.Fprintln(stderr, "raftkv: no leader among the reachable servers (an election may be in progress, or there is no quorum)")
		return 1
	}
	return 0
}

func shortErr(err error) string {
	s := err.Error()
	if i := strings.Index(s, "desc = "); i >= 0 {
		s = s[i+len("desc = "):]
	}
	return s
}

// parseServers parses "1=host:port,2=host:port".
func parseServers(s string) (map[clientsm.ServerID]string, error) {
	if s == "" {
		return nil, errors.New("no servers: give -servers ID=host:port,... or set RAFTKV_SERVERS")
	}
	out := map[clientsm.ServerID]string{}
	for _, part := range strings.Split(s, ",") {
		k, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		id, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil || id == 0 || addr == "" {
			return nil, fmt.Errorf("bad server %q: want ID=host:port with ID > 0", part)
		}
		if _, dup := out[clientsm.ServerID(id)]; dup {
			return nil, fmt.Errorf("duplicate server ID %d", id)
		}
		out[clientsm.ServerID(id)] = addr
	}
	return out, nil
}
