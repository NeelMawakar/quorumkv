package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/neelmawakar/quorumkv/internal/raft"
)

// serverExe is the binary the cluster command starts servers from; empty
// means this one. Tests point it at a freshly built binary.
var serverExe string

// runCluster starts n server processes on localhost and then reads commands
// from in, so that a person (or a script) can kill and restart servers while
// clients keep working:
//
//	kill N   send SIGKILL, as a crash would
//	stop N   send SIGTERM, a clean shutdown
//	start N  start server N again from its data directory
//	list     show which servers are running
//	quit     stop everything
func runCluster(args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("cluster", flag.ContinueOnError)
	n := fs.Int("n", 3, "number of servers")
	base := fs.Int("base-port", 7001, "server i listens on 127.0.0.1:base-port+i-1")
	dir := fs.String("dir", "", "data directory (default: a new temporary one, removed on quit)")
	tick := fs.Duration("tick", 50*time.Millisecond, "logical tick passed to the servers")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *n < 1 || *n > 9 {
		return fmt.Errorf("-n must be between 1 and 9")
	}
	exe := serverExe
	var err error
	if exe == "" {
		if exe, err = os.Executable(); err != nil {
			return err
		}
	}
	root := *dir
	if root == "" {
		if root, err = os.MkdirTemp("", "quorumkv-cluster-"); err != nil {
			return err
		}
		defer os.RemoveAll(root)
	}
	peers := map[raft.ID]string{}
	var spec, addrs []string
	for i := 1; i <= *n; i++ {
		a := fmt.Sprintf("127.0.0.1:%d", *base+i-1)
		peers[raft.ID(i)] = a
		spec = append(spec, fmt.Sprintf("%d=%s", i, a))
		addrs = append(addrs, a)
	}
	sup := &supervisor{exe: exe, root: root, peers: strings.Join(spec, ","), tick: *tick, procs: map[int]*exec.Cmd{}, out: out}
	defer sup.stopAll()
	for i := 1; i <= *n; i++ {
		if err := sup.start(i); err != nil {
			return err
		}
	}
	fmt.Fprintf(out, "cluster of %d running; clients use: -servers %s\ncommands: kill N | stop N | start N | list | quit\n", *n, strings.Join(addrs, ","))
	sc := bufio.NewScanner(in)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		if f[0] == "quit" {
			return nil
		}
		if err := sup.command(f); err != nil {
			fmt.Fprintln(out, "error:", err)
		}
	}
	return sc.Err()
}

type supervisor struct {
	exe, root, peers string
	tick             time.Duration
	out              io.Writer

	mu    sync.Mutex
	procs map[int]*exec.Cmd // running servers
}

func (s *supervisor) start(i int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.procs[i] != nil {
		return fmt.Errorf("server %d is already running", i)
	}
	cmd := exec.Command(s.exe, "server", "-id", fmt.Sprint(i), "-peers", s.peers,
		"-data", filepath.Join(s.root, fmt.Sprintf("n%d", i)), "-tick", s.tick.String())
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	s.procs[i] = cmd
	go func() { // reap it, and forget it once it is gone
		cmd.Wait()
		s.mu.Lock()
		if s.procs[i] == cmd {
			delete(s.procs, i)
		}
		s.mu.Unlock()
	}()
	fmt.Fprintf(s.out, "server %d started (pid %d)\n", i, cmd.Process.Pid)
	return nil
}

func (s *supervisor) signal(i int, sig syscall.Signal) error {
	s.mu.Lock()
	cmd := s.procs[i]
	s.mu.Unlock()
	if cmd == nil {
		return fmt.Errorf("server %d is not running", i)
	}
	if err := cmd.Process.Signal(sig); err != nil {
		return err
	}
	// Wait until it is really gone, so that "start" right after cannot race the old process.
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		s.mu.Lock()
		gone := s.procs[i] != cmd
		s.mu.Unlock()
		if gone {
			fmt.Fprintf(s.out, "server %d stopped\n", i)
			return nil
		}
	}
	return fmt.Errorf("server %d did not exit", i)
}

func (s *supervisor) command(f []string) error {
	if f[0] == "list" {
		s.mu.Lock()
		defer s.mu.Unlock()
		for i := 1; ; i++ {
			if i > len(strings.Split(s.peers, ",")) {
				return nil
			}
			state := "down"
			if c := s.procs[i]; c != nil {
				state = fmt.Sprintf("running (pid %d)", c.Process.Pid)
			}
			fmt.Fprintf(s.out, "server %d: %s\n", i, state)
		}
	}
	if len(f) != 2 {
		return fmt.Errorf("want: kill N | stop N | start N | list | quit")
	}
	var i int
	if _, err := fmt.Sscanf(f[1], "%d", &i); err != nil || i < 1 || i > len(strings.Split(s.peers, ",")) {
		return fmt.Errorf("no such server %q", f[1])
	}
	switch f[0] {
	case "kill":
		return s.signal(i, syscall.SIGKILL)
	case "stop":
		return s.signal(i, syscall.SIGTERM)
	case "start":
		return s.start(i)
	}
	return fmt.Errorf("unknown command %q", f[0])
}

func (s *supervisor) stopAll() {
	s.mu.Lock()
	var running []int
	for i := range s.procs {
		running = append(running, i)
	}
	s.mu.Unlock()
	for _, i := range running {
		s.signal(i, syscall.SIGTERM)
	}
}
