package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/neelmawakar/quorumkv/internal/raft"
	"github.com/neelmawakar/quorumkv/internal/server"
)

// parsePeers reads "1=host:port,2=host:port".
func parsePeers(s string) (map[raft.ID]string, error) {
	peers := map[raft.ID]string{}
	for _, part := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		n, err := strconv.ParseUint(id, 10, 64)
		if !ok || err != nil || n == 0 || addr == "" {
			return nil, fmt.Errorf("bad peer %q, want ID=host:port with ID > 0", part)
		}
		if _, dup := peers[raft.ID(n)]; dup {
			return nil, fmt.Errorf("peer %d listed twice", n)
		}
		peers[raft.ID(n)] = addr
	}
	return peers, nil
}

func runServer(args []string) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	id := fs.Uint64("id", 0, "this server's id (must appear in -peers)")
	peers := fs.String("peers", "", "every server: 1=host:port,2=host:port,... (this server listens on its own address)")
	dir := fs.String("data", "", "directory for the write-ahead log")
	tick := fs.Duration("tick", 50*time.Millisecond, "length of one logical time unit; elections take 10-20 ticks")
	snap := fs.Int("snapshot-every", 1000, "applied entries between snapshots (negative disables)")
	drift := fs.Float64("clock-drift", 0, "enable lease reads, assuming clocks of any two servers differ in speed by at most this fraction (0.1 = 10%); 0 keeps every read at one heartbeat round")
	if err := fs.Parse(args); err != nil {
		return err
	}
	p, err := parsePeers(*peers)
	if err != nil {
		return err
	}
	if *id == 0 || *dir == "" {
		return fmt.Errorf("-id and -data are required")
	}
	logger := log.New(os.Stderr, fmt.Sprintf("[server %d] ", *id), log.Ltime|log.Lmicroseconds)
	s, err := server.Start(server.Config{ID: raft.ID(*id), Peers: p, Dir: *dir, Tick: *tick, SnapshotEvery: *snap, ClockDrift: *drift, Logf: logger.Printf})
	if err != nil {
		return err
	}
	logger.Printf("listening on %s, data in %s", s.Addr(), *dir)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	select {
	case got := <-sig:
		logger.Printf("%v: shutting down", got)
		return s.Close()
	case <-s.Done():
		err := s.Status().Err
		s.Close()
		if err == nil {
			return nil
		}
		return fmt.Errorf("stopped: %w", err)
	}
}
