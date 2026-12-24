// Command quorumkv runs a server, a local test cluster, or a one-shot client.
//
//	quorumkv server  -id 1 -peers 1=:7001,2=:7002,3=:7003 -data /tmp/n1
//	quorumkv cluster -n 3 -dir /tmp/qkv            (kill and restart servers from stdin)
//	quorumkv bench                                 (throughput, latency and failover of a real local cluster)
//	quorumkv replay -seed 7 -out run.html          (browser timeline of a simulated run)
//	quorumkv put|get|delete|cas -servers :7001,:7002,:7003 key [value]
package main

import (
	"fmt"
	"os"
)

const usage = `usage:
  quorumkv server  -id N -peers 1=addr,2=addr,... -data DIR [flags]
  quorumkv cluster [-n 3] [-base-port 7001] [-dir DIR]
  quorumkv bench   [-n 3] [-duration 5s] [-clients 1,4,16,64] [-failovers 5]
  quorumkv replay  [-seed N] [-bug NAME] [-out run.html]
  quorumkv get     -servers a,b,c KEY
  quorumkv put     -servers a,b,c KEY VALUE
  quorumkv delete  -servers a,b,c KEY
  quorumkv cas     -servers a,b,c [-absent] KEY EXPECTED NEW
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch cmd, args := os.Args[1], os.Args[2:]; cmd {
	case "server":
		err = runServer(args)
	case "cluster":
		err = runCluster(args, os.Stdin, os.Stdout)
	case "bench":
		err = runBench(args, os.Stdout)
	case "replay":
		err = runReplay(args, os.Stdout)
	case "get", "put", "delete", "cas":
		err = runClient(cmd, args, os.Stdout, os.Stderr)
	case "help", "-h", "--help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprintf(os.Stderr, "quorumkv: unknown command %q\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil {
		if e, ok := err.(exitError); ok {
			os.Exit(int(e))
		}
		fmt.Fprintln(os.Stderr, "quorumkv:", err)
		os.Exit(1)
	}
}

// exitError asks main to exit with a code without printing anything more.
type exitError int

func (e exitError) Error() string { return fmt.Sprintf("exit status %d", int(e)) }
