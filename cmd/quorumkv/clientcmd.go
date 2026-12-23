package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/neelmawakar/quorumkv/internal/client"
)

// Exit codes of the client commands: 0 success, 3 key not found / compare
// failed (the answer is meaningful, not an error), 1 anything else.
const exitNo = exitError(3)

func runClient(cmd string, args []string, out, errw io.Writer) error {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(errw)
	servers := fs.String("servers", "", "comma-separated server addresses")
	timeout := fs.Duration("timeout", 10*time.Second, "give up after this long")
	absent := fs.Bool("absent", false, "cas: succeed only if the key does not exist (EXPECTED is then omitted)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *servers == "" {
		return fmt.Errorf("-servers is required")
	}
	want := map[string]int{"get": 1, "put": 2, "delete": 1, "cas": 3}[cmd]
	if cmd == "cas" && *absent {
		want = 2
	}
	rest := fs.Args()
	if len(rest) != want {
		return fmt.Errorf("%s takes %d argument(s) after the flags, got %d", cmd, want, len(rest))
	}
	c, err := client.New(strings.Split(*servers, ","), client.Options{})
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	switch cmd {
	case "get":
		v, ok, err := c.Get(ctx, rest[0])
		if err != nil {
			return err
		}
		if !ok {
			fmt.Fprintln(errw, "(not found)")
			return exitNo
		}
		fmt.Fprintf(out, "%s\n", v)
	case "put":
		if err := c.Put(ctx, rest[0], []byte(rest[1])); err != nil {
			return err
		}
		fmt.Fprintln(out, "OK")
	case "delete":
		existed, err := c.Delete(ctx, rest[0])
		if err != nil {
			return err
		}
		if !existed {
			fmt.Fprintln(errw, "(not found)")
			return exitNo
		}
		fmt.Fprintln(out, "OK")
	case "cas":
		var expect []byte
		next := rest[len(rest)-1]
		if !*absent {
			expect = []byte(rest[1])
		}
		swapped, cur, found, err := c.CAS(ctx, rest[0], expect, *absent, []byte(next))
		if err != nil {
			return err
		}
		if !swapped {
			if found {
				fmt.Fprintf(errw, "not swapped: the key holds %q\n", cur)
			} else {
				fmt.Fprintln(errw, "not swapped: the key does not exist")
			}
			return exitNo
		}
		fmt.Fprintln(out, "OK")
	}
	return nil
}
