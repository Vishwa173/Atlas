// Command atlas-cli sends requests to an Atlas cluster.
//
//	atlas-cli [flags] get KEY
//	atlas-cli [flags] put KEY VALUE
//	atlas-cli [flags] append KEY VALUE
//	atlas-cli [flags] del KEY
//	atlas-cli [flags] status
//	atlas-cli [flags] bench [bench flags]
//
// Requests find the leader themselves and retry until they succeed or
// -timeout passes. The exit status is 0 on success, 1 if a get finds no
// value, and 2 on any other failure. Run "atlas-cli bench -h" for the
// benchmark's options.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Vishwa173/Atlas/internal/kv"
	"github.com/Vishwa173/Atlas/internal/transport"
)

const defaultServers = "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"

func usage() {
	fmt.Fprintln(os.Stderr, "usage: atlas-cli [flags] get KEY | put KEY VALUE | append KEY VALUE | del KEY | status | bench [bench flags]")
	flag.PrintDefaults()
	os.Exit(2)
}

func main() {
	servers := flag.String("servers", defaultServers, "comma-separated gRPC addresses of the cluster's nodes")
	timeout := flag.Duration("timeout", 10*time.Second, "give up on a request after this long")
	flag.Usage = usage
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
	}
	cmd, args := args[0], args[1:]

	var conns []*transport.KVConn
	for _, addr := range strings.Split(*servers, ",") {
		c, err := transport.DialKV(addr, 0)
		if err != nil {
			fail(err)
		}
		defer c.Close()
		conns = append(conns, c)
	}

	switch cmd {
	case "status":
		status(conns)
		return
	case "bench":
		bench(conns, args)
		return
	}
	want := map[string]int{"get": 1, "put": 2, "append": 2, "del": 1}
	if n, ok := want[cmd]; !ok || len(args) != n {
		usage()
	}

	ck := kv.NewClerk(asConns(conns))
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	key := []byte(args[0])
	var err error
	switch cmd {
	case "get":
		var v []byte
		if v, err = ck.Get(ctx, key); err == nil {
			fmt.Println(string(v))
		}
	case "put":
		err = ck.Put(ctx, key, []byte(args[1]))
	case "append":
		err = ck.Append(ctx, key, []byte(args[1]))
	case "del":
		err = ck.Delete(ctx, key)
	}
	if errors.Is(err, kv.ErrNoKey) {
		fmt.Fprintln(os.Stderr, "not found")
		os.Exit(1)
	}
	if err != nil {
		fail(err)
	}
}

// asConns returns conns as the interface a Clerk takes.
func asConns(conns []*transport.KVConn) []kv.Conn {
	out := make([]kv.Conn, len(conns))
	for i, c := range conns {
		out[i] = c
	}
	return out
}

// status prints one line per node: its id, role, term and applied index,
// or that it did not answer.
func status(conns []*transport.KVConn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for i, c := range conns {
		st, err := c.Status(ctx)
		if err != nil {
			fmt.Printf("server %d: down\n", i)
			continue
		}
		role := "follower"
		if st.IsLeader {
			role = "leader"
		}
		fmt.Printf("server %d: node %d %-8s term %d applied %d\n", i, st.Id, role, st.Term, st.Applied)
	}
}

func fail(err error) {
	if errors.Is(err, context.DeadlineExceeded) {
		err = errors.New("no leader answered in time; is the cluster running?")
	}
	fmt.Fprintln(os.Stderr, "atlas-cli:", err)
	os.Exit(2)
}
