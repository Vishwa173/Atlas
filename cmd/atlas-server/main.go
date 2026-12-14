// Command atlas-server runs one node of an Atlas cluster.
//
//	atlas-server -id 0 -peers 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 -dir data/node0
//
// Every node is started with the same -peers list, in the same order; -id
// picks this node's entry, which is also the address it listens on. The node
// keeps its state under -dir and resumes from it on restart. SIGINT or
// SIGTERM shuts it down cleanly.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/Vishwa173/Atlas/internal/kv"
	"github.com/Vishwa173/Atlas/internal/node"
)

func main() {
	id := flag.Int("id", -1, "this node's index in -peers")
	peers := flag.String("peers", "", "comma-separated gRPC addresses of every node, in id order")
	dir := flag.String("dir", "", "directory for this node's state")
	timeout := flag.Duration("request-timeout", time.Second, "how long a client request may wait to commit")
	logReads := flag.Bool("log-reads", false, "serve gets through the Raft log instead of ReadIndex (for comparison)")
	compact := flag.Uint64("compact-entries", 10000, "compact the Raft log after this many applied entries; 0 never compacts")
	pprofAddr := flag.String("pprof", "", "serve net/http/pprof on this address, e.g. localhost:6060")
	flag.Parse()

	addrs := strings.Split(*peers, ",")
	if *peers == "" || *dir == "" || *id < 0 || *id >= len(addrs) {
		fmt.Fprintln(os.Stderr, "usage: atlas-server -id N -peers addr0,addr1,... -dir DIR")
		flag.PrintDefaults()
		os.Exit(2)
	}

	log.SetPrefix(fmt.Sprintf("node %d: ", *id))
	if *pprofAddr != "" {
		// Sample every contended lock and every blocking event, so the
		// mutex and block profiles show where goroutines wait.
		runtime.SetMutexProfileFraction(1)
		runtime.SetBlockProfileRate(1)
		go func() { log.Println(http.ListenAndServe(*pprofAddr, nil)) }()
	}
	n, err := node.Start(node.Config{
		ID:    *id,
		Addrs: addrs,
		Dir:   *dir,
		KV:    kv.Config{RequestTimeout: *timeout, LogReads: *logReads, CompactEntries: *compact},
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("serving on %s, state in %s", n.Addr(), *dir)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	log.Printf("received %v, shutting down", <-sig)
	if err := n.Close(); err != nil {
		log.Fatal(err)
	}
}
