// Package node assembles one Atlas process: its storage engine, Raft state,
// key-value server and the gRPC endpoint that serves both peers and clients.
package node

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"

	"github.com/Vishwa173/Atlas/internal/kv"
	"github.com/Vishwa173/Atlas/internal/raft"
	"github.com/Vishwa173/Atlas/internal/storage"
	"github.com/Vishwa173/Atlas/internal/transport"
	pb "github.com/Vishwa173/Atlas/proto"
)

// Config describes one node of a cluster.
type Config struct {
	// ID is this node's index in Addrs.
	ID int
	// Addrs holds every node's gRPC address, indexed by node ID.
	Addrs []string
	// Dir holds the node's state: Raft's log in Dir/raft and the key-value
	// data in Dir/data.
	Dir string
	// Listener, if set, is used instead of listening on Addrs[ID].
	Listener net.Listener

	KV         kv.Config
	Storage    storage.Options
	RPCTimeout time.Duration // per Raft RPC; zero means the transport default
}

// Node is a running Atlas process.
type Node struct {
	grpc      *grpc.Server
	lis       net.Listener
	kv        *kv.Server
	db        *storage.DB
	persister *raft.FilePersister
	peers     *transport.RaftClient
	served    chan error
}

// Start opens the node's state, starts Raft and the key-value server, and
// serves gRPC until Close.
func Start(cfg Config) (_ *Node, err error) {
	if cfg.ID < 0 || cfg.ID >= len(cfg.Addrs) {
		return nil, fmt.Errorf("node: id %d out of range for %d addresses", cfg.ID, len(cfg.Addrs))
	}
	n := &Node{served: make(chan error, 1)}
	// On failure, release whatever was opened so far.
	defer func() {
		if err != nil {
			n.closeResources()
		}
	}()

	raftDir, dataDir := filepath.Join(cfg.Dir, "raft"), filepath.Join(cfg.Dir, "data")
	for _, d := range []string{raftDir, dataDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	if n.db, err = storage.Open(dataDir, cfg.Storage); err != nil {
		return nil, err
	}
	if n.persister, err = raft.OpenFilePersister(raftDir); err != nil {
		return nil, err
	}
	if n.peers, err = transport.NewRaftClient(cfg.ID, cfg.Addrs, cfg.RPCTimeout); err != nil {
		return nil, err
	}

	n.lis = cfg.Listener
	if n.lis == nil {
		if n.lis, err = net.Listen("tcp", cfg.Addrs[cfg.ID]); err != nil {
			return nil, err
		}
	}
	if n.kv, err = kv.NewServer(cfg.ID, len(cfg.Addrs), n.peers, n.persister, n.db, cfg.KV); err != nil {
		return nil, err
	}

	n.grpc = grpc.NewServer()
	pb.RegisterRaftServer(n.grpc, transport.NewRaftService(n.kv.Raft()))
	pb.RegisterKVServer(n.grpc, transport.NewKVService(cfg.ID, n.kv))
	go func() { n.served <- n.grpc.Serve(n.lis) }()
	return n, nil
}

// Addr returns the address the node listens on.
func (n *Node) Addr() string {
	return n.lis.Addr().String()
}

// KV returns the node's key-value server.
func (n *Node) KV() *kv.Server {
	return n.kv
}

// DB returns the node's storage engine.
func (n *Node) DB() *storage.DB {
	return n.db
}

// Close stops serving, then stops Raft and closes the node's files. Pending
// client requests fail.
func (n *Node) Close() error {
	// Stop gRPC first so no RPC reaches Raft once it starts shutting down.
	n.grpc.Stop()
	err := <-n.served
	if errors.Is(err, grpc.ErrServerStopped) {
		err = nil
	}
	return errors.Join(err, n.closeResources())
}

// closeResources releases everything Start opened, in reverse order. Fields
// that were never set are skipped.
func (n *Node) closeResources() error {
	var errs []error
	if n.kv != nil {
		n.kv.Close()
	} else if n.lis != nil {
		errs = append(errs, n.lis.Close())
	}
	if n.peers != nil {
		errs = append(errs, n.peers.Close())
	}
	if n.persister != nil {
		errs = append(errs, n.persister.Close())
	}
	if n.db != nil {
		errs = append(errs, n.db.Close())
	}
	return errors.Join(errs...)
}
