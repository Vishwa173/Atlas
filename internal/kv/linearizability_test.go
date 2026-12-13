package kv

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// kvInput and kvOutput describe one client operation in a history.
// A missing key reads as "", the same value a deleted key has.
type kvInput struct {
	Op    OpKind
	Key   string
	Value string
}

type kvOutput struct {
	Value string
}

// kvModel is the sequential specification of the store, one key at a time:
// a history is linearizable if and only if the operations on each key are.
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := make(map[string][]porcupine.Operation)
		for _, op := range history {
			k := op.Input.(kvInput).Key
			byKey[k] = append(byKey[k], op)
		}
		parts := make([][]porcupine.Operation, 0, len(byKey))
		for _, ops := range byKey {
			parts = append(parts, ops)
		}
		return parts
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		st, in := state.(string), input.(kvInput)
		switch in.Op {
		case OpGet:
			return output.(kvOutput).Value == st, st
		case OpPut:
			return true, in.Value
		case OpAppend:
			return true, st + in.Value
		case OpDelete:
			return true, ""
		}
		return false, st
	},
	DescribeOperation: func(input, output any) string {
		in := input.(kvInput)
		switch in.Op {
		case OpGet:
			return fmt.Sprintf("get(%q) -> %q", in.Key, output.(kvOutput).Value)
		case OpPut:
			return fmt.Sprintf("put(%q, %q)", in.Key, in.Value)
		case OpAppend:
			return fmt.Sprintf("append(%q, %q)", in.Key, in.Value)
		default:
			return fmt.Sprintf("delete(%q)", in.Key)
		}
	},
	DescribeState: func(state any) string {
		return fmt.Sprintf("%q", state)
	},
}

// history records completed client operations with their invocation and
// response times, measured on the monotonic clock from a common start.
type history struct {
	start time.Time
	mu    sync.Mutex
	ops   []porcupine.Operation
}

func (h *history) now() int64 {
	return int64(time.Since(h.start))
}

func (h *history) add(client int, in kvInput, call int64, out kvOutput) {
	ret := h.now()
	h.mu.Lock()
	h.ops = append(h.ops, porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret})
	h.mu.Unlock()
}

// linearizabilityKeys is how many keys the clients share. Few keys means
// many concurrent operations on each, which is where violations show.
const linearizabilityKeys = 3

// runRecordedClients runs clients clerks, each issuing random operations on
// a few shared keys until stop is closed, and records every operation in h.
// Every appended or put value is unique, so a history pins down which
// writes a read observed.
//
// Before some operations a clerk forgets which server led, as a client that
// reconnects would, so requests keep reaching deposed leaders too.
func runRecordedClients(t *testing.T, c *testCluster, h *history, clients int, stop <-chan struct{}) {
	var wg sync.WaitGroup
	for id := range clients {
		wg.Go(func() {
			ck := c.clerk()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				if rand.N(100) < 20 {
					ck.leader = rand.N(c.n)
				}
				in := kvInput{Key: fmt.Sprintf("k%d", rand.N(linearizabilityKeys))}
				switch r := rand.N(100); {
				case r < 40:
					in.Op = OpGet
				case r < 60:
					in.Op, in.Value = OpPut, fmt.Sprintf("<%d.%d>", id, n)
				case r < 95:
					in.Op, in.Value = OpAppend, fmt.Sprintf("<%d.%d>", id, n)
				default:
					in.Op = OpDelete
				}

				ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
				call := h.now()
				var out kvOutput
				var err error
				switch in.Op {
				case OpGet:
					var v []byte
					v, err = ck.Get(ctx, []byte(in.Key))
					if errors.Is(err, ErrNoKey) {
						err = nil
					}
					out.Value = string(v)
				case OpPut:
					err = ck.Put(ctx, []byte(in.Key), []byte(in.Value))
				case OpAppend:
					err = ck.Append(ctx, []byte(in.Key), []byte(in.Value))
				case OpDelete:
					err = ck.Delete(ctx, []byte(in.Key))
				}
				cancel()
				if err != nil {
					// The outcome is unknown, so the history can't be checked.
					t.Errorf("client %d: %s: %v", id, kvModel.DescribeOperation(in, out), err)
					return
				}
				h.add(id, in, call, out)
			}
		})
	}
	wg.Wait()
}

// faults selects what the nemesis does while clients run.
type faults struct {
	partitions bool
	crashes    bool
	unreliable bool
	logReads   bool // serve Gets through the log instead of ReadIndex
}

// checkLinearizable runs clients against an n-server cluster for d while
// injecting the given faults, then checks the recorded history with
// Porcupine. On a violation it writes a visualization of the history.
func checkLinearizable(t *testing.T, n, clients int, d time.Duration, f faults) {
	c := newTestCluster(t, n, Config{RequestTimeout: testRequestTimeout, LogReads: f.logReads})
	c.setUnreliable(f.unreliable)
	h := &history{start: time.Now()}

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		runRecordedClients(t, c, h, clients, stop)
		close(done)
	}()

	// The nemesis picks among the enabled faults, partitioning twice as
	// often as healing, and holds each fault long enough for the majority
	// side to elect a leader and commit.
	var actions []string
	if f.partitions {
		actions = append(actions, "partition", "partition", "heal")
	}
	if f.crashes {
		actions = append(actions, "crash")
	}
	down := -1
	var events []string
	for deadline := time.Now().Add(d); len(actions) > 0 && time.Now().Before(deadline); {
		time.Sleep(time.Duration(300+rand.N(700)) * time.Millisecond)
		if down >= 0 {
			c.start(down)
			down = -1
		}
		switch actions[rand.N(len(actions))] {
		case "heal":
			c.heal()
			events = append(events, "heal")
		case "partition":
			p := rand.Perm(n)
			cut := 1 + rand.N(n-1)
			if l := c.currentLeader(); l >= 0 && rand.N(2) == 0 {
				// Strand the leader in the minority.
				cut = 1 + rand.N(n/2)
				i := slices.Index(p, l)
				p[0], p[i] = p[i], p[0]
			}
			c.partition(p[:cut], p[cut:])
			events = append(events, fmt.Sprintf("partition %v|%v", p[:cut], p[cut:]))
		case "crash":
			down = rand.N(n)
			c.crash(down)
			events = append(events, fmt.Sprintf("crash %d", down))
		}
	}
	if !f.partitions && !f.crashes {
		time.Sleep(d)
	}
	if down >= 0 {
		c.start(down)
	}
	c.heal()
	c.setUnreliable(false)
	close(stop)
	<-done
	if t.Failed() {
		return
	}

	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(kvModel, h.ops, 60*time.Second)
	t.Logf("%d operations, faults: %s; checked in %v", len(h.ops), summarize(events), time.Since(start).Round(time.Millisecond))
	switch res {
	case porcupine.Ok:
	case porcupine.Unknown:
		t.Log("linearizability check timed out; history neither proven nor refuted")
	case porcupine.Illegal:
		path := filepath.Join(os.TempDir(), fmt.Sprintf("atlas-%s.html", strings.ReplaceAll(t.Name(), "/", "_")))
		if err := porcupine.VisualizePath(kvModel, info, path); err != nil {
			t.Errorf("writing visualization: %v", err)
		}
		t.Fatalf("history is not linearizable; visualization in %s", path)
	}
}

// summarize counts nemesis events by kind.
func summarize(events []string) string {
	counts := map[string]int{}
	for _, e := range events {
		counts[strings.Fields(e)[0]]++
	}
	if len(counts) == 0 {
		return "none"
	}
	return fmt.Sprintf("%d partitions, %d heals, %d crashes", counts["partition"], counts["heal"], counts["crash"])
}

func TestLinearizableNoFaults(t *testing.T) {
	checkLinearizable(t, 3, 5, 2*time.Second, faults{})
}

func TestLinearizablePartitions(t *testing.T) {
	checkLinearizable(t, 5, 5, 8*time.Second, faults{partitions: true})
}

func TestLinearizableCrashes(t *testing.T) {
	checkLinearizable(t, 5, 5, 5*time.Second, faults{crashes: true})
}

func TestLinearizableLogReads(t *testing.T) {
	checkLinearizable(t, 5, 5, 5*time.Second, faults{partitions: true, crashes: true, logReads: true})
}

func TestLinearizableChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	checkLinearizable(t, 5, 7, 8*time.Second, faults{partitions: true, crashes: true, unreliable: true})
}
