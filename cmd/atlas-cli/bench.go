package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Vishwa173/Atlas/internal/kv"
	"github.com/Vishwa173/Atlas/internal/transport"
)

// sample is one completed benchmark operation.
type sample struct {
	end     time.Duration // since the run started
	latency time.Duration
	read    bool
}

// bench runs a closed-loop load test: each client issues one request,
// waits for the answer and issues the next, for the run's duration. It then
// reports throughput, latency percentiles for reads and writes, operations
// per second, and the longest stretch in which no operation completed,
// which is how long clients saw the cluster stall during a failover.
func bench(conns []*transport.KVConn, args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	clients := fs.Int("clients", 16, "concurrent clients, each with one request outstanding")
	duration := fs.Duration("duration", 10*time.Second, "how long to measure")
	keys := fs.Int("keys", 1000, "number of distinct keys")
	valueSize := fs.Int("value-size", 100, "bytes per written value")
	reads := fs.Float64("reads", 0.9, "fraction of operations that are gets")
	preload := fs.Bool("preload", true, "write every key once before measuring, so gets find values")
	fs.Parse(args)
	if *clients < 1 || *keys < 1 || *reads < 0 || *reads > 1 {
		fs.Usage()
		return
	}

	key := func(i int) []byte { return fmt.Appendf(nil, "bench-%08d", i) }
	value := []byte(strings.Repeat("v", *valueSize))

	if *preload {
		start := time.Now()
		run(*clients, conns, func(id int, ck *kv.Clerk) {
			for i := id; i < *keys; i += *clients {
				if err := do(func(ctx context.Context) error { return ck.Put(ctx, key(i), value) }); err != nil {
					fail(fmt.Errorf("preload: %w", err))
				}
			}
		})
		fmt.Printf("preloaded %d keys in %v\n", *keys, time.Since(start).Round(time.Millisecond))
	}

	fmt.Printf("bench: %d clients, %v, %d keys, %d-byte values, %.0f%% reads\n",
		*clients, *duration, *keys, *valueSize, *reads*100)
	results := make([][]sample, *clients)
	errs := make([]int, *clients)
	start := time.Now()
	deadline := start.Add(*duration)
	run(*clients, conns, func(id int, ck *kv.Clerk) {
		for time.Now().Before(deadline) {
			k := key(rand.N(*keys))
			isRead := rand.Float64() < *reads
			t0 := time.Now()
			err := do(func(ctx context.Context) error {
				if isRead {
					_, err := ck.Get(ctx, k)
					if err == kv.ErrNoKey {
						return nil
					}
					return err
				}
				return ck.Put(ctx, k, value)
			})
			if err != nil {
				errs[id]++
				continue
			}
			t1 := time.Now()
			results[id] = append(results[id], sample{end: t1.Sub(start), latency: t1.Sub(t0), read: isRead})
		}
	})
	elapsed := time.Since(start)
	report(slices.Concat(results...), sum(errs), elapsed)
}

// run starts n clients, each with its own Clerk over the shared
// connections, and waits for them to finish.
func run(n int, conns []*transport.KVConn, client func(id int, ck *kv.Clerk)) {
	var wg sync.WaitGroup
	for id := range n {
		wg.Go(func() { client(id, kv.NewClerk(asConns(conns))) })
	}
	wg.Wait()
}

// do runs one request with a bound on its total time, retries included.
func do(f func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return f(ctx)
}

func report(samples []sample, errs int, elapsed time.Duration) {
	fmt.Printf("throughput: %.0f ops/s (%d ops, %d errors)\n",
		float64(len(samples))/elapsed.Seconds(), len(samples), errs)
	fmt.Printf("%-7s %8s %9s %9s %9s %9s %9s\n", "", "count", "p50", "p90", "p99", "p99.9", "max")
	var readLat, writeLat []time.Duration
	for _, s := range samples {
		if s.read {
			readLat = append(readLat, s.latency)
		} else {
			writeLat = append(writeLat, s.latency)
		}
	}
	for _, row := range []struct {
		name string
		lat  []time.Duration
	}{{"reads", readLat}, {"writes", writeLat}} {
		if len(row.lat) == 0 {
			continue
		}
		slices.Sort(row.lat)
		fmt.Printf("%-7s %8d %9v %9v %9v %9v %9v\n", row.name, len(row.lat),
			pct(row.lat, 50), pct(row.lat, 90), pct(row.lat, 99), pct(row.lat, 99.9), round(row.lat[len(row.lat)-1]))
	}

	// Longest stretch with no completions, counting the start and end of
	// the run as edges.
	ends := make([]time.Duration, 0, len(samples)+2)
	ends = append(ends, 0)
	for _, s := range samples {
		ends = append(ends, s.end)
	}
	ends = append(ends, elapsed)
	slices.Sort(ends)
	var gap, at time.Duration
	for i := 1; i < len(ends); i++ {
		if d := ends[i] - ends[i-1]; d > gap {
			gap, at = d, ends[i]
		}
	}
	fmt.Printf("longest stall: %v, ending %.2fs into the run\n", round(gap), at.Seconds())

	perSec := make([]int, int(elapsed.Seconds())+1)
	for _, s := range samples {
		perSec[int(s.end.Seconds())]++
	}
	if len(perSec) > 1 && float64(len(perSec)-1) > elapsed.Seconds()-0.5 {
		perSec = perSec[:len(perSec)-1] // drop a partial last second
	}
	fmt.Printf("ops per second: %v\n", perSec)
}

// pct returns the p-th percentile of sorted.
func pct(sorted []time.Duration, p float64) time.Duration {
	i := int(float64(len(sorted)) * p / 100)
	return round(sorted[min(i, len(sorted)-1)])
}

func round(d time.Duration) time.Duration {
	switch {
	case d >= 100*time.Millisecond:
		return d.Round(time.Millisecond)
	case d >= time.Millisecond:
		return d.Round(10 * time.Microsecond)
	default:
		return d.Round(time.Microsecond)
	}
}

func sum(xs []int) int {
	n := 0
	for _, x := range xs {
		n += x
	}
	return n
}
