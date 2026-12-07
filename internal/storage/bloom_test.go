package storage

import (
	"fmt"
	"math"
	"testing"
)

func buildFilter(keys [][]byte, bitsPerKey int) []byte {
	var b bloomBuilder
	for _, k := range keys {
		b.add(k)
	}
	return b.finish(bitsPerKey)
}

func numberedKeys(prefix string, n int) [][]byte {
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "%s%08d", prefix, i)
	}
	return keys
}

// falsePositiveRate builds a filter over n keys and returns the fraction of
// probes absent keys that it reports as present.
func falsePositiveRate(n, bitsPerKey, probes int) float64 {
	filter := buildFilter(numberedKeys("key", n), bitsPerKey)
	hits := 0
	for _, k := range numberedKeys("absent", probes) {
		if bloomMayContain(filter, k) {
			hits++
		}
	}
	return float64(hits) / float64(probes)
}

// theoreticalRate is the expected false-positive rate (1 - e^(-kn/m))^k for a
// filter of m bits, n keys and k probes.
func theoreticalRate(bitsPerKey int) float64 {
	k := float64(probesFor(bitsPerKey))
	return math.Pow(1-math.Exp(-k/float64(bitsPerKey)), k)
}

func TestBloomNoFalseNegatives(t *testing.T) {
	for _, n := range []int{0, 1, 10, 1000, 50000} {
		keys := numberedKeys("key", n)
		filter := buildFilter(keys, 10)
		for _, k := range keys {
			if !bloomMayContain(filter, k) {
				t.Fatalf("n=%d: added key %q reported absent", n, k)
			}
		}
	}
}

func TestBloomEmptyKeyAndEmptyFilter(t *testing.T) {
	filter := buildFilter([][]byte{nil}, 10)
	if !bloomMayContain(filter, nil) {
		t.Fatal("empty key reported absent")
	}

	empty := buildFilter(nil, 10)
	if len(empty) != minFilterBits/8+1 {
		t.Fatalf("empty filter is %d bytes, want %d", len(empty), minFilterBits/8+1)
	}
	if bloomMayContain(empty, []byte("anything")) {
		t.Fatal("empty filter matched a key")
	}
}

func TestBloomMalformedFilterMatchesEverything(t *testing.T) {
	valid := buildFilter(numberedKeys("key", 10), 10)
	badK := append(valid[:len(valid)-1:len(valid)-1], maxProbes+1)
	for name, filter := range map[string][]byte{
		"nil":       nil,
		"one byte":  {6},
		"zero k":    append(make([]byte, 8), 0),
		"k too big": badK,
	} {
		if !bloomMayContain(filter, []byte("absent")) {
			t.Errorf("%s: malformed filter rejected a key", name)
		}
	}
}

func TestBloomBuilderReuse(t *testing.T) {
	var b bloomBuilder
	b.add([]byte("first"))
	b.finish(10)
	b.add([]byte("second"))
	filter := b.finish(10)
	if !bloomMayContain(filter, []byte("second")) {
		t.Fatal("key added after reuse reported absent")
	}
	if bloomMayContain(filter, []byte("first")) {
		t.Fatal("key from the previous filter still present")
	}
}

func TestProbesFor(t *testing.T) {
	cases := map[int]int{0: 1, 1: 1, 5: 3, 10: 6, 20: 13, 100: maxProbes}
	for bitsPerKey, want := range cases {
		if got := probesFor(bitsPerKey); got != want {
			t.Errorf("probesFor(%d) = %d, want %d", bitsPerKey, got, want)
		}
	}
}

// TestBloomFalsePositiveRate measures the false-positive rate on absent keys
// and requires it to stay within 1.5x of theory (plus a small allowance for
// sampling noise). Run with -v to print the measured rates.
func TestBloomFalsePositiveRate(t *testing.T) {
	const probes = 200000
	for _, bitsPerKey := range []int{5, 10, 15, 20} {
		for _, n := range []int{1000, 10000, 100000} {
			got := falsePositiveRate(n, bitsPerKey, probes)
			want := theoreticalRate(bitsPerKey)
			t.Logf("bits/key=%2d k=%2d n=%6d: measured %.3f%%, theory %.3f%%",
				bitsPerKey, probesFor(bitsPerKey), n, 100*got, 100*want)
			if got > 1.5*want+0.001 {
				t.Errorf("bits/key=%d n=%d: rate %.4f exceeds 1.5x theory %.4f",
					bitsPerKey, n, got, want)
			}
		}
	}
}

func BenchmarkBloomMayContain(b *testing.B) {
	filter := buildFilter(numberedKeys("key", 100000), 10)
	keys := numberedKeys("absent", 1024)
	b.ResetTimer()
	for i := range b.N {
		bloomMayContain(filter, keys[i%len(keys)])
	}
}
