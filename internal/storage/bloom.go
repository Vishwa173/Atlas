package storage

import "math"

// A Bloom filter is encoded as its bit array followed by one byte holding the
// number of probes k:
//
//	+--------------------+--------+
//	| bits (ceil(m/8) B) | k (1B) |
//	+--------------------+--------+
//
// A key is added by setting k bits chosen by double hashing; it may be present
// only if all k bits are set. The filter never reports an added key as absent,
// but may report an absent key as present (a false positive).

const (
	// minFilterBits is the smallest bit array built, which keeps the
	// false-positive rate reasonable for very small key sets.
	minFilterBits = 64
	// maxProbes bounds k. Encoded filters with a larger k are reserved for
	// other encodings and are treated as matching every key.
	maxProbes = 30
)

// bloomBuilder accumulates key hashes for a filter, so keys need not be
// retained while an SSTable is written.
type bloomBuilder struct {
	hashes []uint64
}

// add records key for inclusion in the filter.
func (b *bloomBuilder) add(key []byte) {
	b.hashes = append(b.hashes, bloomHash(key))
}

// finish returns the encoded filter for the added keys, using about
// bitsPerKey bits per key, and resets the builder.
func (b *bloomBuilder) finish(bitsPerKey int) []byte {
	k := probesFor(bitsPerKey)
	nbits := max(len(b.hashes)*bitsPerKey, minFilterBits)
	nbytes := (nbits + 7) / 8
	nbits = nbytes * 8

	filter := make([]byte, nbytes+1)
	for _, h := range b.hashes {
		h1, h2 := uint32(h), uint32(h>>32)
		for i := range k {
			bit := (h1 + uint32(i)*h2) % uint32(nbits)
			filter[bit/8] |= 1 << (bit % 8)
		}
	}
	filter[nbytes] = byte(k)
	b.hashes = b.hashes[:0]
	return filter
}

// bloomMayContain reports whether key may have been added to filter. A false
// result is certain; a true result may be a false positive. A malformed
// filter matches every key, which costs a read but never loses data.
func bloomMayContain(filter, key []byte) bool {
	if len(filter) < 2 {
		return true
	}
	nbytes := len(filter) - 1
	k := int(filter[nbytes])
	if k < 1 || k > maxProbes {
		return true
	}
	nbits := uint32(nbytes * 8)

	h := bloomHash(key)
	h1, h2 := uint32(h), uint32(h>>32)
	for i := range k {
		bit := (h1 + uint32(i)*h2) % nbits
		if filter[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

// probesFor returns the number of probes that minimizes the false-positive
// rate for the given bits per key: k = bitsPerKey * ln 2, rounded down and
// clamped to [1, maxProbes].
func probesFor(bitsPerKey int) int {
	k := int(float64(bitsPerKey) * math.Ln2)
	return min(max(k, 1), maxProbes)
}

// bloomHash returns a 64-bit hash of key that is stable across processes and
// releases, as filters are persisted: FNV-1a followed by the MurmurHash3
// finalizer, which spreads the input over all output bits.
func bloomHash(key []byte) uint64 {
	const (
		offset = 14695981039346656037
		prime  = 1099511628211
	)
	h := uint64(offset)
	for _, c := range key {
		h ^= uint64(c)
		h *= prime
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}
