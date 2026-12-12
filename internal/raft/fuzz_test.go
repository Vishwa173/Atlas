package raft

import (
	"reflect"
	"slices"
	"testing"
)

// FuzzRestoredApply checks that decoding never panics on an arbitrary
// payload, that a rejected payload leaves the state unchanged, and that an
// accepted one leaves a log whose indexes run 0, 1, 2, ... with terms that
// never decrease.
func FuzzRestoredApply(f *testing.F) {
	for _, u := range persistScript.updates {
		for _, p := range encodeUpdate(u) {
			f.Add(p)
		}
	}
	f.Add([]byte{recordEntries, 0})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, payload []byte) {
		r := newRestored()
		if err := r.apply(encodeUpdate(Update{Entries: entriesFrom(1, 1, 2)})[0]); err != nil {
			t.Fatal(err)
		}
		state, log := r.state, slices.Clone(r.log)

		if err := r.apply(payload); err != nil {
			if r.state != state || !reflect.DeepEqual(r.log, log) {
				t.Fatalf("rejected payload changed state")
			}
			return
		}
		for i, e := range r.log {
			if e.Index != uint64(i) || (i > 0 && e.Term < r.log[i-1].Term) {
				t.Fatalf("log[%d] = %+v after accepted payload", i, e)
			}
		}
	})
}
