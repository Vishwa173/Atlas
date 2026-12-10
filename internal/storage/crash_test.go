package storage

import (
	"bufio"
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	crashDirEnv   = "ATLAS_CRASH_DIR"
	crashRoundEnv = "ATLAS_CRASH_ROUND"
	crashRounds   = 25
	crashKeys     = 400
)

// crashOptions makes flushes and compactions at every level frequent, so
// that kills land during them as well as during plain writes.
var crashOptions = Options{
	SyncWrites:     true,
	MemTableSize:   16 << 10,
	TargetFileSize: 16 << 10,
	BaseLevelSize:  32 << 10,
}

// crashOp returns write i of the given round. The sequence is deterministic,
// so the parent can replay what the child acknowledged.
func crashOp(round, i int) (key, value []byte, del bool) {
	r := rand.New(rand.NewPCG(uint64(round), uint64(i)))
	key = fmt.Appendf(nil, "key%04d", r.IntN(crashKeys))
	if r.IntN(10) == 0 {
		return key, nil, true
	}
	value = fmt.Appendf(nil, "r%d-i%d-%s", round, i, strings.Repeat("v", r.IntN(100)))
	return key, value, false
}

func applyCrashOp(model map[string]string, round, i int) {
	key, value, del := crashOp(round, i)
	if del {
		delete(model, string(key))
	} else {
		model[string(key)] = string(value)
	}
}

// runCrashChild writes the round's sequence to the DB in dir until killed,
// printing "ack i" once write i has returned successfully.
func runCrashChild(dir string, round int) {
	db, err := Open(dir, crashOptions)
	if err != nil {
		fmt.Printf("error Open: %v\n", err)
		os.Exit(2)
	}
	w := bufio.NewWriter(os.Stdout)
	for i := 0; ; i++ {
		key, value, del := crashOp(round, i)
		if del {
			err = db.Delete(key)
		} else {
			err = db.Put(key, value)
		}
		if err != nil {
			fmt.Fprintf(w, "error write %d: %v\n", i, err)
			w.Flush()
			os.Exit(2)
		}
		fmt.Fprintf(w, "ack %d\n", i)
		w.Flush()
	}
}

// runAndKill starts a child writing to dir, sends it SIGKILL once it has
// acknowledged at least target writes, and returns how many writes it
// acknowledged in total.
func runAndKill(t *testing.T, dir string, round, target int, delay time.Duration) int {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashKill9$")
	cmd.Env = append(os.Environ(), crashDirEnv+"="+dir, crashRoundEnv+"="+strconv.Itoa(round))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	acked, killed := 0, false
	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		line := sc.Text()
		n, ok := strings.CutPrefix(line, "ack ")
		if !ok {
			t.Fatalf("round %d: child: %s\n%s", round, line, stderr.String())
		}
		if i, err := strconv.Atoi(n); err != nil || i != acked {
			t.Fatalf("round %d: unexpected line %q after %d acks", round, line, acked)
		}
		acked++
		if acked >= target && !killed {
			time.Sleep(delay)
			if err := cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			killed = true
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("round %d: reading child output: %v", round, err)
	}
	// Acks already in the pipe when the child died still count: those
	// writes returned before the kill.
	cmd.Wait()
	if !killed {
		t.Fatalf("round %d: child exited after %d acks\n%s", round, acked, stderr.String())
	}
	return acked
}

func dbContents(t *testing.T, db *DB) map[string]string {
	t.Helper()
	it, err := db.NewIterator(Range{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	got := map[string]string{}
	for ok := it.First(); ok; ok = it.Next() {
		got[string(it.Key())] = string(it.Value())
	}
	if err := it.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	return got
}

// TestCrashKill9 repeatedly kills a child process writing to a DB with
// SIGKILL, at random points that include flushes and compactions, and checks
// after each kill that the reopened DB holds every acknowledged write. The
// one write in flight at the kill may or may not have survived, but nothing
// else may differ.
func TestCrashKill9(t *testing.T) {
	if dir := os.Getenv(crashDirEnv); dir != "" {
		round, _ := strconv.Atoi(os.Getenv(crashRoundEnv))
		runCrashChild(dir, round)
		return
	}
	if testing.Short() {
		t.Skip("spawns child processes")
	}

	dir := t.TempDir()
	rng := rand.New(rand.NewPCG(17, 0))
	model := map[string]string{}
	total, inFlightSurvived := 0, 0
	for round := range crashRounds {
		target := 1 + rng.IntN(1500)
		delay := time.Duration(rng.IntN(2000)) * time.Microsecond
		acked := runAndKill(t, dir, round, target, delay)
		total += acked

		for i := range acked {
			applyCrashOp(model, round, i)
		}
		withInFlight := maps.Clone(model)
		applyCrashOp(withInFlight, round, acked)

		db := openDBWith(t, dir, crashOptions)
		got := dbContents(t, db)
		switch {
		case maps.Equal(got, model):
		case maps.Equal(got, withInFlight):
			model = withInFlight
			inFlightSurvived++
		default:
			for k, want := range model {
				if g, ok := got[k]; !ok || g != want {
					t.Errorf("round %d: %s = %q (present %v), want %q", round, k, g, ok, want)
				}
			}
			for k := range got {
				if _, ok := model[k]; !ok {
					t.Errorf("round %d: unexpected key %s", round, k)
				}
			}
			t.Fatalf("round %d: DB does not match the %d acknowledged writes", round, acked)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("%d rounds, %d acknowledged writes, in-flight write survived %d times, next file number %d",
		crashRounds, total, inFlightSurvived, nextFileNum(t, dir))
}

// nextFileNum returns the next file number recorded in the DB in dir, which
// counts every log, table and MANIFEST it has created.
func nextFileNum(t *testing.T, dir string) uint64 {
	t.Helper()
	db := openDBWith(t, dir, crashOptions)
	defer db.Close()
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.nextFileNum
}
