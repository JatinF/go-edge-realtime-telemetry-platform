// Package storetest gives tests a SQLite directory that is removed after the file lock drops.
// t.TempDir removes immediately, and Windows can still be holding the database handle.
package storetest

import (
	"os"
	"runtime"
	"runtime/debug"
	"testing"
	"time"
)

// Dir returns a directory removed after the test, with retries.
// Close the database in a cleanup registered after Dir, so close runs first.
func Dir(t testing.TB) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "edge-sqlite-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { remove(t, dir) })
	return dir
}

func remove(t testing.TB, dir string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var err error
	for {
		runtime.GC()
		debug.FreeOSMemory()
		err = os.RemoveAll(dir)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("remove %s: %v", dir, err)
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}
