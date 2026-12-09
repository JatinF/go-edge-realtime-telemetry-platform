package storage

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
)

func TestKillAfterCommitKeepsRow(t *testing.T) {
	if os.Getenv("EDGE_CRASH_CHILD") == "1" {
		store, err := Open(os.Getenv("EDGE_CRASH_DB"), 10)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		ev := sim.Sample("SYN-PU-001", 1, time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC), nil)
		if err := store.Insert(context.Background(), ev, time.Now()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Println("ready")
		time.Sleep(30 * time.Second)
		os.Exit(0)
	}
	path := filepath.Join(t.TempDir(), "edge.db")
	cmd := exec.Command(os.Args[0], "-test.run=TestKillAfterCommitKeepsRow", "-test.count=1")
	cmd.Env = append(os.Environ(), "EDGE_CRASH_CHILD=1", "EDGE_CRASH_DB="+path)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = cmd.Process.Kill()
		t.Fatal(err)
	}
	if line != "ready\n" {
		_ = cmd.Process.Kill()
		t.Fatalf("child said %q", line)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	var store *Store
	for i := 0; i < 20; i++ {
		store, err = Open(path, 10)
		if err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	n, err := store.CountByState(context.Background(), StatePending)
	if err != nil || n != 1 {
		t.Fatalf("pending after kill %d %v", n, err)
	}
}
