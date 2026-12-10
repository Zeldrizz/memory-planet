package pending

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/platform/journey"
)

func TestPendingIntentSurvivesKilledWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pending.db")
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	child := exec.Command(binary, "-test.run=^TestPendingCrashWriter$")
	child.Env = append(os.Environ(), "MP_PENDING_CRASH_PATH="+path)
	child.ExtraFiles = []*os.File{writer}
	if err = child.Start(); err != nil {
		writer.Close()
		t.Fatal(err)
	}
	writer.Close()
	defer func() {
		if child.ProcessState == nil {
			child.Process.Kill()
			child.Wait()
		}
	}()
	ready := make(chan string, 1)
	go func() { line, _ := bufio.NewReader(reader).ReadString('\n'); ready <- line }()
	select {
	case line := <-ready:
		if line != "committed\n" {
			t.Fatal("writer did not commit")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("writer deadline")
	}
	if err = child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	store, err := Open(path, testBinding)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	saved, err := store.Load(journey.Publish)
	if err != nil || saved == nil || !validID(saved.MemoryID) || saved.Outcome == nil || !saved.Outcome.Success || saved.Closed {
		t.Fatal("committed intent or result was lost", err)
	}
}
func TestPendingCrashWriter(t *testing.T) {
	path := os.Getenv("MP_PENDING_CRASH_PATH")
	if path == "" {
		return
	}
	store, err := Open(path, testBinding)
	if err != nil {
		os.Exit(20)
	}
	p := plan()
	if store.Begin(&p) != nil {
		os.Exit(21)
	}
	p.MemoryID = uuid.NewString()
	p.Outcome = &Outcome{Measured: true, Success: true, Elapsed: time.Millisecond, Finished: p.Created.Add(time.Second)}
	if store.Save(&p) != nil {
		os.Exit(22)
	}
	pipe := os.NewFile(3, "ready")
	if _, err = pipe.Write([]byte("committed\n")); err != nil {
		os.Exit(23)
	}
	pipe.Close()
	time.Sleep(time.Hour)
}
