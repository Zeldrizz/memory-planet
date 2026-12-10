package journey

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestLedgerCrashHelper(t *testing.T) {
	path := os.Getenv("MP_JOURNEY_CRASH_HELPER")
	if path == "" {
		t.Skip("subprocess helper")
	}
	now := yearStart(2026).Add(2 * time.Second)
	l, err := open(path, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Record(Card, yearStart(2026), now, true); err != nil {
		t.Fatal(err)
	}
	// The parent kills this process without Close after the real commit returns.
	fmt.Println("committed")
	timer := time.NewTimer(time.Minute)
	defer timer.Stop()
	<-timer.C
	t.Fatal("parent did not stop the committed writer")
}

func TestCommittedIntervalSurvivesKilledWriter(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "availability.db")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, executable, "-test.run=^TestLedgerCrashHelper$")
	command.Env = append(os.Environ(), "MP_JOURNEY_CRASH_HELPER="+path)
	output, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = command.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if command.ProcessState == nil {
			_ = command.Process.Kill()
			_ = command.Wait()
		}
	}()
	line, err := bufio.NewReader(output).ReadString('\n')
	if err != nil || line != "committed\n" {
		t.Fatal("writer did not commit its interval", line, err)
	}
	if err = command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = command.Wait(); err == nil {
		t.Fatal("writer unexpectedly exited normally")
	}
	now := yearStart(2026).Add(Interval)
	l, err := open(path, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if value := annual(t, l, 2026, Card); value.Good != 1 || value.Expected != 1 {
		t.Fatal("committed interval was not durable after SIGKILL", value)
	}
}
