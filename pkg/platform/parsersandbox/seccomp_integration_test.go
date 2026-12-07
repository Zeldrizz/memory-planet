//go:build sandboxintegration && linux && (amd64 || arm64)

package parsersandbox

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestSeccompBlocksNetworkingForkAndNamespaceEscape(t *testing.T) {
	executable, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	s := Runner{ReadOnly: []Bind{{Source: executable, Target: "/probe"}}, MaxDuration: time.Minute}
	output, e := s.Run(
		ctx,
		"",
		dir,
		"/probe",
		"-test.run=^TestSeccompProbeChild$",
		"--",
		"sandbox-probe",
	)
	if e != nil {
		t.Fatalf("sandbox negative probe failed: %v; %s", e, output)
	}
	if _, e = os.Stat(filepath.Join(dir, "probe-passed")); e != nil {
		t.Fatal("probe did not finish", e)
	}
}

func TestSeccompProbeChild(t *testing.T) {
	if os.Args[len(os.Args)-1] != "sandbox-probe" {
		t.Skip("subprocess only")
	}
	for _, family := range []int{unix.AF_INET, unix.AF_INET6, unix.AF_UNIX} {
		fd, e := unix.Socket(family, unix.SOCK_STREAM, 0)
		if e == nil {
			unix.Close(fd)
			t.Fatal("socket creation allowed")
		}
		if !errors.Is(e, unix.EPERM) {
			t.Fatal("socket filter absent", e)
		}
	}
	if e := unix.Unshare(unix.CLONE_NEWUSER); !errors.Is(e, unix.EPERM) {
		t.Fatal("unshare allowed", e)
	}
	// fork is attempted only in the isolated child. A regression cannot grant
	// this process access to the parent worker's credentials or filesystem.
	pid, _, errno := unix.RawSyscall6(unix.SYS_CLONE, uintptr(unix.SIGCHLD), 0, 0, 0, 0, 0)
	if errno == 0 && pid == 0 {
		os.Exit(1)
	}
	if errno != unix.EPERM {
		t.Fatal("fork filter absent", errno)
	}
	if os.Getenv("MP_DATABASE_URL") != "" || os.Getenv("MP_S3_SECRET_KEY") != "" {
		t.Fatal("credentials inherited")
	}
	if _, e := os.Stat("/home"); !os.IsNotExist(e) {
		t.Fatal("host home visible")
	}
	for _, path := range []string{"/run/workload", "/etc/shadow", "/proc/self/environ", "/proc/self/status", "/proc/1/root"} {
		if _, e := os.Stat(path); !os.IsNotExist(e) {
			t.Fatal("process details visible", path, e)
		}
	}
	if e := os.WriteFile("/work/probe-passed", []byte("ok"), 0600); e != nil {
		t.Fatal(e)
	}
}
