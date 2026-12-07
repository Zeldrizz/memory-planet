//go:build linux && (amd64 || arm64)

// sandbox-check verifies the actual decoder boundary before accepting uploads.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
	"memoryplanet/platform/parsersandbox"
)

func main() {
	var err error
	if len(os.Args) == 2 && os.Args[1] == "--child" {
		err = probe()
	} else if len(os.Args) != 1 {
		err = errors.New("usage: mp-sandbox-check")
	} else {
		err = check()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "Sandbox verification failed:", err)
		os.Exit(1)
	}
}

func check() error {
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	directory, err := os.MkdirTemp("", "mp-sandbox-check-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(directory)
	if err := os.Setenv("MP_SANDBOX_SENTINEL", "must-not-reach-decoder"); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	runner := parsersandbox.Runner{
		MaxDuration: time.Minute,
		ReadOnly:    []parsersandbox.Bind{{Source: executable, Target: "/probe"}},
	}
	if _, err := runner.Run(ctx, "", directory, "/probe", "--child"); err != nil {
		return err
	}
	marker, err := os.ReadFile(filepath.Join(directory, "probe-passed"))
	if err != nil || string(marker) != "ok" {
		return errors.New("isolated probe did not complete")
	}
	fmt.Println("Sandbox verified: sockets, process creation and namespace escape blocked; credentials and host paths hidden.")
	return nil
}

func probe() error {
	for _, family := range []int{unix.AF_INET, unix.AF_INET6, unix.AF_UNIX} {
		fd, err := unix.Socket(family, unix.SOCK_STREAM, 0)
		if err == nil {
			unix.Close(fd)
			return errors.New("socket creation allowed")
		}
		if !errors.Is(err, unix.EPERM) {
			return errors.New("socket filter absent")
		}
	}
	if !errors.Is(unix.Unshare(unix.CLONE_NEWUSER), unix.EPERM) {
		return errors.New("namespace filter absent")
	}
	pid, _, errno := unix.RawSyscall6(unix.SYS_CLONE, uintptr(unix.SIGCHLD), 0, 0, 0, 0, 0)
	if errno == 0 && pid == 0 {
		os.Exit(1)
	}
	if errno != unix.EPERM {
		return errors.New("process creation allowed")
	}
	for _, key := range []string{"MP_SANDBOX_SENTINEL", "MP_DATABASE_URL", "MP_S3_SECRET_KEY"} {
		if os.Getenv(key) != "" {
			return errors.New("worker environment inherited")
		}
	}
	for _, path := range []string{"/home", "/run/workload", "/run/keys", "/etc/shadow", "/proc/self/environ", "/proc/1/root"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			return errors.New("host or worker paths visible")
		}
	}
	return os.WriteFile("/work/probe-passed", []byte("ok"), 0600)
}
