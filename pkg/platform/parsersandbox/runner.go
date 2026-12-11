// Package parsersandbox runs untrusted parsers in an empty, networkless Linux namespace.
// The runner never inherits application credentials or mounts the project tree.
package parsersandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"
)

// Bind is an additional read-only executable or library mount selected by the
// trusted caller. User-supplied archive paths never become mount destinations.
type Bind struct{ Source, Target string }

type Runner struct {
	MaxDuration time.Duration
	ReadOnly    []Bind
	Environment map[string]string
}

type ProcessError struct {
	Name string
	Code int
}

func (e ProcessError) Error() string {
	return fmt.Sprintf("isolated decoder %s failed with exit %d", e.Name, e.Code)
}

type limitedBuffer struct {
	bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if b.Len()+len(p) > b.limit {
		return 0, fmt.Errorf("decoder output exceeded limit")
	}
	return b.Buffer.Write(p)
}

func (s Runner) Run(ctx context.Context, input, output, binary string, args ...string) ([]byte, error) {
	if input != "" {
		var e error
		input, e = filepath.Abs(input)
		if e != nil {
			return nil, e
		}
	}
	var e error
	output, e = filepath.Abs(output)
	if e != nil {
		return nil, e
	}
	seconds := int(s.MaxDuration.Seconds()) + 30
	if seconds < 60 {
		seconds = 60
	}
	policy, e := seccompFile()
	if e != nil {
		return nil, e
	}
	defer policy.Close()
	// Do not mount procfs inside the decoder: it is unnecessary for the codecs
	// and nested proc mounts conflict with Docker's protected /proc paths.
	// An empty directory also hides process details from untrusted parsers.
	cmdArgs := []string{
		"--as=4294967296",
		"--cpu=" + strconv.Itoa(seconds),
		"--fsize=2147483648",
		"--nofile=128",
		"--",
		"bwrap",
		"--unshare-all",
		"--unshare-user",
		"--seccomp",
		"3",
		"--die-with-parent",
		"--new-session",
		"--cap-drop",
		"ALL",
		"--clearenv",
		"--ro-bind",
		"/usr",
		"/usr",
		"--ro-bind",
		"/lib",
		"/lib",
		"--ro-bind",
		"/etc/ld.so.cache",
		"/etc/ld.so.cache",
		"--ro-bind",
		"/etc/alternatives",
		"/etc/alternatives",
		"--dir",
		"/proc",
		"--dev",
		"/dev",
		"--tmpfs",
		"/tmp",
		"--bind",
		output,
		"/work",
		"--chdir",
		"/work",
		"--setenv",
		"PATH",
		"/usr/bin:/bin",
		"--setenv",
		"VIPS_CONCURRENCY",
		"2",
		"--setenv",
		"OMP_NUM_THREADS",
		"2",
		"--setenv",
		"OPENBLAS_NUM_THREADS",
		"2",
		"--setenv",
		"HOME",
		"/tmp",
	}
	// ARM64 distributions do not necessarily have /lib64. This is an optional
	// system library directory, never an optional application/credential mount.
	if _, err := os.Stat("/lib64"); err == nil {
		cmdArgs = append(cmdArgs, "--ro-bind", "/lib64", "/lib64")
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if input != "" {
		cmdArgs = append(cmdArgs, "--ro-bind", input, "/input")
	}
	for _, bind := range s.ReadOnly {
		source, err := filepath.Abs(bind.Source)
		if err != nil {
			return nil, err
		}
		if !filepath.IsAbs(bind.Target) || filepath.Clean(bind.Target) != bind.Target || bind.Target == "/" {
			return nil, errors.New("invalid sandbox mount destination")
		}
		cmdArgs = append(cmdArgs, "--ro-bind", source, bind.Target)
	}
	for key, value := range s.Environment {
		cmdArgs = append(cmdArgs, "--setenv", key, value)
	}
	cmdArgs = append(cmdArgs, "--", binary)
	cmdArgs = append(cmdArgs, args...)
	command := exec.CommandContext(ctx, "prlimit", cmdArgs...)
	command.ExtraFiles = []*os.File{policy}
	command.Env = []string{"PATH=/usr/bin:/bin"}
	command.WaitDelay = 2 * time.Second
	stdout := &limitedBuffer{limit: 256 << 10}
	stderr := &limitedBuffer{limit: 64 << 10}
	command.Stdout = stdout
	command.Stderr = stderr
	if e = command.Run(); e != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var exit *exec.ExitError
		if errors.As(e, &exit) {
			return nil, ProcessError{Name: filepath.Base(binary), Code: exit.ExitCode()}
		}
		return nil, fmt.Errorf("isolated decoder %s failed: %T", filepath.Base(binary), e)
	}
	return stdout.Bytes(), nil
}
