//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type archiveProcessLog struct {
	mu   sync.Mutex
	data []byte
}

func (l *archiveProcessLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.data = append(l.data, p...)
	if len(l.data) > 64<<10 {
		l.data = l.data[len(l.data)-(64<<10):]
	}
	return len(p), nil
}

func (l *archiveProcessLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return string(l.data)
}

func archiveProcessCommand(t *testing.T, environment map[string]string, args ...string) *exec.Cmd {
	t.Helper()
	binary := os.Getenv("MP_TEST_ARCHIVES_BINARY")
	if binary == "" {
		t.Skip("actual Archives executable fixture required")
	}
	command := exec.Command(binary, args...)
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "MP_") {
			command.Env = append(command.Env, value)
		}
	}
	for key, value := range environment {
		command.Env = append(command.Env, key+"="+value)
	}
	return command
}

func archiveProcessCLI(t *testing.T, environment map[string]string, args ...string) {
	t.Helper()
	command := archiveProcessCommand(t, environment, args...)
	var log archiveProcessLog
	command.Stdout = &log
	command.Stderr = &log
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("Archives CLI failed", args[0], err, log.String())
		}
	case <-time.After(60 * time.Second):
		_ = command.Process.Kill()
		<-done
		t.Fatal("Archives CLI deadline", args[0], log.String())
	}
}

func startArchiveProcess(t *testing.T, environment map[string]string, role string) *archiveProcessLog {
	t.Helper()
	command := archiveProcessCommand(t, environment, role)
	log := &archiveProcessLog{}
	command.Stdout = log
	command.Stderr = log
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	t.Cleanup(func() {
		select {
		case err := <-done:
			t.Error("Archives exited before shutdown", role, err, log.String())
			return
		default:
		}
		_ = command.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-done:
			if err != nil {
				t.Error("Archives shutdown failed", role, err, log.String())
			}
		case <-time.After(12 * time.Second):
			_ = command.Process.Kill()
			<-done
			t.Error("Archives failed to stop", role, log.String())
		}
	})
	return log
}

func archiveProcessEventually(t *testing.T, check func() bool, logs ...*archiveProcessLog) {
	t.Helper()
	timer := time.NewTimer(25 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-ticker.C:
		case <-timer.C:
			for _, log := range logs {
				t.Log(log.String())
			}
			t.Fatal("Archives process did not reach expected durable state")
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
}

func archiveProcessAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	return address
}

func archiveProcessTLS(role string) identitytls.Files {
	directory := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", role)
	return identitytls.Files{Certificate: filepath.Join(directory, "cert.pem"), Key: filepath.Join(directory, "key.pem"), CA: filepath.Join(directory, "ca.pem")}
}

func archiveProcessPeer(t *testing.T, role string, handler http.Handler) string {
	t.Helper()
	tlsConfig, err := identitytls.Server(archiveProcessTLS(role))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(identitytls.Permit(handler, "archives"))
	server.TLS = tlsConfig
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.URL
}

func archiveProcessHTTP(t *testing.T, role string) *http.Client {
	t.Helper()
	tlsConfig, err := identitytls.Client(archiveProcessTLS(role), "archives")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(tlsConfig)
	t.Cleanup(client.CloseIdleConnections)
	return client
}

// False means the process is still starting. Bodies remain bounded and no
// private workflow or credential is printed in a failed readiness poll.
func archiveProcessRequest(ctx context.Context, client *http.Client, endpoint string, out any) (int, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}
	response, err := client.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if out != nil && response.StatusCode == http.StatusOK {
		err = json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(out)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1<<20))
	return response.StatusCode, err
}
