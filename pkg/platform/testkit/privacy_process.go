//go:build integration

package testkit

import (
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/servicehttp"
)

// PrivacyProcess gives one integration test an isolated real journal process.
// Producer keys and receipt history never spill into another test's restore.
type PrivacyProcess struct {
	Endpoint string
	state    string
}

func NewPrivacyProcess(t *testing.T) PrivacyProcess {
	t.Helper()
	state := os.Getenv("MP_FIXTURE_DIR")
	if state == "" {
		t.Fatal("private integration fixture required")
	}
	api, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	health, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer health.Close()
	apiAddress, healthAddress := api.Addr().String(), health.Addr().String()
	_, port, err := net.SplitHostPort(apiAddress)
	if err != nil {
		t.Fatal(err)
	}
	result := PrivacyProcess{Endpoint: "https://localhost:" + port, state: state}
	directory := t.TempDir()
	output, err := os.OpenFile(filepath.Join(directory, "journal.log"), os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	command := exec.Command(filepath.Join(state, "privacy-journal"))
	tls := result.TLS("privacy-journal")
	command.Env = append(os.Environ(), "MP_LISTEN="+apiAddress, "MP_DIAGNOSTICS_ADDR="+healthAddress,
		"MP_JOURNAL_MODE=standalone", "MP_ENVIRONMENT=development", "MP_JOURNAL_REPLICAS_FILE=",
		"MP_JOURNAL_DIR="+filepath.Join(directory, "journal"), "MP_TLS_CERT_FILE="+tls.Certificate,
		"MP_TLS_KEY_FILE="+tls.Key, "MP_TLS_CA_FILE="+tls.CA)
	command.Stdout = output
	command.Stderr = output
	api.Close()
	health.Close()
	if err := command.Start(); err != nil {
		t.Fatal("start isolated journal", err)
	}
	done := make(chan struct{})
	var exitErr error
	go func() { exitErr = command.Wait(); close(done) }()
	t.Cleanup(func() {
		command.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
			if exitErr != nil {
				t.Error("isolated journal exited unsuccessfully")
			}
		case <-time.After(12 * time.Second):
			command.Process.Kill()
			<-done
			t.Error("isolated journal failed graceful shutdown")
		}
	})
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 200 * time.Millisecond}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-done:
			t.Fatal("isolated journal exited before readiness")
		default:
		}
		response, err := client.Get("http://" + healthAddress + "/health/ready")
		if err == nil {
			response.Body.Close()
			if response.StatusCode == http.StatusNoContent {
				return result
			}
		}
		select {
		case <-t.Context().Done():
			t.Fatal("journal startup canceled")
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatal("isolated journal readiness timed out")
	return result
}

func (p PrivacyProcess) TLS(name string) identitytls.Files {
	return identitytls.Files{Certificate: filepath.Join(p.state, "pki", name, "cert.pem"), Key: filepath.Join(p.state, "pki", name, "key.pem"), CA: filepath.Join(p.state, "pki", name, "ca.pem")}
}
func (p PrivacyProcess) Client(t *testing.T, name string) privacysink.Client {
	t.Helper()
	if strings.ContainsAny(name, "/\\.") {
		t.Fatal("invalid fixture identity")
	}
	config, err := identitytls.Client(p.TLS(name), "privacy-journal")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(config)
	t.Cleanup(client.CloseIdleConnections)
	return privacysink.Client{Endpoint: p.Endpoint, HTTP: client}
}
