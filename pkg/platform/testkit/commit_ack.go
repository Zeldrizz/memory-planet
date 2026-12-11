//go:build integration

package testkit

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// CommitACKProxy forwards the real PostgreSQL wire protocol. It cuts one
// client connection only after PostgreSQL returns CommandComplete(COMMIT)
// for a transaction containing the selected statement. No SQL or credentials
// are retained or printed. It is restricted to the private loopback fixture.
type CommitACKProxy struct {
	DSN     string
	Dropped <-chan struct{}
	// Set before Arm. The callback runs after the real backend COMMIT and
	// before cutting its response, for deterministic replacement-worker races.
	AfterCommit func()

	ctx                  context.Context
	endpoint             string
	statement            string
	serverTLS, clientTLS *tls.Config
	committed            chan struct{}
	armed                atomic.Bool
	cut                  atomic.Bool
	connections          sync.Map
	workers              sync.WaitGroup
}

func (p *CommitACKProxy) Arm() { p.armed.Store(true) }

func CutCommitACK(t *testing.T, dsn, statement string) *CommitACKProxy {
	t.Helper()
	endpoint, err := url.Parse(dsn)
	directory := os.Getenv("MP_FIXTURE_DIR")
	if err != nil || directory == "" || endpoint.Scheme != "postgresql" || endpoint.Hostname() != "127.0.0.1" || endpoint.Query().Get("sslmode") != "verify-full" || statement == "" {
		t.Fatal("private TLS loopback fixture and transaction statement required")
	}
	keypair, err := tls.LoadX509KeyPair(filepath.Join(directory, "pki/postgres/cert.pem"), filepath.Join(directory, "pki/postgres/key.pem"))
	if err != nil {
		t.Fatal("fixture PostgreSQL certificate unavailable")
	}
	pem, err := os.ReadFile(filepath.Join(directory, "pki/postgres/ca.pem"))
	if err != nil {
		t.Fatal("fixture CA unavailable")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("invalid fixture CA")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	committed := make(chan struct{})
	p := &CommitACKProxy{ctx: ctx, endpoint: endpoint.Host, statement: statement, committed: committed, Dropped: committed,
		serverTLS: &tls.Config{Certificates: []tls.Certificate{keypair}, MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13},
		clientTLS: &tls.Config{RootCAs: roots, ServerName: endpoint.Hostname(), MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13},
	}
	advertised := *endpoint
	advertised.Host = listener.Addr().String()
	p.DSN = advertised.String()
	p.workers.Go(func() {
		for {
			front, err := listener.Accept()
			if err != nil {
				return
			}
			p.connections.Store(front, true)
			p.workers.Go(func() { p.serve(front) })
		}
	})
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		p.connections.Range(func(key, value any) bool { _ = key.(net.Conn).Close(); return true })
		p.workers.Wait()
	})
	return p
}

func (p *CommitACKProxy) serve(front net.Conn) {
	defer p.connections.Delete(front)
	defer front.Close()
	back, err := net.DialTimeout("tcp", p.endpoint, 3*time.Second)
	if err != nil {
		return
	}
	p.connections.Store(back, true)
	defer p.connections.Delete(back)
	defer back.Close()
	_ = front.SetDeadline(time.Now().Add(5 * time.Second))
	_ = back.SetDeadline(time.Now().Add(5 * time.Second))
	first := make([]byte, 8)
	if _, err = io.ReadFull(front, first); err != nil {
		return
	}
	if _, err = back.Write(first); err != nil {
		return
	}
	if binary.BigEndian.Uint32(first[4:]) == 80877102 {
		rest := make([]byte, 8)
		if _, err = io.ReadFull(front, rest); err == nil {
			_, _ = back.Write(rest)
		}
		return
	}
	if binary.BigEndian.Uint32(first[:4]) != 8 || binary.BigEndian.Uint32(first[4:]) != 80877103 {
		return
	}
	reply := make([]byte, 1)
	if _, err = io.ReadFull(back, reply); err != nil || reply[0] != 'S' {
		return
	}
	if _, err = front.Write(reply); err != nil {
		return
	}
	left, right := tls.Server(front, p.serverTLS), tls.Client(back, p.clientTLS)
	if left.HandshakeContext(p.ctx) != nil || right.HandshakeContext(p.ctx) != nil {
		return
	}
	// The exact same server certificate on both TLS legs preserves
	// tls-server-end-point SCRAM-PLUS channel binding.
	startup, err := pgStartup(left)
	if err != nil {
		return
	}
	if _, err = right.Write(startup); err != nil {
		return
	}
	_ = front.SetDeadline(time.Time{})
	_ = back.SetDeadline(time.Time{})
	p.relay(front, back, left, right)
}

func (p *CommitACKProxy) relay(front, back net.Conn, left, right *tls.Conn) {
	var pending atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer front.Close()
		defer back.Close()
		p.forwardClient(left, right, &pending)
	}()
	defer func() { _ = front.Close(); _ = back.Close(); <-done }()
	for {
		message, err := pgFrame(right)
		if err != nil {
			return
		}
		if message[0] == 'C' && bytes.Equal(message[5:], []byte("COMMIT\x00")) && pending.Load() && p.armed.CompareAndSwap(true, false) {
			if p.AfterCommit != nil {
				p.AfterCommit()
			}
			if p.cut.CompareAndSwap(false, true) {
				close(p.committed)
			}
			return
		}
		if _, err = left.Write(message); err != nil {
			return
		}
	}
}
func (p *CommitACKProxy) forwardClient(left, right *tls.Conn, pending *atomic.Bool) {
	matched := false
	for {
		message, err := pgFrame(left)
		if err != nil {
			return
		}
		sql := pgStatement(message)
		if strings.EqualFold(strings.TrimSpace(sql), "begin") {
			matched = false
		}
		if strings.Contains(sql, p.statement) {
			matched = true
		}
		if strings.EqualFold(strings.TrimSpace(sql), "commit") {
			pending.Store(matched && p.armed.Load())
		}
		if _, err = right.Write(message); err != nil {
			return
		}
	}
}

func pgStartup(reader io.Reader) ([]byte, error) {
	size := make([]byte, 4)
	if _, err := io.ReadFull(reader, size); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint32(size))
	if n < 8 || n > 65536 {
		return nil, errors.New("invalid fixture startup frame")
	}
	message := make([]byte, n)
	copy(message, size)
	_, err := io.ReadFull(reader, message[4:])
	return message, err
}
func pgFrame(reader io.Reader) ([]byte, error) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(reader, header); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint32(header[1:]))
	if n < 4 || n > 16<<20 {
		return nil, errors.New("invalid fixture protocol frame")
	}
	message := make([]byte, n+1)
	copy(message, header)
	_, err := io.ReadFull(reader, message[5:])
	return message, err
}
func pgStatement(message []byte) string {
	payload := message[5:]
	switch message[0] {
	case 'P':
		end := bytes.IndexByte(payload, 0)
		if end < 0 {
			return ""
		}
		payload = payload[end+1:]
	case 'Q':
	default:
		return ""
	}
	end := bytes.IndexByte(payload, 0)
	if end < 0 {
		return ""
	}
	return string(payload[:end])
}
