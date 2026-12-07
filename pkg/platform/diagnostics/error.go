// Package diagnostics classifies errors without serializing their messages.
// Error strings may contain DSNs, signed URLs, SQL values and private filenames.
package diagnostics

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/textproto"
	"os/exec"
	"syscall"
)

// Cause retains machine-readable failure details across wrappers. Unknown errors
// deliberately expose types only; caller event and request/job IDs supply context.
func Cause(err error) slog.Attr {
	kind := "internal"
	fields := []any{"type", fmt.Sprintf("%T", err)}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		kind = "deadline"
	case errors.Is(err, context.Canceled):
		kind = "canceled"
	case errors.Is(err, io.ErrUnexpectedEOF):
		kind = "truncated_stream"
	case errors.Is(err, io.EOF):
		kind = "end_of_stream"
	case errors.Is(err, syscall.ECONNREFUSED):
		kind = "connection_refused"
	case errors.Is(err, syscall.ECONNRESET):
		kind = "connection_reset"
	case errors.Is(err, syscall.ENOSPC):
		kind = "disk_full"
	case errors.Is(err, syscall.EACCES):
		kind = "permission_denied"
	}
	var database interface{ SQLState() string }
	if errors.As(err, &database) {
		kind = "database"
		state := database.SQLState()
		if validSQLState(state) {
			fields = append(fields, "sqlstate", state)
		}
	}
	var network net.Error
	if errors.As(err, &network) {
		fields = append(fields, "timeout", network.Timeout())
		if kind == "internal" {
			kind = "network"
		}
	}
	var cert x509.UnknownAuthorityError
	if errors.As(err, &cert) {
		kind = "tls_unknown_authority"
	}
	var smtp *textproto.Error
	if errors.As(err, &smtp) {
		kind = "smtp"
		fields = append(fields, "status", smtp.Code)
	}
	var response interface{ HTTPStatusCode() int }
	if errors.As(err, &response) {
		kind = "upstream_http"
		code := response.HTTPStatusCode()
		if code >= 100 && code <= 599 {
			fields = append(fields, "status", code)
		}
	}
	var process *exec.ExitError
	if errors.As(err, &process) {
		kind = "subprocess"
		fields = append(fields, "exit_code", process.ExitCode())
	}
	// Preserve wrapper types without calling Error() or exposing their fields.
	chain := []string{}
	current := err
	for depth := 0; current != nil && depth < 8; depth++ {
		chain = append(chain, fmt.Sprintf("%T", current))
		current = errors.Unwrap(current)
	}
	fields = append(fields, "kind", kind, "chain", chain)
	return slog.Group("cause", fields...)
}

func validSQLState(value string) bool {
	if len(value) != 5 {
		return false
	}
	for _, r := range value {
		if !(r >= '0' && r <= '9' || r >= 'A' && r <= 'Z') {
			return false
		}
	}
	return true
}
