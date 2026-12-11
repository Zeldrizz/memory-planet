package publicapi

import (
	"context"
	"errors"
	"fmt"
	"net"
)

type ErrorKind string

const (
	NotAuthenticated     ErrorKind = "not_authenticated"
	InvalidConfiguration ErrorKind = "invalid_configuration"
	InvalidRequest       ErrorKind = "invalid_request"
	Unavailable          ErrorKind = "unavailable"
	Deadline             ErrorKind = "deadline"
	Canceled             ErrorKind = "canceled"
	Status               ErrorKind = "unexpected_status"
	InvalidResponse      ErrorKind = "invalid_response"
	WrongAccount         ErrorKind = "wrong_account"
)

// Error deliberately excludes URLs, cookies, passwords, signed query strings
// and response bodies. It is safe to use in the prober's bounded diagnostics.
type Error struct {
	Kind   ErrorKind
	Status int
}

func (e *Error) Error() string {
	return fmt.Sprintf("public API %s (status %d)", e.Kind, e.Status)
}

func networkError(ctx context.Context, err error) error {
	kind := Unavailable
	var timeout net.Error
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		kind = Canceled
	case errors.Is(ctx.Err(), context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		kind = Deadline
	}
	return &Error{Kind: kind}
}
