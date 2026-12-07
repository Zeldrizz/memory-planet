// Package fault defines safe application errors independently of HTTP or storage.
package fault

import "errors"

type Error struct {
	Code   string
	Fields map[string]string
	Cause  error
}

func (e *Error) Error() string            { return e.Code }
func (e *Error) Unwrap() error            { return e.Cause }
func New(code string) error               { return &Error{Code: code} }
func Wrap(code string, cause error) error { return &Error{Code: code, Cause: cause} }
func Invalid(field, reason string) error {
	return &Error{Code: "validation_failed", Fields: map[string]string{field: reason}}
}

func Code(err error) string {
	var target *Error
	if errors.As(err, &target) {
		return target.Code
	}
	return "internal_error"
}
