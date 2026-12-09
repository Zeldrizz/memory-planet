package shards

import (
	"context"
	"errors"
	"time"
)

// ErrAdmissionRejected is returned only when the router rejects a SQL root
// before Begin. It remains compatible with ErrBusy classification, while a
// generic ErrBusy can also describe application work already in progress.
var ErrAdmissionRejected error = &rejectedAdmission{}

type rejectedAdmission struct{}

func (*rejectedAdmission) Error() string { return "database transaction admission rejected" }
func (*rejectedAdmission) Unwrap() error { return ErrBusy }

// IsAdmissionRejected proves that every leaf is a pre-transaction rejection.
// A mixed joined failure may include an uncertain COMMIT and is not retryable.
func IsAdmissionRejected(err error) bool { return admissionRejection(err, 0) }

func admissionRejection(err error, depth int) bool {
	if err == nil || depth >= 16 {
		return false
	}
	if err == ErrAdmissionRejected {
		return true
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !admissionRejection(child, depth+1) {
				return false
			}
		}
		return true
	}
	return admissionRejection(errors.Unwrap(err), depth+1)
}

// RetryAdmission retries only an unstarted root within the caller's existing
// deadline. It does not retry SQL failures, route fences or unknown COMMITs.
func RetryAdmission(ctx context.Context, execute func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, bounded := ctx.Deadline(); !bounded || execute == nil {
		return errors.New("admission retry requires a deadline and operation")
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := execute(ctx)
		if !IsAdmissionRejected(err) {
			return err
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(err, ctx.Err())
		case <-timer.C:
		}
	}
}
