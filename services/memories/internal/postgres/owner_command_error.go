package postgres

import (
	"errors"
	"log/slog"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// A bounded phase identifies the failed boundary without serializing command
// IDs, SQL values, encrypted payloads or database connection strings.
type ownerCommandFailure struct {
	phase   string
	cause   error
	release error
}

func (e *ownerCommandFailure) Error() string { return "owner command " + e.phase + " failed" }
func (e *ownerCommandFailure) Unwrap() []error {
	if e.release != nil {
		return []error{e.cause, e.release}
	}
	return []error{e.cause}
}
func logOwnerCommandFailure(logger *slog.Logger, err error) {
	event := logger.With("error_code", fault.Code(err))
	var failure *ownerCommandFailure
	if errors.As(err, &failure) {
		event = event.With("phase", failure.phase, "lease_release_failed", failure.release != nil,
			"admission_busy", errors.Is(failure.cause, shards.ErrBusy),
			"route_unavailable", errors.Is(failure.cause, shards.ErrRouteUnavailable), diagnostics.Cause(failure.cause))
		if failure.release != nil {
			event = event.With(slog.Group("lease_release", diagnostics.Cause(failure.release)))
		}
	} else {
		event = event.With(diagnostics.Cause(err))
	}
	event.Warn("owner command retry")
}
