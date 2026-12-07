package restorecli

import "errors"

// Failure names a safe, finite operator stage; it never serializes SQL or keys.
type Failure struct {
	Stage string
	Err   error
}

func (f *Failure) Error() string { return "restore failed at " + f.Stage }
func (f *Failure) Unwrap() error { return f.Err }
func FailureStage(err error) string {
	var failure *Failure
	if errors.As(err, &failure) {
		return failure.Stage
	}
	return "unknown"
}
