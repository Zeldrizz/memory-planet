package events

import (
	"context"
	"errors"
	"testing"
)

func TestRuntimeGuardRequiredBeforeDatabaseOrMessageAccess(t *testing.T) {
	ctx := context.Background()
	if _, err := (Relay{}).Once(ctx); err == nil {
		t.Fatal("missing relay guard accepted")
	}
	if err := (Consumer{}).Process(ctx, nil); err == nil {
		t.Fatal("missing consumer guard accepted")
	}
	closed := errors.New("closed runtime")
	if worked, err := (Relay{Ready: func(context.Context) error { return closed }}).Once(
		ctx,
	); worked ||
		!errors.Is(err, closed) {
		t.Fatal("closed relay progressed", err)
	}
	if err := (Consumer{Store: LocalInbox{Check: func(context.Context) error { return closed }}}).Process(
		ctx,
		nil,
	); !errors.Is(
		err,
		closed,
	) {
		t.Fatal("closed consumer inspected or acknowledged a message", err)
	}
}
