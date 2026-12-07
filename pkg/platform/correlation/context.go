// Package correlation carries an opaque diagnostic ID, never user input or PII.
package correlation

import (
	"context"

	"github.com/google/uuid"
)

type key struct{}

func With(ctx context.Context, id string) context.Context {
	value, err := uuid.Parse(id)
	if err != nil || value == uuid.Nil {
		value = uuid.New()
	}
	id = value.String()
	return context.WithValue(ctx, key{}, id)
}

func From(ctx context.Context) string { value, _ := ctx.Value(key{}).(string); return value }
