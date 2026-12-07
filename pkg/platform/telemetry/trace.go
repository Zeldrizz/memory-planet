package telemetry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strings"

	"memoryplanet/platform/correlation"
)

type traceKey struct{}
type Span struct{ TraceID, ID, Parent string }

// Trace IDs derive from the opaque correlation UUID preserved by durable jobs
// and events. Browser supplied traceparent/baggage are not trusted or forwarded.
func Start(ctx context.Context, header string) (context.Context, Span) {
	if correlation.From(ctx) == "" {
		ctx = correlation.With(ctx, "")
	}
	trace := strings.ReplaceAll(correlation.From(ctx), "-", "")
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		panic("secure span ID unavailable")
	}
	span := Span{TraceID: trace, ID: hex.EncodeToString(random[:])}
	parts := strings.Split(header, "-")
	if len(parts) == 4 && parts[0] == "00" && parts[1] == trace && len(parts[2]) == 16 &&
		parts[2] != "0000000000000000" &&
		(parts[3] == "00" || parts[3] == "01") {
		if _, err := hex.DecodeString(parts[2]); err == nil {
			span.Parent = parts[2]
		}
	}
	if parent, ok := ctx.Value(traceKey{}).(Span); ok && span.Parent == "" && parent.TraceID == trace {
		span.Parent = parent.ID
	}
	return context.WithValue(ctx, traceKey{}, span), span
}
func TraceParent(ctx context.Context) string {
	span, ok := ctx.Value(traceKey{}).(Span)
	if !ok {
		_, span = Start(ctx, "")
	}
	return "00-" + span.TraceID + "-" + span.ID + "-01"
}
