package diagnostics

import (
	"io"
	"log/slog"
)

// NewLogger writes one JSON object per line using the shared application schema.
func NewLogger(output io.Writer, serviceName string) *slog.Logger {
	handler := slog.NewJSONHandler(output, &slog.HandlerOptions{
		ReplaceAttr: func(groups []string, attr slog.Attr) slog.Attr {
			if len(groups) != 0 {
				return attr
			}

			switch attr.Key {
			case slog.TimeKey:
				attr.Key = "timestamp"
				attr.Value = slog.TimeValue(attr.Value.Time().UTC())
			case slog.MessageKey:
				attr.Key = "message"
			}

			return attr
		},
	})

	return slog.New(handler).With("service.name", serviceName)
}
