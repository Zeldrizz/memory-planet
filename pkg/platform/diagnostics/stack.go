package diagnostics

import (
	"log/slog"
	"path/filepath"
	"runtime"
)

// Stack records code locations only. Unlike debug.Stack it never includes
// argument values, which may contain credentials or private application data.
func Stack() slog.Attr {
	var pcs [24]uintptr
	count := runtime.Callers(2, pcs[:])
	frames := runtime.CallersFrames(pcs[:count])
	locations := make([]map[string]any, 0, count)
	for {
		frame, more := frames.Next()
		locations = append(
			locations,
			map[string]any{"function": frame.Function, "file": filepath.Base(frame.File), "line": frame.Line},
		)
		if !more {
			break
		}
	}
	return slog.Any("stack", locations)
}
