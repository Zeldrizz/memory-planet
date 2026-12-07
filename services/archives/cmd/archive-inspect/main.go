// archive-inspect is an offline parser. It is launched only by the namespace
// runner and has no configuration, credentials or service clients.
package main

import (
	"os"

	"memoryplanet/archives/internal/format"
)

func main() {
	if len(os.Args) != 3 && len(os.Args) != 4 {
		os.Exit(64)
	}
	extract := len(os.Args) == 4 && os.Args[3] == "extract"
	if len(os.Args) == 4 && !extract {
		os.Exit(64)
	}
	if _, err := format.Inspect(os.Args[1], os.Args[2], extract); err != nil {
		// Do not expose archive-controlled paths or metadata in process logs.
		os.Exit(65)
	}
}
