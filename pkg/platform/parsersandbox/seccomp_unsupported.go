//go:build !linux || (!amd64 && !arm64)

package parsersandbox

import (
	"fmt"
	"os"
)

func seccompFile() (*os.File, error) {
	return nil, fmt.Errorf("media sandbox requires Linux amd64 or arm64 seccomp policy")
}
