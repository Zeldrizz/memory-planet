//go:build linux && arm64

package parsersandbox

import "golang.org/x/sys/unix"

const sandboxAuditArch = unix.AUDIT_ARCH_AARCH64

var additionalProcessSyscalls = []uint32{}
