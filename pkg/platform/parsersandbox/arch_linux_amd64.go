//go:build linux && amd64

package parsersandbox

import "golang.org/x/sys/unix"

const sandboxAuditArch = unix.AUDIT_ARCH_X86_64

// ARM64 has no separate fork or vfork syscall; non-thread clone is blocked in
// the shared filter on both architectures.
var additionalProcessSyscalls = []uint32{unix.SYS_FORK, unix.SYS_VFORK}
