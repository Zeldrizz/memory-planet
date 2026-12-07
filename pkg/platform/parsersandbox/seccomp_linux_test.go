//go:build linux && (amd64 || arm64)

package parsersandbox

import (
	"encoding/binary"
	"testing"

	"golang.org/x/sys/unix"
)

// Interpret the emitted cBPF program, including branches and syscall arguments.
// The same assertions compile for each ABI using its native syscall constants.
func decision(t *testing.T, arch, syscall uint32, flags uint64) uint32 {
	t.Helper()
	data := make([]byte, 64)
	binary.LittleEndian.PutUint32(data[0:], syscall)
	binary.LittleEndian.PutUint32(data[4:], arch)
	binary.LittleEndian.PutUint64(data[16:], flags)
	var accumulator uint32
	program := seccompProgram()
	for pc := 0; pc < len(program); pc++ {
		instruction := program[pc]
		switch instruction.Code {
		case unix.BPF_LD | unix.BPF_W | unix.BPF_ABS:
			accumulator = binary.LittleEndian.Uint32(data[instruction.K:])
		case unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K:
			if accumulator == instruction.K {
				pc += int(instruction.Jt)
			} else {
				pc += int(instruction.Jf)
			}
		case unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K:
			if accumulator&instruction.K != 0 {
				pc += int(instruction.Jt)
			} else {
				pc += int(instruction.Jf)
			}
		case unix.BPF_RET | unix.BPF_K:
			return instruction.K
		default:
			t.Fatalf("unexpected BPF instruction: %d", instruction.Code)
		}
	}
	t.Fatal("program has no terminal decision")
	return 0
}

func TestSeccompPolicy(t *testing.T) {
	deny := uint32(unix.SECCOMP_RET_ERRNO) | uint32(unix.EPERM)
	for _, syscall := range []uint32{unix.SYS_SOCKET, unix.SYS_SOCKETPAIR, unix.SYS_CONNECT, unix.SYS_UNSHARE, unix.SYS_SETNS, unix.SYS_MOUNT, unix.SYS_PTRACE, unix.SYS_BPF, unix.SYS_IO_URING_SETUP} {
		if decision(t, sandboxAuditArch, syscall, 0) != deny {
			t.Fatalf("dangerous syscall %d allowed", syscall)
		}
	}
	for _, syscall := range additionalProcessSyscalls {
		if decision(t, sandboxAuditArch, syscall, 0) != deny {
			t.Fatalf("process syscall %d allowed", syscall)
		}
	}
	if decision(t, sandboxAuditArch, unix.SYS_CLONE, uint64(unix.SIGCHLD)) != deny {
		t.Fatal("non-thread clone allowed")
	}
	for _, namespace := range []uint64{unix.CLONE_NEWNS, unix.CLONE_NEWUSER, unix.CLONE_NEWNET, unix.CLONE_NEWPID, unix.CLONE_NEWIPC, unix.CLONE_NEWUTS, unix.CLONE_NEWCGROUP} {
		if decision(t, sandboxAuditArch, unix.SYS_CLONE, namespace|unix.CLONE_THREAD) != deny {
			t.Fatal("clone namespace escape allowed")
		}
	}
	if decision(t, sandboxAuditArch, unix.SYS_CLONE, unix.CLONE_THREAD|unix.CLONE_VM) != unix.SECCOMP_RET_ALLOW {
		t.Fatal("decoder threads blocked")
	}
	if decision(t, sandboxAuditArch, unix.SYS_CLONE3, 0) != uint32(unix.SECCOMP_RET_ERRNO)|uint32(unix.ENOSYS) {
		t.Fatal("clone3 must force fallback to filtered clone")
	}
	if decision(t, sandboxAuditArch, unix.SYS_READ, 0) != unix.SECCOMP_RET_ALLOW {
		t.Fatal("ordinary file read blocked")
	}
	if decision(t, 0, unix.SYS_READ, 0) != unix.SECCOMP_RET_KILL_PROCESS {
		t.Fatal("unexpected ABI allowed")
	}
	if sandboxAuditArch == unix.AUDIT_ARCH_X86_64 && decision(t, sandboxAuditArch, 0x40000000|unix.SYS_READ, 0) != unix.SECCOMP_RET_KILL_PROCESS {
		t.Fatal("x32 ABI allowed")
	}
}
