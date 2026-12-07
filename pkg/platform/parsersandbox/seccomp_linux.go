//go:build linux && (amd64 || arm64)

package parsersandbox

import (
	"encoding/binary"
	"os"

	"golang.org/x/sys/unix"
)

// seccompProgram is installed by bubblewrap after namespace/mount setup. It closes
// networking and namespace/kernel-administration interfaces even if a decoder
// is compromised. Threads remain available; additional processes do not.
func seccompProgram() []unix.SockFilter {
	load := func(offset uint32) unix.SockFilter {
		return unix.SockFilter{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: offset}
	}
	eq := func(value uint32, yes, no uint8) unix.SockFilter {
		return unix.SockFilter{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: value, Jt: yes, Jf: no}
	}
	ret := func(value uint32) unix.SockFilter { return unix.SockFilter{Code: unix.BPF_RET | unix.BPF_K, K: value} }
	deny := uint32(unix.SECCOMP_RET_ERRNO) | uint32(unix.EPERM)
	program := []unix.SockFilter{
		load(4),
		eq(sandboxAuditArch, 1, 0),
		ret(unix.SECCOMP_RET_KILL_PROCESS),
		load(0),
	}
	if sandboxAuditArch == unix.AUDIT_ARCH_X86_64 {
		program = append(program,
			unix.SockFilter{Code: unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K, K: 0x40000000, Jf: 1},
			ret(unix.SECCOMP_RET_KILL_PROCESS),
		)
	}
	program = append(program, []unix.SockFilter{
		eq(unix.SYS_CLONE3, 0, 1),
		ret(uint32(unix.SECCOMP_RET_ERRNO) | uint32(unix.ENOSYS)),
		// clone argument zero holds flags on both supported architectures.
		// Only threads within the existing namespaces are permitted.
		eq(unix.SYS_CLONE, 0, 6),
		load(16),
		{Code: unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K, K: unix.CLONE_THREAD, Jt: 1, Jf: 0},
		ret(deny),
		{
			Code: unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K,
			K:    unix.CLONE_NEWNS | unix.CLONE_NEWUSER | unix.CLONE_NEWNET | unix.CLONE_NEWPID | unix.CLONE_NEWIPC | unix.CLONE_NEWUTS | unix.CLONE_NEWCGROUP,
			Jt:   0,
			Jf:   1,
		},
		ret(deny),
		ret(unix.SECCOMP_RET_ALLOW),
		load(0),
	}...)
	blocked := []uint32{
		unix.SYS_SOCKET,
		unix.SYS_SOCKETPAIR,
		unix.SYS_CONNECT,
		unix.SYS_BIND,
		unix.SYS_LISTEN,
		unix.SYS_ACCEPT,
		unix.SYS_ACCEPT4,
		unix.SYS_UNSHARE,
		unix.SYS_SETNS,
		unix.SYS_MOUNT,
		unix.SYS_UMOUNT2,
		unix.SYS_PIVOT_ROOT,
		unix.SYS_MOVE_MOUNT,
		unix.SYS_OPEN_TREE,
		unix.SYS_FSOPEN,
		unix.SYS_FSCONFIG,
		unix.SYS_FSMOUNT,
		unix.SYS_FSPICK,
		unix.SYS_MOUNT_SETATTR,
		unix.SYS_PTRACE,
		unix.SYS_PROCESS_VM_READV,
		unix.SYS_PROCESS_VM_WRITEV,
		unix.SYS_BPF,
		unix.SYS_PERF_EVENT_OPEN,
		unix.SYS_USERFAULTFD,
		unix.SYS_KEYCTL,
		unix.SYS_ADD_KEY,
		unix.SYS_REQUEST_KEY,
		unix.SYS_IO_URING_SETUP,
		unix.SYS_IO_URING_ENTER,
		unix.SYS_IO_URING_REGISTER,
		unix.SYS_REBOOT,
		unix.SYS_KEXEC_LOAD,
		unix.SYS_KEXEC_FILE_LOAD,
		unix.SYS_INIT_MODULE,
		unix.SYS_FINIT_MODULE,
		unix.SYS_DELETE_MODULE,
		unix.SYS_SWAPON,
		unix.SYS_SWAPOFF,
		unix.SYS_CHROOT,
		unix.SYS_OPEN_BY_HANDLE_AT,
	}
	blocked = append(blocked, additionalProcessSyscalls...)
	for _, number := range blocked {
		program = append(program, eq(number, 0, 1), ret(deny))
	}
	program = append(program, ret(unix.SECCOMP_RET_ALLOW))
	return program
}

func seccompFile() (*os.File, error) {
	fd, err := unix.MemfdCreate("memoryplanet-seccomp", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), "memoryplanet-seccomp")
	if err = binary.Write(file, binary.LittleEndian, seccompProgram()); err != nil {
		file.Close()
		return nil, err
	}
	if _, err = file.Seek(0, 0); err != nil {
		file.Close()
		return nil, err
	}
	if _, err = unix.FcntlInt(
		file.Fd(),
		unix.F_ADD_SEALS,
		unix.F_SEAL_SEAL|unix.F_SEAL_SHRINK|unix.F_SEAL_GROW|unix.F_SEAL_WRITE,
	); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}
