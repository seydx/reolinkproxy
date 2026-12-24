package baichuan

import (
	"syscall"
)

const (
	minReceiveWait = 4 << 10
	maxReceiveWait = 64 << 10
)

// setReceiveWait makes the next read of a TCP connection wait for n bytes. It
// reports whether the limit is in place.
func setReceiveWait(transport any, n int) bool {
	conn, ok := transport.(syscall.Conn)
	if !ok {
		return false
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return false
	}

	var setErr error
	err = raw.Control(func(fd uintptr) {
		setErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVLOWAT, n)
	})
	return err == nil && setErr == nil
}
