//go:build linux

package dl

import (
	"os"
	"syscall"
	"unsafe"
)

// terminal width in cells, 0 when unknown (piped, not a tty).
// winsize is 4 uint16 (row, col, xpixel, ypixel); only col is read.
func termWidth() int {
	var ws [4]uint16
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, os.Stdout.Fd(), syscall.TIOCGWINSZ, uintptr(unsafe.Pointer(&ws)))
	if errno != 0 || ws[1] == 0 {
		return 0
	}
	return int(ws[1])
}
