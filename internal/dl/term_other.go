//go:build !linux

package dl

// no tty size probe off linux.
func termWidth() int { return 0 }
