package dl

import (
	"fmt"
	"os"
	"syscall"
)

func diskFree(path string) (avail, total int64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	bs := int64(st.Bsize)
	return int64(st.Bavail) * bs, int64(st.Blocks) * bs, nil
}

func spaceHeadroom(size int64) int64 { return max(size/100, 32<<20) }

func spaceCheck(avail, total, size, havePart int64) (need int64, refuse, warn bool) {
	need = size - havePart
	if need < 0 {
		need = 0
	}
	if need == 0 {
		return 0, false, false
	}
	if avail < need+spaceHeadroom(size) {
		return need, true, false
	}
	// 1% of the disk, at least 128mb
	if avail-need < max(total/100, 128<<20) {
		return need, false, true
	}
	return need, false, false
}

func checkDisk(cfg *Config, dir, name, partPath string, size int64) error {
	if size <= 0 {
		return nil
	}
	avail, total, err := diskFree(dir)
	if err != nil {
		return nil
	}
	have := int64(0)
	if fi, err := os.Stat(partPath); err == nil {
		have = fi.Size()
	}
	need, refuse, warn := spaceCheck(avail, total, size, have)
	switch {
	case refuse:
		return fmt.Errorf("not enough disk space for %s: %s free, %s needed",
			name, humanBytes(float64(avail)),
			humanBytes(float64(need)+float64(spaceHeadroom(size))))
	case warn:
		msg := "⚠️ disk almost full"
		if cfg.Color {
			msg = colorYellow + msg + colorReset
		}
		cfg.infof("%s (%s left after download)", msg, humanBytes(float64(avail-need)))
	}
	return nil
}
