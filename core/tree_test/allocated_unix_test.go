//go:build unix

package tree

import (
	"os"
	"syscall"
)

func (s *replayDiskSize) addAllocated(info os.FileInfo) {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		s.AllocatedBytes += st.Blocks * 512
	}
}
