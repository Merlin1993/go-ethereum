//go:build !unix

package tree

import "os"

// FileBytes is portable. Do not report logical bytes as allocated blocks.
func (s *replayDiskSize) addAllocated(_ os.FileInfo) { s.AllocatedBytes = -1 }
