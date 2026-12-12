//go:build unix

package workerapisrv

import (
	"math"
	"syscall"
)

// openFiles returns the process's limit on its open files, which Go's
// runtime raised to the system's most for it as it started, or 0 where it
// can't be read.
func openFiles() int {
	var r syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &r); err != nil || r.Cur <= 0 {
		return 0
	}
	return int(min(r.Cur, math.MaxInt32)) //nolint:gosec // at most MaxInt32
}
