//go:build !unix

package workerapisrv

// openFiles returns 0: the process's limit on its open files isn't known
// on this system.
func openFiles() int { return 0 }
