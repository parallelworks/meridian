package batch

import (
	"io/fs"
	"syscall"
	"testing"
	"time"
)

// A statInfo is what Lstat says of a file whose status is st.
type statInfo struct{ st syscall.Stat_t }

func (i statInfo) Name() string       { return "x.sock" }
func (i statInfo) Size() int64        { return i.st.Size }
func (i statInfo) Mode() fs.FileMode  { return fs.ModeSocket | 0o600 }
func (i statInfo) ModTime() time.Time { return time.Unix(i.st.Mtim.Unix()) }
func (i statInfo) IsDir() bool        { return false }
func (i statInfo) Sys() any           { return &i.st }

// TestSameSocket checks that a socket bound again at a path, which a
// filesystem such as ext4 gives the inode of the one removed from it, isn't
// taken for the one a relay started with, by when its status last changed;
// and that the same socket, and one of another inode, are told as they are.
func TestSameSocket(t *testing.T) {
	t.Parallel()
	started := statInfo{syscall.Stat_t{Dev: 1, Ino: 42, Ctim: syscall.Timespec{Sec: 100, Nsec: 1}, Mtim: syscall.Timespec{Sec: 100, Nsec: 1}}}
	same := started
	again := started
	again.st.Ctim.Nsec, again.st.Mtim.Nsec = 2, 2
	other := started
	other.st.Ino = 43
	for _, tc := range []struct {
		name string
		now  statInfo
		want bool
	}{
		{"the same socket", same, true},
		{"a socket bound again with its inode", again, false},
		{"a socket of another inode", other, false},
	} {
		if got := sameSocket(started, tc.now); got != tc.want {
			t.Errorf("%s: sameSocket is %v", tc.name, got)
		}
	}
}
