//go:build unix

// Port leases: what keeps the probe allocators of the torx processes on one
// host from handing out the same port.
//
// A probe allocator finds a free port by binding port 0 and closing the
// listener, and the port then stays free, as far as the kernel knows, until
// the service it is for binds it. Another allocator probing meanwhile, such
// as the worker of a parallel job or of another run, can be offered the same
// port. So a probe allocator leases each port it hands out, with a lock on
// a file named for the port under the temporary directory, and hands out no
// port another allocator holds the lease on.

package torx

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

// portLeaseDir is the directory, under scratchRoot, that holds the host's
// port leases.
const portLeaseDir = "ports"

// maxPortLeaseRounds bounds how many times acquirePortLease opens a port's
// file again because the file it locked was removed meanwhile. Each round
// needs another process to let the port go or take it in between, so
// running out says the port is contended, which is as good as leased.
const maxPortLeaseRounds = 10

// errPortLeased says another allocator, in this process or another, holds
// the lease on a port.
var errPortLeased = errors.New("port is leased by another allocator")

// portLease is a port held against every other probe allocator on the
// host: an exclusive flock on $TMPDIR/torx/ports/<port>. The lease is the
// lock, not the file. It lasts until it is released or its file is closed,
// which the kernel does when the process ends. A file whose lock no one
// holds was left by a process that ended without releasing it; the next
// lease of its port takes it over, and reapPortLeases removes it.
//
// Two leases in one process exclude each other as two in different
// processes do, since each has an open file of its own and a flock belongs
// to the open file.
type portLease struct {
	path string
	f    *os.File
}

// portLeasesDir returns the directory of the host's port leases.
func portLeasesDir() string {
	return filepath.Join(os.TempDir(), scratchRoot, portLeaseDir)
}

// acquirePortLease takes the host's lease on port, or fails with
// errPortLeased when another allocator holds it.
func acquirePortLease(port int) (*portLease, error) {
	dir := portLeasesDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("port leases: %w", err)
	}
	l, err := lockPortLease(filepath.Join(dir, strconv.Itoa(port)), true)
	if err != nil && !errors.Is(err, errPortLeased) {
		return nil, fmt.Errorf("port leases: %w", err)
	}
	return l, err
}

// lockPortLease takes the lease whose file is path, creating the file when
// create is set; without it, a lease with no file fails with
// fs.ErrNotExist. It fails with errPortLeased when another allocator holds
// the lease.
func lockPortLease(path string, create bool) (*portLease, error) {
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE
	}
	for range maxPortLeaseRounds {
		// The file is opened close-on-exec, as os.OpenFile always does, and
		// os/exec gives a child only the files it is handed: a process a
		// service starts must never share the lock, which would keep the
		// port leased for as long as that process lived.
		f, err := os.OpenFile(path, flags, 0o644)
		if err != nil {
			return nil, err
		}
		if err := tryLock(f); err != nil {
			_ = f.Close()
			if errors.Is(err, syscall.EWOULDBLOCK) {
				return nil, errPortLeased
			}
			return nil, &fs.PathError{Op: "flock", Path: path, Err: err}
		}
		// A holder letting the port go removes the file while it still holds
		// the lock. If it did so between this open and this lock, the lock is
		// on a file no one can find any more, and another allocator may
		// already have made a new one and locked that: only a lock on the
		// file now at path is the lease, so go round again.
		held, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		at, err := os.Stat(path)
		if err == nil && os.SameFile(held, at) {
			return &portLease{path: path, f: f}, nil
		}
		_ = f.Close()
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	return nil, errPortLeased
}

// tryLock takes an exclusive flock on f, failing with EWOULDBLOCK at once
// rather than waiting when another open file holds one.
func tryLock(f *os.File) error {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

// release gives the lease up. The file goes while the lock is still held:
// were the lock let go of first, another allocator could take the lease in
// between, and the remove would then take its file from under it.
func (l *portLease) release() {
	_ = os.Remove(l.path)
	_ = l.f.Close()
}

// reapPortLeases removes the lease files no process holds, left by
// processes that ended without releasing them: workers that were killed.
// Taking the lease is what tells a file no one holds, so this is safe
// beside allocators taking and releasing leases of their own: a lease that
// is held is left alone, and one an allocator takes meanwhile is the
// allocator's.
func reapPortLeases() {
	dir := portLeasesDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil || !e.Type().IsRegular() {
			continue
		}
		if l, err := lockPortLease(filepath.Join(dir, e.Name()), false); err == nil {
			l.release()
		}
	}
}
