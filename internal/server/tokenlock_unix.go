//go:build !windows

package server

import (
	"errors"
	"os"
	"syscall"
)

// errLockBusy is the lock is held by another process. It is distinct from a
// real failure so the caller can wait and retry.
var errLockBusy = errors.New("lock busy")

// lockFile takes an exclusive advisory lock on f. It does not block: a busy
// lock returns errLockBusy so the caller can bound its own wait.
func lockFile(f *os.File) error {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return errLockBusy
	}
	return err
}

// unlockFile releases the lock.
func unlockFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}
