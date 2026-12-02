//go:build unix

package relay

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// Set records the currently active kernel session IDs for this process.
// It acquires an exclusive flock on a per-instance lock file on first call and
// writes the session ID list atomically to the matching JSON file.
func (r *LiveRegistry) Set(ids []string) error {
	if r == nil || r.Dir == "" {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	if ids == nil {
		ids = []string{}
	}
	data, err := json.Marshal(ids)
	if err != nil {
		return err
	}
	if r.lockFile != nil {
		return writeFileAtomic(filepath.Join(r.Dir, r.id+".json"), data)
	}
	if err := os.MkdirAll(r.Dir, 0o700); err != nil {
		return err
	}
	if r.id == "" {
		r.id = fmt.Sprintf("%d-%s", os.Getpid(), newPlaceholder())
	}
	f, err := os.CreateTemp(r.Dir, ".tmp-lock-*")
	if err != nil {
		return err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		_ = os.Remove(f.Name())
		return err
	}
	jsonPath := filepath.Join(r.Dir, r.id+".json")
	if err := writeFileAtomic(jsonPath, data); err != nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
		_ = os.Remove(f.Name())
		return err
	}
	lockPath := filepath.Join(r.Dir, r.id+".lock")
	if err := os.Rename(f.Name(), lockPath); err != nil {
		_ = os.Remove(jsonPath)
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
		_ = os.Remove(f.Name())
		return err
	}
	r.lockFile = f
	return nil
}

// Close releases the process's flock and removes its live registration files.
func (r *LiveRegistry) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	if r.lockFile == nil {
		return nil
	}
	_ = os.Remove(filepath.Join(r.Dir, r.id+".json"))
	_ = os.Remove(filepath.Join(r.Dir, r.id+".lock"))
	_ = syscall.Flock(int(r.lockFile.Fd()), syscall.LOCK_UN)
	err := r.lockFile.Close()
	r.lockFile = nil
	return err
}

// Active returns all live kernel session IDs across all running muzzle
// processes in Dir, cleaning up any stale registration files left by crashed
// processes whose flocks are no longer held.
func (r *LiveRegistry) Active() map[string]bool {
	out := map[string]bool{}
	if r == nil || r.Dir == "" {
		return out
	}
	entries, err := os.ReadDir(r.Dir)
	if err != nil {
		return out
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".lock") {
			continue
		}
		id := strings.TrimSuffix(name, ".lock")
		lockPath := filepath.Join(r.Dir, name)
		jsonPath := filepath.Join(r.Dir, id+".json")
		f, err := os.OpenFile(lockPath, os.O_RDWR, 0)
		if err != nil {
			continue
		}
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			// Owning process is gone; clean up stale files while holding the lock.
			_ = os.Remove(jsonPath)
			_ = os.Remove(lockPath)
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
			continue
		}
		_ = f.Close()
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			continue
		}
		data, err := os.ReadFile(jsonPath)
		if err != nil {
			continue
		}
		var ids []string
		if json.Unmarshal(data, &ids) != nil {
			continue
		}
		for _, sid := range ids {
			if sid != "" {
				out[sid] = true
			}
		}
	}
	return out
}

func tryLockFile(path string) (func(), bool, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, false, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, false, err
	}
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
	}, true, nil
}
