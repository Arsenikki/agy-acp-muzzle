package relay

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// LiveRegistry tracks the active kernel session IDs for a muzzle process
// using a per-process flock-backed registration file so other processes
// pruning conversations never delete live sessions, and crashed processes
// leave no stale locks behind.
type LiveRegistry struct {
	Dir string

	mu       sync.Mutex
	id       string
	lockFile *os.File
	closed   bool
}

// Pruner removes old or oversized Antigravity conversation files in Dir while
// protecting any conversation belonging to a currently live session.
type Pruner struct {
	Dir          string
	LockPath     string
	Retention    time.Duration
	MaxBytes     int64
	LiveSessions func() map[string]bool
	Log          *slog.Logger
	Now          func() time.Time
}

type convPath struct {
	path string
	size int64
}

type convGroup struct {
	id    string
	paths []convPath
	size  int64
	mtime time.Time
	live  bool
}

// RunOnce runs a single age- and size-based pruning pass.
func (p *Pruner) RunOnce(ctx context.Context) {
	if p == nil || p.Dir == "" || (p.Retention <= 0 && p.MaxBytes <= 0) {
		return
	}
	if ctx.Err() != nil {
		return
	}
	log := p.Log
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	nowFn := p.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	if p.LockPath != "" {
		release, locked, err := tryLockFile(p.LockPath)
		if err != nil {
			log.Warn("conversation prune lock failed", "err", err)
			return
		}
		if !locked {
			return
		}
		defer release()
	}

	entries, err := os.ReadDir(p.Dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			log.Debug("pruned conversations", "deleted", 0, "freedBytes", int64(0))
			return
		}
		log.Warn("conversation prune failed", "err", err)
		return
	}

	groups := map[string]*convGroup{}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		id, _, _ := strings.Cut(name, ".")
		if id == "" {
			continue
		}
		fullPath := filepath.Join(p.Dir, name)
		size, mtime, ok := statEntry(entry, fullPath)
		if !ok {
			continue
		}
		g := groups[id]
		if g == nil {
			g = &convGroup{id: id}
			groups[id] = g
		}
		g.paths = append(g.paths, convPath{path: fullPath, size: size})
		g.size += size
		if mtime.After(g.mtime) {
			g.mtime = mtime
		}
	}

	var live map[string]bool
	if p.LiveSessions != nil {
		live = p.LiveSessions()
	}

	now := nowFn()
	var (
		deleted    int
		freed      int64
		removeErrs int
		totalBytes int64
		remaining  []*convGroup
	)

	// Sort groups deterministically before the age pass.
	ordered := make([]*convGroup, 0, len(groups))
	for _, g := range groups {
		g.live = live[g.id]
		ordered = append(ordered, g)
	}
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].id < ordered[j].id
	})

	for _, g := range ordered {
		if p.Retention > 0 && !g.live && now.Sub(g.mtime) > p.Retention {
			if ctx.Err() != nil {
				break
			}
			f, ok := removeGroup(g)
			freed += f
			if ok {
				deleted++
			} else {
				removeErrs++
			}
			continue
		}
		totalBytes += g.size
		remaining = append(remaining, g)
	}

	if p.MaxBytes > 0 && totalBytes > p.MaxBytes && ctx.Err() == nil {
		var candidates []*convGroup
		for _, g := range remaining {
			if !g.live {
				candidates = append(candidates, g)
			}
		}
		sort.Slice(candidates, func(i, j int) bool {
			if !candidates[i].mtime.Equal(candidates[j].mtime) {
				return candidates[i].mtime.Before(candidates[j].mtime)
			}
			return candidates[i].id < candidates[j].id
		})
		for _, g := range candidates {
			if totalBytes <= p.MaxBytes || ctx.Err() != nil {
				break
			}
			f, ok := removeGroup(g)
			freed += f
			totalBytes -= f
			if ok {
				deleted++
			} else {
				removeErrs++
			}
		}
	}

	if deleted > 0 || freed > 0 {
		log.Info("pruned conversations", "deleted", deleted, "freedBytes", freed)
	} else {
		log.Debug("pruned conversations", "deleted", deleted, "freedBytes", freed)
	}
	if removeErrs > 0 {
		log.Warn("conversation prune failed to remove some entries", "failedGroups", removeErrs)
	}
}

func statEntry(entry fs.DirEntry, fullPath string) (int64, time.Time, bool) {
	if !entry.IsDir() {
		info, err := entry.Info()
		if err != nil {
			return 0, time.Time{}, false
		}
		var size int64
		if !info.IsDir() {
			size = info.Size()
		}
		return size, info.ModTime(), true
	}
	var (
		total int64
		mtime time.Time
		seen  bool
	)
	_ = filepath.WalkDir(fullPath, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		seen = true
		if info.ModTime().After(mtime) {
			mtime = info.ModTime()
		}
		if !d.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total, mtime, seen
}

func removeGroup(g *convGroup) (int64, bool) {
	var freed int64
	allOK := true
	for _, p := range g.paths {
		if err := os.RemoveAll(p.path); err != nil {
			allOK = false
			continue
		}
		freed += p.size
	}
	return freed, allOK
}
