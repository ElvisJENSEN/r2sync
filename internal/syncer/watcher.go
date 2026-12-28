package syncer

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"syncfiles/internal/state"
)

const (
	defaultSettleWindow    = 3 * time.Second
	maxWatcherTickInterval = 250 * time.Millisecond
	minWatcherTickInterval = 10 * time.Millisecond
)

type dirtyFileEntry struct {
	relPath     string
	fullPath    string
	size        int64
	modTime     time.Time
	stableSince time.Time
	order       uint64
}

type settledFileSnap struct {
	size    int64
	modTime time.Time
}

// SettlingWatcher recursively watches a sync root using fsnotify and tracks per-file
// size/mtime stability across SettleWindow before marking new files settled.
type SettlingWatcher struct {
	root         string
	settleWindow time.Duration
	tickInterval time.Duration
	store        *state.Store
	fsWatcher    *fsnotify.Watcher
	onChanged    func()
	onSettled    func(relPaths []string)

	mu           sync.Mutex
	dirty        map[string]*dirtyFileEntry
	knownSettled map[string]settledFileSnap
	dirtySeq     uint64

	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
}

// NewSettlingWatcher starts an fsnotify-backed recursive directory watcher on syncRoot.
func NewSettlingWatcher(
	syncRoot string,
	settleWindow time.Duration,
	tickInterval time.Duration,
	store *state.Store,
	onChanged func(),
	onSettled func(relPaths []string),
) (*SettlingWatcher, error) {
	trimmed := strings.TrimSpace(syncRoot)
	if trimmed == "" {
		return nil, errors.New("syncRoot is empty")
	}
	root := filepath.Clean(trimmed)
	st, err := os.Stat(root)
	if err != nil {
		return nil, fmt.Errorf("stat watched root %q: %w", root, err)
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("watched root %q is not a directory", root)
	}

	if settleWindow <= 0 {
		settleWindow = defaultSettleWindow
	}
	if tickInterval <= 0 {
		tickInterval = settleWindow / 4
		if tickInterval > maxWatcherTickInterval {
			tickInterval = maxWatcherTickInterval
		}
		if tickInterval < minWatcherTickInterval {
			tickInterval = minWatcherTickInterval
		}
	}

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("create fsnotify watcher: %w", err)
	}

	w := &SettlingWatcher{
		root:         root,
		settleWindow: settleWindow,
		tickInterval: tickInterval,
		store:        store,
		fsWatcher:    fsw,
		onChanged:    onChanged,
		onSettled:    onSettled,
		dirty:        make(map[string]*dirtyFileEntry),
		knownSettled: make(map[string]settledFileSnap),
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}

	// Watch root and all existing subdirectories; record pre-existing files as already settled.
	if err := w.watchDirTree(root, false); err != nil {
		_ = fsw.Close()
		return nil, err
	}

	go w.run()
	return w, nil
}

// CheckWriting reports whether relPath is currently actively being written/settling.
// If a brand-new or modified file is observed by a directory scan before fsnotify delivers
// its kernel event, CheckWriting immediately registers it in dirty so its status never
// flickers from "pending" -> "writing" -> "pending".
func (w *SettlingWatcher) CheckWriting(relPath, fullPath string, info os.FileInfo) bool {
	if w == nil || info == nil {
		return false
	}
	cleanRel, err := cleanRelSlashPath(relPath)
	if err != nil {
		return false
	}
	if w.store != nil {
		if _, inStore := w.store.GetFile(w.root, cleanRel); inStore {
			return false
		}
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if _, isDirty := w.dirty[cleanRel]; isDirty {
		return true
	}
	if snap, ok := w.knownSettled[cleanRel]; ok {
		if snap.size == info.Size() && snap.modTime.Equal(info.ModTime()) {
			return false
		}
		delete(w.knownSettled, cleanRel)
	}

	w.dirtySeq++
	w.dirty[cleanRel] = &dirtyFileEntry{
		relPath:     cleanRel,
		fullPath:    fullPath,
		size:        info.Size(),
		modTime:     info.ModTime(),
		stableSince: time.Now(),
		order:       w.dirtySeq,
	}
	return true
}

// Close stops the background watcher loop and closes the underlying fsnotify handle.
func (w *SettlingWatcher) Close() error {
	if w == nil {
		return nil
	}
	var closeErr error
	w.closeOnce.Do(func() {
		close(w.stopCh)
		closeErr = w.fsWatcher.Close()
		<-w.doneCh
	})
	return closeErr
}

func (w *SettlingWatcher) watchDirTree(startDir string, markNewFiles bool) error {
	now := time.Now()
	var notify bool
	err := filepath.WalkDir(startDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() {
			if addErr := w.fsWatcher.Add(p); addErr != nil && !errors.Is(addErr, os.ErrNotExist) {
				return fmt.Errorf("watch dir %q: %w", p, addErr)
			}
			return nil
		}
		if IsIgnoredFileName(d.Name()) {
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil || !info.Mode().IsRegular() {
			return nil
		}
		rel, relErr := filepath.Rel(w.root, p)
		if relErr != nil {
			return nil
		}
		cleanRel, cleanErr := cleanRelSlashPath(filepath.ToSlash(rel))
		if cleanErr != nil {
			return nil
		}
		if !markNewFiles {
			w.mu.Lock()
			w.knownSettled[cleanRel] = settledFileSnap{
				size:    info.Size(),
				modTime: info.ModTime(),
			}
			w.mu.Unlock()
			return nil
		}
		if w.observeFile(p, cleanRel, info, now) {
			notify = true
		}
		return nil
	})
	if notify {
		w.emitChanged()
	}
	return err
}

func (w *SettlingWatcher) run() {
	defer close(w.doneCh)

	ticker := time.NewTicker(w.tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-w.stopCh:
			return

		case ev, ok := <-w.fsWatcher.Events:
			if !ok {
				return
			}
			w.handleEvent(ev)

		case _, ok := <-w.fsWatcher.Errors:
			if !ok {
				return
			}

		case now := <-ticker.C:
			w.checkSettled(now)
		}
	}
}

func (w *SettlingWatcher) handleEvent(ev fsnotify.Event) {
	if ev.Name == "" {
		return
	}
	if ev.Op == fsnotify.Chmod {
		return
	}

	evPath := filepath.Clean(ev.Name)
	rel, err := filepath.Rel(w.root, evPath)
	if err != nil {
		return
	}
	relSlash := filepath.ToSlash(rel)
	if relSlash == "." || relSlash == ".." || strings.HasPrefix(relSlash, "../") {
		return
	}

	info, statErr := os.Stat(evPath)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			if w.removePathPrefix(relSlash) || !IsIgnoredFileName(filepath.Base(evPath)) {
				w.emitChanged()
			}
		}
		return
	}

	if info.IsDir() {
		if ev.Has(fsnotify.Create) || ev.Has(fsnotify.Rename) || ev.Has(fsnotify.Write) {
			_ = w.watchDirTree(evPath, true)
		}
		return
	}

	if !info.Mode().IsRegular() || IsIgnoredFileName(filepath.Base(evPath)) {
		return
	}

	cleanRel, cleanErr := cleanRelSlashPath(relSlash)
	if cleanErr != nil {
		return
	}

	if w.observeFile(evPath, cleanRel, info, time.Now()) {
		w.emitChanged()
	}
}

func (w *SettlingWatcher) observeFile(fullPath, cleanRel string, info os.FileInfo, now time.Time) bool {
	if w.store != nil {
		if _, exists := w.store.GetFile(w.root, cleanRel); exists {
			w.mu.Lock()
			delete(w.dirty, cleanRel)
			delete(w.knownSettled, cleanRel)
			w.mu.Unlock()
			return true
		}
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	delete(w.knownSettled, cleanRel)

	if existing, ok := w.dirty[cleanRel]; ok {
		existing.fullPath = fullPath
		existing.size = info.Size()
		existing.modTime = info.ModTime()
		existing.stableSince = now
		return false
	}

	w.dirtySeq++
	w.dirty[cleanRel] = &dirtyFileEntry{
		relPath:     cleanRel,
		fullPath:    fullPath,
		size:        info.Size(),
		modTime:     info.ModTime(),
		stableSince: now,
		order:       w.dirtySeq,
	}
	return true
}

func (w *SettlingWatcher) removePathPrefix(relSlash string) bool {
	cleanPrefix := strings.Trim(strings.ReplaceAll(relSlash, "\\", "/"), "/")
	if cleanPrefix == "" {
		return false
	}
	dirPrefix := cleanPrefix + "/"

	w.mu.Lock()
	defer w.mu.Unlock()

	removed := false
	for k := range w.dirty {
		if k == cleanPrefix || strings.HasPrefix(k, dirPrefix) {
			delete(w.dirty, k)
			removed = true
		}
	}
	for k := range w.knownSettled {
		if k == cleanPrefix || strings.HasPrefix(k, dirPrefix) {
			delete(w.knownSettled, k)
			removed = true
		}
	}
	return removed
}

func (w *SettlingWatcher) checkSettled(now time.Time) {
	type orderedRel struct {
		relPath string
		order   uint64
	}

	var (
		anyChanged bool
		settled    []orderedRel
	)

	w.mu.Lock()
	for relPath, entry := range w.dirty {
		if w.store != nil {
			if _, inStore := w.store.GetFile(w.root, relPath); inStore {
				delete(w.dirty, relPath)
				anyChanged = true
				continue
			}
		}

		info, err := os.Stat(entry.fullPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				delete(w.dirty, relPath)
				delete(w.knownSettled, relPath)
				anyChanged = true
			}
			continue
		}
		if !info.Mode().IsRegular() {
			delete(w.dirty, relPath)
			delete(w.knownSettled, relPath)
			anyChanged = true
			continue
		}

		if info.Size() != entry.size || !info.ModTime().Equal(entry.modTime) {
			entry.size = info.Size()
			entry.modTime = info.ModTime()
			entry.stableSince = now
			continue
		}

		if now.Sub(entry.stableSince) < w.settleWindow {
			continue
		}

		f, openErr := os.Open(entry.fullPath)
		if openErr != nil {
			entry.stableSince = now
			continue
		}
		fInfo, fStatErr := f.Stat()
		_ = f.Close()
		if fStatErr != nil {
			if errors.Is(fStatErr, os.ErrNotExist) {
				delete(w.dirty, relPath)
				delete(w.knownSettled, relPath)
				anyChanged = true
			}
			continue
		}
		if fInfo.Size() != entry.size || !fInfo.ModTime().Equal(entry.modTime) {
			entry.size = fInfo.Size()
			entry.modTime = fInfo.ModTime()
			entry.stableSince = now
			continue
		}

		delete(w.dirty, relPath)
		w.knownSettled[relPath] = settledFileSnap{
			size:    fInfo.Size(),
			modTime: fInfo.ModTime(),
		}
		anyChanged = true

		if w.store != nil {
			if _, inStore := w.store.GetFile(w.root, relPath); inStore {
				continue
			}
		}
		settled = append(settled, orderedRel{
			relPath: relPath,
			order:   entry.order,
		})
	}
	w.mu.Unlock()

	if anyChanged {
		w.emitChanged()
	}

	if len(settled) > 0 && w.onSettled != nil {
		sort.Slice(settled, func(i, j int) bool {
			return settled[i].order < settled[j].order
		})
		paths := make([]string, len(settled))
		for i, item := range settled {
			paths[i] = item.relPath
		}
		w.onSettled(paths)
	}
}

func (w *SettlingWatcher) emitChanged() {
	if w.onChanged != nil {
		w.onChanged()
	}
}
