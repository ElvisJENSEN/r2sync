package syncer

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"syncfiles/internal/r2"
	"syncfiles/internal/state"
)

const (
	FileStatusWriting       = "writing"
	FileStatusPending       = "pending"
	FileStatusWaitingRemote = "waiting_remote"
	FileStatusSynced        = "synced"
)

// LocalFileItem describes a scanned local file inside SyncDir and its relay status.
type LocalFileItem struct {
	RelPath        string `json:"relPath"`
	Size           int64  `json:"size"`
	Mtime          int64  `json:"mtime"`
	Status         string `json:"status"` // "writing" | "pending" | "waiting_remote" | "synced"
	LocalModified  bool   `json:"localModified"`
	DefaultChecked bool   `json:"defaultChecked"`
}

// IsIgnoredFileName reports whether a file base name belongs to OS metadata or temporary
// resumable download/atomic state files that must never be listed or synchronized.
func IsIgnoredFileName(name string) bool {
	base := strings.TrimSpace(filepath.Base(name))
	if base == "" || base == "." || base == ".." {
		return true
	}

	switch {
	case strings.EqualFold(base, ".DS_Store"),
		strings.EqualFold(base, "Thumbs.db"),
		strings.EqualFold(base, "desktop.ini"):
		return true
	}

	lower := strings.ToLower(base)
	if strings.HasSuffix(lower, ".r2sync.part") || strings.HasSuffix(lower, ".r2sync.part.meta") {
		return true
	}
	if strings.HasPrefix(lower, ".r2sync-cfg-") || strings.HasPrefix(lower, ".r2sync-state-") {
		return true
	}
	if _, _, _, ok := r2.ParseSegmentRelPath(base); ok {
		return true
	}
	return false
}

// cleanRelSlashPath normalizes a user-supplied or OS-relative path to forward-slash form
// and rejects empty, root, absolute, or parent-traversal paths.
func cleanRelSlashPath(rawRel string) (string, error) {
	trimmed := strings.TrimSpace(rawRel)
	if trimmed == "" {
		return "", errors.New("relative file path is empty")
	}
	slashed := strings.ReplaceAll(filepath.ToSlash(trimmed), "\\", "/")
	if strings.HasPrefix(slashed, "/") || (len(slashed) >= 2 && slashed[1] == ':') {
		return "", fmt.Errorf("path %q must be relative to syncDir", rawRel)
	}

	cleaned := path.Clean(slashed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("invalid relative path %q", rawRel)
	}
	for _, seg := range strings.Split(cleaned, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("invalid path segment in %q", rawRel)
		}
	}
	if IsIgnoredFileName(path.Base(cleaned)) {
		return "", fmt.Errorf("ignored temporary or system file %q cannot be synced", rawRel)
	}
	return cleaned, nil
}

// ScanDirectory recursively scans syncRoot, normalizes relative paths to forward slashes,
// skips ignored system/part files, and derives status, localModified, and defaultChecked.
func ScanDirectory(
	syncRoot string,
	store *state.Store,
	isWriting func(relPath, fullPath string, info os.FileInfo) bool,
) ([]LocalFileItem, error) {
	trimmedRoot := strings.TrimSpace(syncRoot)
	if trimmedRoot == "" {
		return make([]LocalFileItem, 0), nil
	}

	root := filepath.Clean(trimmedRoot)
	rootInfo, err := os.Stat(root)
	if err != nil {
		return nil, fmt.Errorf("stat syncDir %q: %w", root, err)
	}
	if !rootInfo.IsDir() {
		return nil, fmt.Errorf("syncDir %q is not a directory", root)
	}

	items := make([]LocalFileItem, 0)
	err = filepath.WalkDir(root, func(fullPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if fullPath == root || d.IsDir() {
			return nil
		}
		if IsIgnoredFileName(d.Name()) {
			return nil
		}

		info, infoErr := d.Info()
		if infoErr != nil {
			if errors.Is(infoErr, os.ErrNotExist) {
				return nil
			}
			return infoErr
		}
		if !info.Mode().IsRegular() {
			return nil
		}

		rel, relErr := filepath.Rel(root, fullPath)
		if relErr != nil {
			return relErr
		}
		relSlash, cleanErr := cleanRelSlashPath(filepath.ToSlash(rel))
		if cleanErr != nil {
			return nil
		}

		size := info.Size()
		mtime := info.ModTime().Unix()

		if store != nil {
			if rec, ok := store.GetFile(root, relSlash); ok {
				localMod := size != rec.SyncedSize || mtime != rec.SyncedMtime
				switch rec.Status {
				case state.StatusWaitingRemote:
					items = append(items, LocalFileItem{
						RelPath:        relSlash,
						Size:           size,
						Mtime:          mtime,
						Status:         FileStatusWaitingRemote,
						LocalModified:  localMod,
						DefaultChecked: false,
					})
					return nil
				case state.StatusSynced:
					items = append(items, LocalFileItem{
						RelPath:        relSlash,
						Size:           size,
						Mtime:          mtime,
						Status:         FileStatusSynced,
						LocalModified:  localMod,
						DefaultChecked: false,
					})
					return nil
				}
			}
		}

		status := FileStatusPending
		defaultChecked := true
		if isWriting != nil && isWriting(relSlash, fullPath, info) {
			status = FileStatusWriting
			defaultChecked = false
		}

		items = append(items, LocalFileItem{
			RelPath:        relSlash,
			Size:           size,
			Mtime:          mtime,
			Status:         status,
			LocalModified:  false,
			DefaultChecked: defaultChecked,
		})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk syncDir %q: %w", root, err)
	}

	sort.Slice(items, func(i, j int) bool {
		return items[i].RelPath < items[j].RelPath
	})
	return items, nil
}
