package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// SyncStatus tracks a local file's relay lifecycle on the uploader side.
type SyncStatus string

const (
	StatusWaitingRemote SyncStatus = "waiting_remote"
	StatusSynced        SyncStatus = "synced"
	StatusFailed        SyncStatus = "failed"
)

// FileRecord stores synchronization state for a single relative file path under a sync root.
type FileRecord struct {
	RelPath         string     `json:"relPath"`
	Status          SyncStatus `json:"status"`
	SyncedSize      int64      `json:"syncedSize"`
	SyncedMtime     int64      `json:"syncedMtime"`
	SHA256          string     `json:"sha256"`
	RemoteKey       string     `json:"remoteKey"`
	SegmentIndex    int        `json:"segmentIndex,omitempty"`
	SegmentTotal    int        `json:"segmentTotal,omitempty"`
	SegmentBaseSize int64      `json:"segmentBaseSize,omitempty"`
	SessionID       string     `json:"sessionId,omitempty"`
	UpdatedAt       int64      `json:"updatedAt"`
}

// DownloadRecord records a completed, hash-verified download and R2 cleanup on the downloader side.
type DownloadRecord struct {
	RelPath     string `json:"relPath"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	CompletedAt int64  `json:"completedAt"`
}

// UsageCounts tracks locally observed Class A and Class B R2 operations for a UTC month (YYYY-MM).
type UsageCounts struct {
	Month     string `json:"month"`
	ClassAOps int64  `json:"classAOps"`
	ClassBOps int64  `json:"classBOps"`
}

type storeData struct {
	Files     map[string]map[string]FileRecord `json:"files"`
	Downloads []DownloadRecord                 `json:"downloads"`
	Usage     map[string]UsageCounts           `json:"usage"`
}

// Store is a concurrency-safe, zero-CGO persistent JSON state store.
type Store struct {
	mu   sync.RWMutex
	path string
	data storeData
}

// DefaultStorePath returns the OS-standard persistent state file path for r2sync.
func DefaultStorePath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("resolve user config dir: %w", err)
	}
	return filepath.Join(dir, "r2sync", "state.json"), nil
}

// NewStore opens or initializes a persistent Store backed by an atomic JSON file at path.
func NewStore(storePath string) (*Store, error) {
	if strings.TrimSpace(storePath) == "" {
		return nil, errors.New("store path is empty")
	}

	if err := os.MkdirAll(filepath.Dir(storePath), 0o700); err != nil {
		return nil, fmt.Errorf("create state dir: %w", err)
	}

	s := &Store{
		path: storePath,
		data: storeData{
			Files:     make(map[string]map[string]FileRecord),
			Downloads: make([]DownloadRecord, 0),
			Usage:     make(map[string]UsageCounts),
		},
	}

	raw, err := os.ReadFile(storePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, nil
		}
		return nil, fmt.Errorf("read state store %q: %w", storePath, err)
	}

	if len(strings.TrimSpace(string(raw))) > 0 {
		if err := json.Unmarshal(raw, &s.data); err != nil {
			return nil, fmt.Errorf("decode state store %q: %w", storePath, err)
		}
	}
	if s.data.Files == nil {
		s.data.Files = make(map[string]map[string]FileRecord)
	}
	if s.data.Downloads == nil {
		s.data.Downloads = make([]DownloadRecord, 0)
	}
	if s.data.Usage == nil {
		s.data.Usage = make(map[string]UsageCounts)
	}
	return s, nil
}

// GetFile returns the FileRecord for (syncRoot, relPath) if present.
func (s *Store) GetFile(syncRoot, relPath string) (FileRecord, bool) {
	rootKey := normalizeRoot(syncRoot)
	relKey := normalizeRelPath(relPath)

	s.mu.RLock()
	defer s.mu.RUnlock()

	byRel, ok := s.data.Files[rootKey]
	if !ok {
		return FileRecord{}, false
	}
	rec, ok := byRel[relKey]
	return rec, ok
}

// UpsertFile inserts or updates a FileRecord under syncRoot and atomically persists the store.
func (s *Store) UpsertFile(syncRoot string, rec FileRecord) error {
	rootKey := normalizeRoot(syncRoot)
	relKey := normalizeRelPath(rec.RelPath)
	if relKey == "" {
		return errors.New("file relative path is empty")
	}

	rec.RelPath = relKey
	if rec.UpdatedAt == 0 {
		rec.UpdatedAt = time.Now().Unix()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	byRel, hadRoot := s.data.Files[rootKey]
	if !hadRoot {
		byRel = make(map[string]FileRecord)
		s.data.Files[rootKey] = byRel
	}
	prevRec, hadPrev := byRel[relKey]
	byRel[relKey] = rec

	if err := s.saveLocked(); err != nil {
		if !hadRoot {
			delete(s.data.Files, rootKey)
		} else if hadPrev {
			byRel[relKey] = prevRec
		} else {
			delete(byRel, relKey)
		}
		return err
	}
	return nil
}

// ListWaitingRemote returns all FileRecords under syncRoot currently in StatusWaitingRemote.
func (s *Store) ListWaitingRemote(syncRoot string) []FileRecord {
	rootKey := normalizeRoot(syncRoot)

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]FileRecord, 0)
	byRel, ok := s.data.Files[rootKey]
	if !ok {
		return out
	}
	for _, rec := range byRel {
		if rec.Status == StatusWaitingRemote {
			out = append(out, rec)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedAt != out[j].UpdatedAt {
			return out[i].UpdatedAt < out[j].UpdatedAt
		}
		return out[i].RelPath < out[j].RelPath
	})
	return out
}

// AddDownloadHistory records a completed download (most-recent first) and atomically persists the store.
func (s *Store) AddDownloadHistory(rec DownloadRecord) error {
	relKey := normalizeRelPath(rec.RelPath)
	if relKey == "" {
		return errors.New("download relative path is empty")
	}
	rec.RelPath = relKey
	if rec.CompletedAt == 0 {
		rec.CompletedAt = time.Now().Unix()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	prev := s.data.Downloads
	next := make([]DownloadRecord, 0, len(prev)+1)
	next = append(next, rec)
	next = append(next, prev...)
	s.data.Downloads = next

	if err := s.saveLocked(); err != nil {
		s.data.Downloads = prev
		return err
	}
	return nil
}

// ListDownloadHistory returns up to limit most-recent download records (or all if limit <= 0).
func (s *Store) ListDownloadHistory(limit int) []DownloadRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()

	n := len(s.data.Downloads)
	if n == 0 {
		return make([]DownloadRecord, 0)
	}
	if limit > 0 && limit < n {
		n = limit
	}
	out := make([]DownloadRecord, n)
	copy(out, s.data.Downloads[:n])
	return out
}

// AddOps increments Class A and Class B operation counts for utcMonth (YYYY-MM) and persists atomically.
func (s *Store) AddOps(utcMonth string, classA, classB int64) (UsageCounts, error) {
	month := normalizeMonth(utcMonth)

	s.mu.Lock()
	defer s.mu.Unlock()

	prev, hadPrev := s.data.Usage[month]
	updated := UsageCounts{
		Month:     month,
		ClassAOps: prev.ClassAOps + classA,
		ClassBOps: prev.ClassBOps + classB,
	}
	s.data.Usage[month] = updated

	if err := s.saveLocked(); err != nil {
		if hadPrev {
			s.data.Usage[month] = prev
		} else {
			delete(s.data.Usage, month)
		}
		return UsageCounts{}, err
	}
	return updated, nil
}

// GetOps returns the recorded Class A and Class B operation counts for utcMonth (YYYY-MM).
func (s *Store) GetOps(utcMonth string) UsageCounts {
	month := normalizeMonth(utcMonth)

	s.mu.RLock()
	defer s.mu.RUnlock()

	if u, ok := s.data.Usage[month]; ok {
		return u
	}
	return UsageCounts{Month: month}
}

func (s *Store) saveLocked() error {
	payload, err := json.MarshalIndent(s.data, "", "  ")
	if err != nil {
		return fmt.Errorf("encode state store: %w", err)
	}
	payload = append(payload, '\n')

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create state dir %q: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".r2sync-state-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp state file: %w", err)
	}
	tmpName := tmp.Name()
	closed := false
	renamed := false
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		if !renamed {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		return fmt.Errorf("chmod temp state file: %w", err)
	}
	if _, err := tmp.Write(payload); err != nil {
		return fmt.Errorf("write temp state file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync temp state file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp state file: %w", err)
	}
	closed = true

	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("rename temp state file to %q: %w", s.path, err)
	}
	renamed = true
	return nil
}

func normalizeRoot(syncRoot string) string {
	trimmed := strings.TrimSpace(syncRoot)
	if trimmed == "" {
		return ""
	}
	return filepath.Clean(trimmed)
}

func normalizeRelPath(relPath string) string {
	p := filepath.ToSlash(strings.TrimSpace(relPath))
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.TrimLeft(p, "/")
	if p == "" {
		return ""
	}
	cleaned := path.Clean(p)
	if cleaned == "." {
		return ""
	}
	return cleaned
}

func normalizeMonth(utcMonth string) string {
	m := strings.TrimSpace(utcMonth)
	if m == "" {
		return time.Now().UTC().Format("2006-01")
	}
	return m
}
