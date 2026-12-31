package syncer

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"syncfiles/internal/config"
	"syncfiles/internal/r2"
	"syncfiles/internal/state"
)

// TaskPhase identifies the current relay lifecycle phase for UI display.
type TaskPhase string

const (
	PhaseIdle              TaskPhase = "idle"
	PhasePreFlight         TaskPhase = "preflight"
	PhaseHashing           TaskPhase = "hashing"
	PhaseUploading         TaskPhase = "uploading"
	PhaseWaitingRemote     TaskPhase = "waiting_remote"
	PhaseDownloading       TaskPhase = "downloading"
	PhaseVerifyingCleaning TaskPhase = "verifying_cleaning"
	PhaseCompleted         TaskPhase = "completed"
	PhaseError             TaskPhase = "error"
)

const (
	defaultInitialHeadPollInterval  = 15 * time.Second
	defaultExtendedHeadPollInterval = 60 * time.Second
	defaultHeadPollBackoffAfter     = 10 * time.Minute
)

// ErrTaskAlreadyActive indicates a manual download check was requested while another sync task is active.
var ErrTaskAlreadyActive = errors.New("sync task is already active")

// TaskProgress reports live transfer progress, speed, phase, and queue status to the UI.
type TaskProgress struct {
	Active         bool        `json:"active"`
	Role           config.Role `json:"role"`
	Phase          TaskPhase   `json:"phase"`
	CurrentFile    string      `json:"currentFile"`
	BytesDone      int64       `json:"bytesDone"`
	BytesTotal     int64       `json:"bytesTotal"`
	SpeedBPS       int64       `json:"speedBps"`
	QueueCompleted int         `json:"queueCompleted"`
	QueueTotal     int         `json:"queueTotal"`
	QueueRemaining int         `json:"queueRemaining"`
	SegmentIndex   int         `json:"segmentIndex"`
	SegmentTotal   int         `json:"segmentTotal"`
	UploadThreads  int         `json:"uploadThreads"`
	Message        string      `json:"message"`
	LastError      string      `json:"lastError"`
}

// EngineCallbacks delivers state transitions and risk blocks to the hosting application layer.
type EngineCallbacks struct {
	OnProgress     func(TaskProgress)
	OnQuota        func(r2.QuotaSnapshot)
	OnFilesChanged func()
	OnRiskBlocked  func(r2.QuotaExceededError, config.Config)
}

// EngineOptions allows configuring internal timers and chunk sizes (zero values use safe production defaults).
type EngineOptions struct {
	SettleWindow             time.Duration
	WatcherTickInterval      time.Duration
	InitialHeadPollInterval  time.Duration
	ExtendedHeadPollInterval time.Duration
	HeadPollBackoffAfter     time.Duration
	DownloadPollInterval     time.Duration
	PartSize                 int64
	SegmentSize              int64
}

func normalizeOptions(opts EngineOptions) EngineOptions {
	if opts.SettleWindow <= 0 {
		opts.SettleWindow = defaultSettleWindow
	}
	if opts.InitialHeadPollInterval <= 0 {
		opts.InitialHeadPollInterval = defaultInitialHeadPollInterval
	}
	if opts.ExtendedHeadPollInterval <= 0 {
		opts.ExtendedHeadPollInterval = defaultExtendedHeadPollInterval
	}
	if opts.HeadPollBackoffAfter <= 0 {
		opts.HeadPollBackoffAfter = defaultHeadPollBackoffAfter
	}
	if opts.PartSize < 0 {
		opts.PartSize = 0
	}
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = r2.DefaultRelaySegmentBytes
	}
	return opts
}

// Engine orchestrates directory scanning, file-settling watching, single-file end-to-end relay
// uploading, resumable downloading with immediate R2 cleanup, and 95% free-tier circuit breaking.
type Engine struct {
	mu sync.Mutex
	wg sync.WaitGroup

	closed     bool
	baseCtx    context.Context
	baseCancel context.CancelFunc

	cfgPath    string
	cfg        config.Config
	store      *state.Store
	rawFactory func(config.Config) (r2.RawS3API, error)
	analytics  r2.AnalyticsAPI
	cb         EngineCallbacks
	opts       EngineOptions
	optsWakeCh chan struct{}

	cachedRaw    r2.RawS3API
	cachedRawKey string

	progress        TaskProgress
	activeCancel    context.CancelFunc
	activeTaskID    uint64
	uploadRunning   bool
	downloadRunning bool

	uploadQueue      []string
	queuedSet        map[string]struct{}
	currentUploadRel string
	batchCompleted   int
	batchTotal       int

	watcher    *SettlingWatcher
	pollCancel context.CancelFunc
	pollDone   chan struct{}
}

// NewEngine creates and starts a relay synchronization Engine with production timing defaults.
func NewEngine(
	cfgPath string,
	cfg config.Config,
	store *state.Store,
	rawFactory func(config.Config) (r2.RawS3API, error),
	analytics r2.AnalyticsAPI,
	cb EngineCallbacks,
) *Engine {
	return NewEngineWithOptions(cfgPath, cfg, store, rawFactory, analytics, cb, EngineOptions{})
}

// NewEngineWithOptions creates and starts a relay synchronization Engine with custom timing options.
func NewEngineWithOptions(
	cfgPath string,
	cfg config.Config,
	store *state.Store,
	rawFactory func(config.Config) (r2.RawS3API, error),
	analytics r2.AnalyticsAPI,
	cb EngineCallbacks,
	opts EngineOptions,
) *Engine {
	normCfg := cfg.Normalized()
	normOpts := normalizeOptions(opts)
	baseCtx, baseCancel := context.WithCancel(context.Background())

	e := &Engine{
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		cfgPath:    strings.TrimSpace(cfgPath),
		cfg:        normCfg,
		store:      store,
		rawFactory: rawFactory,
		analytics:  analytics,
		cb:         cb,
		opts:       normOpts,
		optsWakeCh: make(chan struct{}),
		queuedSet:  make(map[string]struct{}),
		progress: TaskProgress{
			Active: false,
			Role:   normCfg.Role,
			Phase:  PhaseIdle,
		},
	}

	e.reconcileBackgroundServices(normCfg, true)
	e.resumeWaitingRemoteIfNeeded()
	return e
}

// SetOptions updates timing and chunk size options dynamically and restarts the folder watcher if needed.
func (e *Engine) SetOptions(opts EngineOptions) {
	normOpts := normalizeOptions(opts)

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	watcherRestartNeeded := e.opts.SettleWindow != normOpts.SettleWindow ||
		e.opts.WatcherTickInterval != normOpts.WatcherTickInterval
	e.opts = normOpts
	close(e.optsWakeCh)
	e.optsWakeCh = make(chan struct{})
	cfg := e.cfg
	e.mu.Unlock()

	e.reconcileBackgroundServices(cfg, watcherRestartNeeded)
}

// GetConfig returns a normalized copy of the Engine's current configuration.
func (e *Engine) GetConfig() config.Config {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cfg
}

// CurrentProgress returns a snapshot of the current task progress.
func (e *Engine) CurrentProgress() TaskProgress {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.progress
}

// UpdateConfig validates/normalizes cfg, persists it when cfgPath is configured, and updates
// the active folder watcher, cached S3 client, and downloader auto-poll loop.
func (e *Engine) UpdateConfig(cfg config.Config) error {
	norm := cfg.Normalized()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("engine is closed")
	}
	cfgPath := e.cfgPath
	prev := e.cfg
	e.mu.Unlock()

	if cfgPath != "" {
		if err := config.Save(cfgPath, norm); err != nil {
			return err
		}
	}

	resetTransfer := prev.Role != norm.Role ||
		filepath.Clean(prev.SyncDir) != filepath.Clean(norm.SyncDir) ||
		prev.AccountID != norm.AccountID ||
		prev.AccessKeyID != norm.AccessKeyID ||
		prev.SecretAccessKey != norm.SecretAccessKey ||
		prev.BucketName != norm.BucketName ||
		prev.Prefix != norm.Prefix
	watcherRestart := prev.Role != norm.Role || filepath.Clean(prev.SyncDir) != filepath.Clean(norm.SyncDir)

	var (
		cancelActive context.CancelFunc
		progToEmit   *TaskProgress
	)

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("engine is closed")
	}
	e.cfg = norm
	if rawCacheKey(prev) != rawCacheKey(norm) {
		e.cachedRaw = nil
		e.cachedRawKey = ""
	}
	if resetTransfer {
		cancelActive = e.activeCancel
		e.activeCancel = nil
		e.activeTaskID++
		e.uploadRunning = false
		e.downloadRunning = false
		e.uploadQueue = nil
		e.queuedSet = make(map[string]struct{})
		e.currentUploadRel = ""
		e.batchCompleted = 0
		e.batchTotal = 0
		e.progress = TaskProgress{
			Active: false,
			Role:   norm.Role,
			Phase:  PhaseIdle,
		}
		cp := e.progress
		progToEmit = &cp
	} else if !e.progress.Active {
		e.progress.Role = norm.Role
	}
	e.mu.Unlock()

	if cancelActive != nil {
		cancelActive()
	}
	if progToEmit != nil {
		e.emitProgress(*progToEmit)
	}

	e.reconcileBackgroundServices(norm, watcherRestart)
	e.resumeWaitingRemoteIfNeeded()
	return nil
}

// ScanLocalFiles scans the configured SyncDir and merges local file metadata with state.Store
// and SettlingWatcher active-write tracking.
func (e *Engine) ScanLocalFiles() ([]LocalFileItem, error) {
	e.mu.Lock()
	syncDir := e.cfg.SyncDir
	watcher := e.watcher
	store := e.store
	e.mu.Unlock()

	var isWriting func(string, string, os.FileInfo) bool
	if watcher != nil {
		isWriting = watcher.CheckWriting
	}
	return ScanDirectory(syncDir, store, isWriting)
}

// EnqueueUploads validates and enqueues relative file paths into the single-file FIFO relay queue.
func (e *Engine) EnqueueUploads(relPaths []string) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("engine is closed")
	}
	cfg := e.cfg
	e.mu.Unlock()

	norm := cfg.Normalized()
	if err := norm.ValidateForSync(); err != nil {
		return err
	}

	root := filepath.Clean(norm.SyncDir)
	cleanedPaths := make([]string, 0, len(relPaths))
	seenInput := make(map[string]struct{}, len(relPaths))
	for _, rawRel := range relPaths {
		cleanRel, err := cleanRelSlashPath(rawRel)
		if err != nil {
			return err
		}
		if _, dup := seenInput[cleanRel]; dup {
			continue
		}
		seenInput[cleanRel] = struct{}{}

		fullPath := filepath.Join(root, filepath.FromSlash(cleanRel))
		st, err := os.Stat(fullPath)
		if err != nil {
			return fmt.Errorf("stat queued file %q: %w", cleanRel, err)
		}
		if !st.Mode().IsRegular() {
			return fmt.Errorf("queued path %q is not a regular file", cleanRel)
		}
		cleanedPaths = append(cleanedPaths, cleanRel)
	}

	var progToEmit *TaskProgress

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("engine is closed")
	}
	if e.downloadRunning {
		e.mu.Unlock()
		return ErrTaskAlreadyActive
	}

	hasWaitingInStore := e.store != nil && len(e.store.ListWaitingRemote(root)) > 0

	added := 0
	for _, cleanRel := range cleanedPaths {
		if cleanRel == e.currentUploadRel {
			continue
		}
		if _, alreadyQueued := e.queuedSet[cleanRel]; alreadyQueued {
			continue
		}
		// If this file is already uploaded and waiting for remote deletion on R2,
		// do not schedule a duplicate upload; step (a) monitors it directly.
		if e.store != nil {
			if rec, ok := e.store.GetFile(root, cleanRel); ok && rec.Status == state.StatusWaitingRemote {
				hasWaitingInStore = true
				continue
			}
		}
		e.uploadQueue = append(e.uploadQueue, cleanRel)
		e.queuedSet[cleanRel] = struct{}{}
		added++
	}

	if !e.uploadRunning {
		if added == 0 && !hasWaitingInStore {
			e.mu.Unlock()
			return nil
		}
		e.batchCompleted = 0
		e.batchTotal = len(e.uploadQueue)
		e.startUploadWorkerLocked()
	} else if added > 0 {
		e.batchTotal += added
		e.progress.QueueTotal = e.batchTotal
		e.progress.QueueRemaining = len(e.uploadQueue)
		cp := e.progress
		progToEmit = &cp
	}
	e.mu.Unlock()

	if progToEmit != nil {
		e.emitProgress(*progToEmit)
	}
	return nil
}

// TriggerDownloadCheck runs a synchronous pre-flight quota check, downloads all pending relay
// objects under <prefix>files/, verifies SHA-256, deletes verified objects from R2, and updates ledgers.
func (e *Engine) TriggerDownloadCheck(ctx context.Context) error {
	return e.executeDownloadCheck(ctx, false)
}

// RefreshQuota inspects live R2 quota usage without starting a transfer and notifies OnQuota.
func (e *Engine) RefreshQuota(ctx context.Context) (r2.QuotaSnapshot, error) {
	cfg := e.GetConfig().Normalized()
	if err := cfg.ValidateForSync(); err != nil {
		return r2.QuotaSnapshot{}, err
	}
	_, _, qg, err := e.buildClients(cfg)
	if err != nil {
		return r2.QuotaSnapshot{}, err
	}
	snap, err := qg.InspectQuota(ctx, cfg, false)
	if err != nil {
		return r2.QuotaSnapshot{}, err
	}
	e.emitQuota(snap)
	return snap, nil
}

// InspectRemotePending lists pending relay objects under <prefix>files/ along with a fresh QuotaSnapshot.
func (e *Engine) InspectRemotePending(ctx context.Context) ([]r2.ObjectMeta, r2.QuotaSnapshot, error) {
	snap, err := e.RefreshQuota(ctx)
	if err != nil {
		return nil, r2.QuotaSnapshot{}, err
	}
	objs := make([]r2.ObjectMeta, len(snap.RelayPendingObjects))
	copy(objs, snap.RelayPendingObjects)
	sortPendingObjects(objs)
	return objs, snap, nil
}

// CancelActiveTask aborts any active upload/wait/download operation and clears queued uploads.
func (e *Engine) CancelActiveTask() {
	var (
		cancel     context.CancelFunc
		progToEmit *TaskProgress
	)

	e.mu.Lock()
	cancel = e.activeCancel
	e.activeCancel = nil
	wasActive := e.uploadRunning || e.downloadRunning || e.progress.Active
	e.activeTaskID++
	e.uploadRunning = false
	e.downloadRunning = false
	e.uploadQueue = nil
	e.queuedSet = make(map[string]struct{})
	e.currentUploadRel = ""
	e.batchCompleted = 0
	e.batchTotal = 0
	if wasActive {
		e.progress = TaskProgress{
			Active:  false,
			Role:    e.cfg.Role,
			Phase:   PhaseIdle,
			Message: "已取消当前同步任务",
		}
		cp := e.progress
		progToEmit = &cp
	}
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if progToEmit != nil {
		e.emitProgress(*progToEmit)
	}
}

// Close shuts down the folder watcher, auto-download poller, and any active transfer workers.
func (e *Engine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	activeCancel := e.activeCancel
	e.activeCancel = nil
	e.activeTaskID++
	e.uploadQueue = nil
	e.queuedSet = make(map[string]struct{})

	watcher := e.watcher
	e.watcher = nil

	pollCancel := e.pollCancel
	pollDone := e.pollDone
	e.pollCancel = nil
	e.pollDone = nil
	e.mu.Unlock()

	if activeCancel != nil {
		activeCancel()
	}
	if pollCancel != nil {
		pollCancel()
	}
	e.baseCancel()

	var watcherErr error
	if watcher != nil {
		watcherErr = watcher.Close()
	}
	if pollDone != nil {
		<-pollDone
	}
	e.wg.Wait()
	return watcherErr
}

func (e *Engine) reconcileBackgroundServices(cfg config.Config, restartWatcher bool) {
	norm := cfg.Normalized()

	var (
		oldWatcher    *SettlingWatcher
		oldPollCancel context.CancelFunc
		oldPollDone   chan struct{}
		needWatcher   = norm.Role == config.RoleUploader && norm.SyncDir != ""
		needPoller    = norm.Role == config.RoleDownloader && norm.AutoDownload && norm.ValidateForSync() == nil
		settleWin     time.Duration
		tickWin       time.Duration
		pollInterval  time.Duration
	)

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	settleWin = e.opts.SettleWindow
	tickWin = e.opts.WatcherTickInterval
	if e.opts.DownloadPollInterval > 0 {
		pollInterval = e.opts.DownloadPollInterval
	} else {
		pollInterval = time.Duration(norm.PollIntervalSec) * time.Second
	}

	if !needWatcher || restartWatcher {
		oldWatcher = e.watcher
		e.watcher = nil
	}
	// Always stop existing poller before optionally starting a new one with updated interval.
	oldPollCancel = e.pollCancel
	oldPollDone = e.pollDone
	e.pollCancel = nil
	e.pollDone = nil
	e.mu.Unlock()

	if oldWatcher != nil {
		_ = oldWatcher.Close()
	}
	if oldPollCancel != nil {
		oldPollCancel()
	}
	if oldPollDone != nil {
		<-oldPollDone
	}

	var newWatcher *SettlingWatcher
	if needWatcher {
		e.mu.Lock()
		alreadyHasWatcher := e.watcher != nil || e.closed
		store := e.store
		e.mu.Unlock()

		if !alreadyHasWatcher {
			if st, err := os.Stat(norm.SyncDir); err == nil && st.IsDir() {
				w, wErr := NewSettlingWatcher(
					norm.SyncDir,
					settleWin,
					tickWin,
					store,
					e.emitFilesChanged,
					e.onWatcherSettled,
				)
				if wErr == nil {
					newWatcher = w
				}
			}
		}
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		if newWatcher != nil {
			_ = newWatcher.Close()
		}
		return
	}
	if newWatcher != nil {
		if e.watcher == nil && e.cfg.Role == config.RoleUploader && filepath.Clean(e.cfg.SyncDir) == filepath.Clean(norm.SyncDir) {
			e.watcher = newWatcher
			newWatcher = nil
		}
	}
	if needPoller && e.cfg.Role == config.RoleDownloader && e.cfg.AutoDownload && e.cfg.ValidateForSync() == nil {
		pCtx, pCancel := context.WithCancel(e.baseCtx)
		pDone := make(chan struct{})
		e.pollCancel = pCancel
		e.pollDone = pDone
		e.wg.Add(1)
		go e.runAutoDownloadPoller(pCtx, pDone, pollInterval)
	}
	e.mu.Unlock()

	if newWatcher != nil {
		_ = newWatcher.Close()
	}
}

func (e *Engine) onWatcherSettled(relPaths []string) {
	if len(relPaths) == 0 {
		return
	}
	e.mu.Lock()
	closed := e.closed
	cfg := e.cfg
	store := e.store
	e.mu.Unlock()

	if closed || cfg.Role != config.RoleUploader || !cfg.AutoUpload || cfg.ValidateForSync() != nil {
		return
	}

	eligible := make([]string, 0, len(relPaths))
	for _, rel := range relPaths {
		if store != nil {
			if _, exists := store.GetFile(cfg.SyncDir, rel); exists {
				continue
			}
		}
		eligible = append(eligible, rel)
	}
	if len(eligible) == 0 {
		return
	}
	_ = e.EnqueueUploads(eligible)
}

func (e *Engine) resumeWaitingRemoteIfNeeded() {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed || e.uploadRunning || e.downloadRunning {
		return
	}
	norm := e.cfg.Normalized()
	if norm.Role != config.RoleUploader || norm.ValidateForSync() != nil || e.store == nil {
		return
	}
	if len(e.store.ListWaitingRemote(norm.SyncDir)) == 0 {
		return
	}
	e.batchCompleted = 0
	e.batchTotal = len(e.uploadQueue)
	e.startUploadWorkerLocked()
}

func (e *Engine) startUploadWorkerLocked() {
	e.activeTaskID++
	taskID := e.activeTaskID
	ctx, cancel := context.WithCancel(e.baseCtx)
	e.activeCancel = cancel
	e.uploadRunning = true

	e.wg.Add(1)
	go e.runUploadWorker(ctx, taskID)
}

func (e *Engine) runUploadWorker(ctx context.Context, taskID uint64) {
	var lastSyncedFile string
	var lastSyncedSize int64

	defer func() {
		e.mu.Lock()
		if e.activeTaskID == taskID {
			e.activeCancel = nil
			e.uploadRunning = false
			e.currentUploadRel = ""
		}
		e.mu.Unlock()
		e.wg.Done()
	}()

	for {
		if err := ctx.Err(); err != nil {
			return
		}

		cfg := e.GetConfig().Normalized()
		if err := cfg.ValidateForSync(); err != nil {
			e.failTask(taskID, config.RoleUploader, err)
			return
		}

		_, tm, qg, err := e.buildClients(cfg)
		if err != nil {
			e.failTask(taskID, config.RoleUploader, err)
			return
		}

		// Step (a): Drain any local WaitingRemote records via HeadObject polling before uploading any new file.
		if e.store != nil {
			waitingRecs := e.store.ListWaitingRemote(cfg.SyncDir)
			for _, wrec := range waitingRecs {
				if err := ctx.Err(); err != nil {
					return
				}
				remoteKey := strings.TrimSpace(wrec.RemoteKey)
				if remoteKey == "" {
					if wrec.SegmentTotal > 1 && wrec.SegmentIndex > 0 {
						remoteKey = cfg.Prefix + "files/" + r2.FormatSegmentRelPath(wrec.RelPath, wrec.SegmentIndex, wrec.SegmentTotal)
					} else {
						remoteKey = cfg.Prefix + "files/" + wrec.RelPath
					}
				}

				waitDone := wrec.SyncedSize
				if wrec.SegmentTotal >= 2 && wrec.SegmentBaseSize > 0 && wrec.SegmentIndex > 0 {
					if end := int64(wrec.SegmentIndex) * wrec.SegmentBaseSize; end < waitDone {
						waitDone = end
					}
				}

				if err := e.waitUntilRemoteDeleted(ctx, taskID, cfg, qg, tm, remoteKey, wrec.RelPath, waitDone, wrec.SyncedSize, wrec.SegmentIndex, wrec.SegmentTotal, true); err != nil {
					e.handleWorkerError(ctx, taskID, config.RoleUploader, err)
					return
				}

				if wrec.SegmentTotal > 1 && wrec.SegmentIndex < wrec.SegmentTotal {
					e.mu.Lock()
					if e.activeTaskID == taskID {
						e.currentUploadRel = wrec.RelPath
					}
					e.mu.Unlock()

					relayErr := e.relayMultiSegmentFile(ctx, taskID, cfg, tm, qg, wrec.RelPath, wrec.SegmentIndex+1, &wrec)

					e.mu.Lock()
					if e.activeTaskID == taskID && e.currentUploadRel == wrec.RelPath {
						e.currentUploadRel = ""
					}
					e.mu.Unlock()

					if relayErr != nil {
						e.handleWorkerError(ctx, taskID, config.RoleUploader, relayErr)
						return
					}
					lastSyncedFile = wrec.RelPath
					lastSyncedSize = wrec.SyncedSize
					continue
				}

				wrec.Status = state.StatusSynced
				wrec.SegmentIndex = 0
				wrec.SegmentTotal = 0
				wrec.SegmentBaseSize = 0
				wrec.SessionID = ""
				wrec.UpdatedAt = time.Now().Unix()
				if err := e.store.UpsertFile(cfg.SyncDir, wrec); err != nil {
					e.failTask(taskID, config.RoleUploader, err)
					return
				}
				lastSyncedFile = wrec.RelPath
				lastSyncedSize = wrec.SyncedSize
				e.emitFilesChanged()
			}
		}

		// Pop next queued file in FIFO order, or atomically mark uploadRunning=false and finish when empty.
		relPath, keepRunning := e.popNextUploadOrFinish(taskID, cfg.SyncDir, lastSyncedFile, lastSyncedSize)
		if !keepRunning {
			return
		}
		if relPath == "" {
			continue
		}

		localPath := filepath.Join(filepath.Clean(cfg.SyncDir), filepath.FromSlash(relPath))
		fileInfo, statErr := os.Stat(localPath)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				// File was deleted locally after queueing; skip cleanly to next queued item.
				e.adjustSkippedQueueItem(taskID)
				e.emitFilesChanged()
				continue
			}
			e.failTask(taskID, config.RoleUploader, fmt.Errorf("stat %q: %w", relPath, statErr))
			return
		}
		fileSize := fileInfo.Size()

		if fileSize > e.segmentSize() {
			if err := e.relayMultiSegmentFile(ctx, taskID, cfg, tm, qg, relPath, 1, nil); err != nil {
				e.handleWorkerError(ctx, taskID, config.RoleUploader, err)
				return
			}

			lastSyncedFile = relPath
			lastSyncedSize = fileSize

			e.mu.Lock()
			if e.activeTaskID == taskID {
				e.currentUploadRel = ""
				e.batchCompleted++
				e.progress.QueueCompleted = e.batchCompleted
				e.progress.QueueRemaining = len(e.uploadQueue)
			}
			e.mu.Unlock()
			continue
		}

		// Step (b): Pre-flight quota check (and drain any untracked pending relay objects on R2 first).
		e.updateTaskProgress(taskID, func(p *TaskProgress) {
			p.Active = true
			p.Role = config.RoleUploader
			p.Phase = PhasePreFlight
			p.CurrentFile = relPath
			p.BytesDone = 0
			p.BytesTotal = fileSize
			p.SpeedBPS = 0
			p.SegmentIndex = 0
			p.SegmentTotal = 0
			p.UploadThreads = cfg.UploadConcurrency
			p.Message = "正在执行 Cloudflare R2 免费额度预检..."
			p.LastError = ""
		})

		if preErr := e.preFlightAndDrain(ctx, taskID, cfg, qg, tm, func() (r2.QuotaSnapshot, error) {
			return qg.PreFlightUpload(ctx, cfg, fileSize)
		}); preErr != nil {
			e.handleWorkerError(ctx, taskID, config.RoleUploader, preErr)
			return
		}

		// Re-stat right before hashing in case mtime/size updated prior to upload start.
		fileInfo, statErr = os.Stat(localPath)
		if statErr != nil {
			e.failTask(taskID, config.RoleUploader, fmt.Errorf("stat %q before hashing: %w", relPath, statErr))
			return
		}
		fileSize = fileInfo.Size()
		mtimeUnix := fileInfo.ModTime().Unix()

		// Step (c.1): Stream SHA-256 computation.
		hashSpeed := newSpeedTracker()
		e.updateTaskProgress(taskID, func(p *TaskProgress) {
			p.Active = true
			p.Role = config.RoleUploader
			p.Phase = PhaseHashing
			p.CurrentFile = relPath
			p.BytesDone = 0
			p.BytesTotal = fileSize
			p.SpeedBPS = 0
			p.SegmentIndex = 0
			p.SegmentTotal = 0
			p.UploadThreads = cfg.UploadConcurrency
			p.Message = "正在计算文件 SHA-256 校验值..."
		})

		shaHex, hashedSize, hashErr := r2.ComputeFileSHA256(ctx, localPath, func(done, total int64) {
			bps := hashSpeed.Observe(done)
			e.updateTaskProgress(taskID, func(p *TaskProgress) {
				p.Phase = PhaseHashing
				p.CurrentFile = relPath
				p.BytesDone = done
				p.BytesTotal = total
				p.SpeedBPS = bps
				p.SegmentIndex = 0
				p.SegmentTotal = 0
				p.UploadThreads = cfg.UploadConcurrency
			})
		})
		if hashErr != nil {
			e.handleWorkerError(ctx, taskID, config.RoleUploader, hashErr)
			return
		}
		fileSize = hashedSize

		// Step (c.2): Upload file to R2 (<prefix>files/<relPath>).
		remoteKey := cfg.Prefix + "files/" + relPath
		upSpeed := newSpeedTracker()
		e.updateTaskProgress(taskID, func(p *TaskProgress) {
			p.Active = true
			p.Role = config.RoleUploader
			p.Phase = PhaseUploading
			p.CurrentFile = relPath
			p.BytesDone = 0
			p.BytesTotal = fileSize
			p.SpeedBPS = 0
			p.SegmentIndex = 0
			p.SegmentTotal = 0
			p.UploadThreads = cfg.UploadConcurrency
			p.Message = "正在分片上传至 Cloudflare R2..."
		})

		upErr := tm.UploadFile(ctx, localPath, remoteKey, shaHex, mtimeUnix, func(ev r2.ProgressEvent) {
			bps := upSpeed.Observe(ev.BytesDone)
			e.updateTaskProgress(taskID, func(p *TaskProgress) {
				p.Phase = PhaseUploading
				p.CurrentFile = relPath
				p.BytesDone = ev.BytesDone
				p.BytesTotal = ev.BytesTotal
				p.SpeedBPS = bps
				p.SegmentIndex = 0
				p.SegmentTotal = 0
				p.UploadThreads = cfg.UploadConcurrency
			})
		})
		if upErr != nil {
			e.handleWorkerError(ctx, taskID, config.RoleUploader, upErr)
			return
		}

		// Step (c.3): Persist StatusWaitingRemote & flush shared remote usage ledger.
		if e.store != nil {
			if err := e.store.UpsertFile(cfg.SyncDir, state.FileRecord{
				RelPath:     relPath,
				Status:      state.StatusWaitingRemote,
				SyncedSize:  fileSize,
				SyncedMtime: mtimeUnix,
				SHA256:      shaHex,
				RemoteKey:   remoteKey,
				UpdatedAt:   time.Now().Unix(),
			}); err != nil {
				e.failTask(taskID, config.RoleUploader, err)
				return
			}
		}
		e.emitFilesChanged()

		if err := e.syncRemoteLedger(ctx, cfg, tm); err != nil {
			e.handleWorkerError(ctx, taskID, config.RoleUploader, err)
			return
		}

		// Step (c.4): Poll HeadObject until downloader verifies and deletes object from R2 (404).
		if err := e.waitUntilRemoteDeleted(ctx, taskID, cfg, qg, tm, remoteKey, relPath, fileSize, fileSize, 0, 0, false); err != nil {
			e.handleWorkerError(ctx, taskID, config.RoleUploader, err)
			return
		}

		// Step (c.5): Persist StatusSynced and notify file list subscribers.
		if e.store != nil {
			if err := e.store.UpsertFile(cfg.SyncDir, state.FileRecord{
				RelPath:     relPath,
				Status:      state.StatusSynced,
				SyncedSize:  fileSize,
				SyncedMtime: mtimeUnix,
				SHA256:      shaHex,
				RemoteKey:   remoteKey,
				UpdatedAt:   time.Now().Unix(),
			}); err != nil {
				e.failTask(taskID, config.RoleUploader, err)
				return
			}
		}

		lastSyncedFile = relPath
		lastSyncedSize = fileSize

		e.mu.Lock()
		if e.activeTaskID == taskID {
			e.currentUploadRel = ""
			e.batchCompleted++
			e.progress.QueueCompleted = e.batchCompleted
			e.progress.QueueRemaining = len(e.uploadQueue)
		}
		e.mu.Unlock()

		e.emitFilesChanged()
	}
}

func (e *Engine) segmentSize() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.opts.SegmentSize <= 0 {
		return r2.DefaultRelaySegmentBytes
	}
	return e.opts.SegmentSize
}

func (e *Engine) preFlightAndDrain(
	ctx context.Context,
	taskID uint64,
	cfg config.Config,
	qg *r2.QuotaGuard,
	tm *r2.TransferManager,
	preFlightFn func() (r2.QuotaSnapshot, error),
) error {
	snap, preErr := preFlightFn()
	if snap.CheckedAt > 0 {
		e.emitQuota(snap)
	}

	var preQuotaErr *r2.QuotaExceededError
	isQuotaErr := errors.As(preErr, &preQuotaErr) && preQuotaErr != nil
	if preErr != nil && !isQuotaErr {
		return preErr
	}

	if len(snap.RelayPendingObjects) > 0 {
		// Only block before draining if monthly Class A/B operation limits themselves
		// cannot even afford HeadObject polling; storage overages caused by in-flight
		// relay objects will clear once the downloader pulls and deletes them.
		if isQuotaErr && (snap.UsedClassAOps > r2.SafeClassALimitOps || snap.UsedClassBOps+1 > r2.SafeClassBLimitOps) {
			return preErr
		}

		if err := e.drainPendingObjects(ctx, taskID, cfg, qg, tm, snap.RelayPendingObjects); err != nil {
			return err
		}

		snap, preErr = preFlightFn()
		if snap.CheckedAt > 0 {
			e.emitQuota(snap)
		}
	}

	return preErr
}

func (e *Engine) drainPendingObjects(
	ctx context.Context,
	taskID uint64,
	cfg config.Config,
	qg *r2.QuotaGuard,
	tm *r2.TransferManager,
	pending []r2.ObjectMeta,
) error {
	copied := make([]r2.ObjectMeta, len(pending))
	copy(copied, pending)
	sortPendingObjects(copied)

	for _, pobj := range copied {
		waitTotal := pobj.Size
		if pobj.TotalSize > 0 {
			waitTotal = pobj.TotalSize
		}
		if err := e.waitUntilRemoteDeleted(ctx, taskID, cfg, qg, tm, pobj.Key, pobj.RelPath, waitTotal, waitTotal, pobj.SegmentIndex, pobj.SegmentTotal, true); err != nil {
			return err
		}
		if e.store != nil {
			if rec, ok := e.store.GetFile(cfg.SyncDir, pobj.RelPath); ok && rec.Status == state.StatusWaitingRemote {
				if rec.SegmentTotal <= 1 || rec.SegmentIndex >= rec.SegmentTotal {
					rec.Status = state.StatusSynced
					rec.SegmentIndex = 0
					rec.SegmentTotal = 0
					rec.SegmentBaseSize = 0
					rec.SessionID = ""
					rec.UpdatedAt = time.Now().Unix()
					_ = e.store.UpsertFile(cfg.SyncDir, rec)
					e.emitFilesChanged()
				}
			}
		}
	}
	return nil
}

func (e *Engine) relayMultiSegmentFile(
	ctx context.Context,
	taskID uint64,
	cfg config.Config,
	tm *r2.TransferManager,
	qg *r2.QuotaGuard,
	relPath string,
	startSegIdx int,
	resumedRec *state.FileRecord,
) error {
	localPath := filepath.Join(filepath.Clean(cfg.SyncDir), filepath.FromSlash(relPath))

	var (
		segBaseSize   int64
		segTotal      int
		totalSize     int64
		expectedMtime int64
		totalSHA      string
		sessionID     string
	)

	markFailed := func() {
		if e.store != nil {
			_ = e.store.UpsertFile(cfg.SyncDir, state.FileRecord{
				RelPath:     relPath,
				Status:      state.StatusFailed,
				SyncedSize:  totalSize,
				SyncedMtime: expectedMtime,
				SHA256:      totalSHA,
				UpdatedAt:   time.Now().Unix(),
			})
			e.emitFilesChanged()
		}
	}
	hasPriorUploadedSeg := resumedRec != nil

	if resumedRec != nil {
		segBaseSize = resumedRec.SegmentBaseSize
		segTotal = resumedRec.SegmentTotal
		totalSize = resumedRec.SyncedSize
		expectedMtime = resumedRec.SyncedMtime
		totalSHA = strings.ToLower(strings.TrimSpace(resumedRec.SHA256))
		sessionID = strings.TrimSpace(resumedRec.SessionID)

		if segBaseSize <= 0 {
			return fmt.Errorf("cannot resume segmented relay for %q: missing segmentBaseSize", relPath)
		}
		if segTotal < 2 || startSegIdx < 2 || startSegIdx > segTotal {
			return fmt.Errorf("cannot resume segmented relay for %q: invalid segment cursor %d/%d", relPath, startSegIdx, segTotal)
		}
		if sessionID == "" {
			return fmt.Errorf("cannot resume segmented relay for %q: missing sessionId", relPath)
		}
		if totalSHA == "" {
			return fmt.Errorf("cannot resume segmented relay for %q: missing total sha256", relPath)
		}
		if totalSize <= 0 || int(ceilDivInt64(totalSize, segBaseSize)) != segTotal {
			return fmt.Errorf("cannot resume segmented relay for %q: inconsistent size %d / base %d / total %d", relPath, totalSize, segBaseSize, segTotal)
		}
		if err := verifySourceUnchanged(localPath, relPath, totalSize, expectedMtime); err != nil {
			markFailed()
			return err
		}
	} else {
		segBaseSize = e.segmentSize()
		if startSegIdx != 1 {
			return fmt.Errorf("fresh segmented relay for %q must start at segment 1, got %d", relPath, startSegIdx)
		}
		fileInfo, err := os.Stat(localPath)
		if err != nil {
			return fmt.Errorf("stat %q: %w", relPath, err)
		}
		totalSize = fileInfo.Size()
		expectedMtime = fileInfo.ModTime().Unix()
		segTotal = int(ceilDivInt64(totalSize, segBaseSize))
		if segTotal < 2 {
			return fmt.Errorf("file %q (%d B) does not require multi-segment relay at segmentSize %d", relPath, totalSize, segBaseSize)
		}
		sessionID, err = newRelaySessionID()
		if err != nil {
			return fmt.Errorf("generate segment session id: %w", err)
		}
	}

	buildRemaining := func(fromSeg int) (int64, []int64) {
		rem := make([]int64, 0, segTotal-fromSeg+1)
		for s := fromSeg; s <= segTotal; s++ {
			offset := int64(s-1) * segBaseSize
			length := segBaseSize
			if left := totalSize - offset; left < length {
				length = left
			}
			rem = append(rem, length)
		}
		return rem[0], rem
	}

	// Pre-flight across all remaining segments before hashing or uploading startSegIdx.
	curLen, remSizes := buildRemaining(startSegIdx)
	e.updateTaskProgress(taskID, func(p *TaskProgress) {
		p.Active = true
		p.Role = config.RoleUploader
		p.Phase = PhasePreFlight
		p.CurrentFile = relPath
		p.BytesDone = int64(startSegIdx-1) * segBaseSize
		p.BytesTotal = totalSize
		p.SpeedBPS = 0
		p.SegmentIndex = startSegIdx
		p.SegmentTotal = segTotal
		p.UploadThreads = cfg.UploadConcurrency
		p.Message = fmt.Sprintf("正在执行分段 %d/%d 及剩余分段额度预检...", startSegIdx, segTotal)
		p.LastError = ""
	})
	if err := e.preFlightAndDrain(ctx, taskID, cfg, qg, tm, func() (r2.QuotaSnapshot, error) {
		return qg.PreFlightUploadSegments(ctx, cfg, curLen, remSizes)
	}); err != nil {
		return err
	}

	if resumedRec == nil {
		if err := verifySourceUnchanged(localPath, relPath, totalSize, expectedMtime); err != nil {
			return err
		}

		hashSpeed := newSpeedTracker()
		e.updateTaskProgress(taskID, func(p *TaskProgress) {
			p.Active = true
			p.Role = config.RoleUploader
			p.Phase = PhaseHashing
			p.CurrentFile = relPath
			p.BytesDone = 0
			p.BytesTotal = totalSize
			p.SpeedBPS = 0
			p.SegmentIndex = 1
			p.SegmentTotal = segTotal
			p.UploadThreads = cfg.UploadConcurrency
			p.Message = fmt.Sprintf("正在计算大文件整文件 SHA-256（共 %d 段）...", segTotal)
		})

		shaHex, hashedSize, hashErr := r2.ComputeFileSHA256(ctx, localPath, func(done, total int64) {
			bps := hashSpeed.Observe(done)
			e.updateTaskProgress(taskID, func(p *TaskProgress) {
				p.Phase = PhaseHashing
				p.CurrentFile = relPath
				p.BytesDone = done
				p.BytesTotal = total
				p.SpeedBPS = bps
				p.SegmentIndex = 1
				p.SegmentTotal = segTotal
				p.UploadThreads = cfg.UploadConcurrency
			})
		})
		if hashErr != nil {
			return hashErr
		}
		if hashedSize != totalSize {
			return fmt.Errorf("source file %q size changed during hashing (%d->%d)", relPath, totalSize, hashedSize)
		}
		if err := verifySourceUnchanged(localPath, relPath, totalSize, expectedMtime); err != nil {
			return err
		}
		totalSHA = shaHex
	}

	for segIdx := startSegIdx; segIdx <= segTotal; segIdx++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := verifySourceUnchanged(localPath, relPath, totalSize, expectedMtime); err != nil {
			if hasPriorUploadedSeg {
				markFailed()
			}
			return err
		}

		segOffset := int64(segIdx-1) * segBaseSize
		segLen := segBaseSize
		if left := totalSize - segOffset; left < segLen {
			segLen = left
		}

		if segIdx > startSegIdx {
			segCurLen, segRemSizes := buildRemaining(segIdx)
			e.updateTaskProgress(taskID, func(p *TaskProgress) {
				p.Active = true
				p.Role = config.RoleUploader
				p.Phase = PhasePreFlight
				p.CurrentFile = relPath
				p.BytesDone = segOffset
				p.BytesTotal = totalSize
				p.SpeedBPS = 0
				p.SegmentIndex = segIdx
				p.SegmentTotal = segTotal
				p.UploadThreads = cfg.UploadConcurrency
				p.Message = fmt.Sprintf("正在执行分段 %d/%d 及剩余分段额度预检...", segIdx, segTotal)
				p.LastError = ""
			})
			if err := e.preFlightAndDrain(ctx, taskID, cfg, qg, tm, func() (r2.QuotaSnapshot, error) {
				return qg.PreFlightUploadSegments(ctx, cfg, segCurLen, segRemSizes)
			}); err != nil {
				return err
			}
			if err := verifySourceUnchanged(localPath, relPath, totalSize, expectedMtime); err != nil {
				if hasPriorUploadedSeg {
					markFailed()
				}
				return err
			}
		}

		segHashSpeed := newSpeedTracker()
		e.updateTaskProgress(taskID, func(p *TaskProgress) {
			p.Active = true
			p.Role = config.RoleUploader
			p.Phase = PhaseHashing
			p.CurrentFile = relPath
			p.BytesDone = segOffset
			p.BytesTotal = totalSize
			p.SpeedBPS = 0
			p.SegmentIndex = segIdx
			p.SegmentTotal = segTotal
			p.UploadThreads = cfg.UploadConcurrency
			p.Message = fmt.Sprintf("正在计算分段 %d/%d 的 SHA-256 校验值...", segIdx, segTotal)
		})

		segSHA, hashErr := r2.ComputeSectionSHA256(ctx, localPath, segOffset, segLen, func(done, _ int64) {
			bps := segHashSpeed.Observe(done)
			e.updateTaskProgress(taskID, func(p *TaskProgress) {
				p.Phase = PhaseHashing
				p.CurrentFile = relPath
				p.BytesDone = segOffset + done
				p.BytesTotal = totalSize
				p.SpeedBPS = bps
				p.SegmentIndex = segIdx
				p.SegmentTotal = segTotal
				p.UploadThreads = cfg.UploadConcurrency
			})
		})
		if hashErr != nil {
			return hashErr
		}
		if err := verifySourceUnchanged(localPath, relPath, totalSize, expectedMtime); err != nil {
			if hasPriorUploadedSeg {
				markFailed()
			}
			return err
		}

		segKey := cfg.Prefix + "files/" + r2.FormatSegmentRelPath(relPath, segIdx, segTotal)
		upSpeed := newSpeedTracker()
		e.updateTaskProgress(taskID, func(p *TaskProgress) {
			p.Active = true
			p.Role = config.RoleUploader
			p.Phase = PhaseUploading
			p.CurrentFile = relPath
			p.BytesDone = segOffset
			p.BytesTotal = totalSize
			p.SpeedBPS = 0
			p.SegmentIndex = segIdx
			p.SegmentTotal = segTotal
			p.UploadThreads = cfg.UploadConcurrency
			p.Message = fmt.Sprintf("正在并发上传分段 %d/%d 至 Cloudflare R2...", segIdx, segTotal)
		})

		upErr := tm.UploadSection(ctx, localPath, segKey, r2.SegmentUploadSpec{
			SessionID:    sessionID,
			SegmentIndex: segIdx,
			SegmentTotal: segTotal,
			Offset:       segOffset,
			Length:       segLen,
			SegmentSHA:   segSHA,
			TotalSize:    totalSize,
			TotalSHA:     totalSHA,
			MtimeUnix:    expectedMtime,
		}, func(ev r2.ProgressEvent) {
			bps := upSpeed.Observe(ev.BytesDone)
			e.updateTaskProgress(taskID, func(p *TaskProgress) {
				p.Phase = PhaseUploading
				p.CurrentFile = relPath
				p.BytesDone = segOffset + ev.BytesDone
				p.BytesTotal = totalSize
				p.SpeedBPS = bps
				p.SegmentIndex = segIdx
				p.SegmentTotal = segTotal
				p.UploadThreads = cfg.UploadConcurrency
			})
		})
		if upErr != nil {
			return upErr
		}

		if e.store != nil {
			if err := e.store.UpsertFile(cfg.SyncDir, state.FileRecord{
				RelPath:         relPath,
				Status:          state.StatusWaitingRemote,
				SyncedSize:      totalSize,
				SyncedMtime:     expectedMtime,
				SHA256:          totalSHA,
				RemoteKey:       segKey,
				SegmentIndex:    segIdx,
				SegmentTotal:    segTotal,
				SegmentBaseSize: segBaseSize,
				SessionID:       sessionID,
				UpdatedAt:       time.Now().Unix(),
			}); err != nil {
				return err
			}
		}
		e.emitFilesChanged()

		if err := e.syncRemoteLedger(ctx, cfg, tm); err != nil {
			return err
		}

		if err := e.waitUntilRemoteDeleted(ctx, taskID, cfg, qg, tm, segKey, relPath, segOffset+segLen, totalSize, segIdx, segTotal, false); err != nil {
			return err
		}
		hasPriorUploadedSeg = true
	}

	if e.store != nil {
		finalKey := cfg.Prefix + "files/" + r2.FormatSegmentRelPath(relPath, segTotal, segTotal)
		if err := e.store.UpsertFile(cfg.SyncDir, state.FileRecord{
			RelPath:     relPath,
			Status:      state.StatusSynced,
			SyncedSize:  totalSize,
			SyncedMtime: expectedMtime,
			SHA256:      totalSHA,
			RemoteKey:   finalKey,
			UpdatedAt:   time.Now().Unix(),
		}); err != nil {
			return err
		}
	}
	e.emitFilesChanged()
	return nil
}

func (e *Engine) waitUntilRemoteDeleted(
	ctx context.Context,
	taskID uint64,
	cfg config.Config,
	qg *r2.QuotaGuard,
	tm *r2.TransferManager,
	remoteKey, relPath string,
	bytesDone, bytesTotal int64,
	segIndex, segTotal int,
	immediateFirstCheck bool,
) error {
	waitStarted := time.Now()

	if immediateFirstCheck {
		if err := qg.PreFlightHeadPoll(ctx, cfg); err != nil {
			return err
		}
		_, exists, err := tm.HeadObject(ctx, remoteKey)
		if err != nil {
			return err
		}
		if !exists {
			return nil
		}
	}

	e.updateTaskProgress(taskID, func(p *TaskProgress) {
		p.Active = true
		p.Role = config.RoleUploader
		p.Phase = PhaseWaitingRemote
		p.CurrentFile = relPath
		p.BytesDone = bytesDone
		p.BytesTotal = bytesTotal
		p.SpeedBPS = 0
		p.UploadThreads = cfg.UploadConcurrency
		if segTotal >= 2 {
			p.SegmentIndex = segIndex
			p.SegmentTotal = segTotal
			p.Message = fmt.Sprintf("分段 %d/%d 已上传至 R2，正在等待下载端接收校验并清理...", segIndex, segTotal)
		} else {
			p.SegmentIndex = 0
			p.SegmentTotal = 0
			p.Message = "已上传至 R2，正在等待下载端接收校验并清理 R2 对象..."
		}
	})

	for {
		interval, wakeCh := e.nextHeadPollInterval(waitStarted)
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-wakeCh:
			timer.Stop()
			continue
		case <-timer.C:
		}

		if err := qg.PreFlightHeadPoll(ctx, cfg); err != nil {
			return err
		}
		_, exists, err := tm.HeadObject(ctx, remoteKey)
		if err != nil {
			return err
		}
		if !exists {
			return nil
		}
	}
}

func (e *Engine) nextHeadPollInterval(waitStarted time.Time) (time.Duration, chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()

	interval := e.opts.InitialHeadPollInterval
	if time.Since(waitStarted) >= e.opts.HeadPollBackoffAfter {
		interval = e.opts.ExtendedHeadPollInterval
	}
	return interval, e.optsWakeCh
}

func (e *Engine) runAutoDownloadPoller(ctx context.Context, done chan struct{}, interval time.Duration) {
	defer func() {
		close(done)
		e.wg.Done()
	}()

	if interval <= 0 {
		interval = 60 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = e.executeDownloadCheck(ctx, true)
		}
	}
}

func (e *Engine) executeDownloadCheck(parentCtx context.Context, skipIfActive bool) error {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if err := parentCtx.Err(); err != nil {
		return err
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("engine is closed")
	}
	if e.uploadRunning || e.downloadRunning {
		e.mu.Unlock()
		if skipIfActive {
			return nil
		}
		return ErrTaskAlreadyActive
	}
	cfg := e.cfg.Normalized()
	if err := cfg.ValidateForSync(); err != nil {
		e.mu.Unlock()
		return err
	}

	e.activeTaskID++
	taskID := e.activeTaskID
	taskCtx, taskCancel := context.WithCancel(parentCtx)
	// Ensure e.Close() also cancels taskCtx even if parentCtx was context.Background().
	stopLink := context.AfterFunc(e.baseCtx, taskCancel)
	e.activeCancel = taskCancel
	e.downloadRunning = true
	e.wg.Add(1)
	e.mu.Unlock()

	defer func() {
		stopLink()
		taskCancel()
		e.mu.Lock()
		if e.activeTaskID == taskID {
			e.activeCancel = nil
			e.downloadRunning = false
		}
		e.mu.Unlock()
		e.wg.Done()
	}()

	e.updateTaskProgress(taskID, func(p *TaskProgress) {
		p.Active = true
		p.Role = config.RoleDownloader
		p.Phase = PhasePreFlight
		p.CurrentFile = ""
		p.BytesDone = 0
		p.BytesTotal = 0
		p.SpeedBPS = 0
		p.QueueCompleted = 0
		p.QueueTotal = 0
		p.QueueRemaining = 0
		p.SegmentIndex = 0
		p.SegmentTotal = 0
		p.UploadThreads = 0
		p.Message = "正在检查 R2 待接收文件与免费额度..."
		p.LastError = ""
	})

	_, tm, qg, err := e.buildClients(cfg)
	if err != nil {
		e.failTask(taskID, config.RoleDownloader, err)
		return err
	}

	snap, pendingObjs, err := qg.PreFlightDownload(taskCtx, cfg)
	if snap.CheckedAt > 0 {
		e.emitQuota(snap)
	}
	if err != nil {
		e.handleWorkerError(taskCtx, taskID, config.RoleDownloader, err)
		return err
	}

	if len(pendingObjs) == 0 {
		e.finishTaskWithProgress(taskID, func(p *TaskProgress) {
			p.Active = false
			p.Role = config.RoleDownloader
			p.Phase = PhaseIdle
			p.CurrentFile = ""
			p.BytesDone = 0
			p.BytesTotal = 0
			p.SpeedBPS = 0
			p.QueueCompleted = 0
			p.QueueTotal = 0
			p.QueueRemaining = 0
			p.SegmentIndex = 0
			p.SegmentTotal = 0
			p.UploadThreads = 0
			p.Message = "暂无待接收的中转文件"
		})
		return nil
	}

	sortPendingObjects(pendingObjs)
	total := len(pendingObjs)
	var (
		lastFile      string
		lastSize      int64
		lastBytesDone int64
		lastFinalized = true
		lastSegIdx    int
		lastSegTot    int
	)

	for idx, obj := range pendingObjs {
		if err := taskCtx.Err(); err != nil {
			e.handleWorkerError(taskCtx, taskID, config.RoleDownloader, err)
			return err
		}

		remaining := total - idx - 1

		// Hydrate SHA256/OrigMtime/segment metadata once via HeadObject when ListObjects omitted user metadata,
		// avoiding a duplicate HeadObject inside DownloadObjectAndCleanup while preserving metadata for progress and history.
		if strings.TrimSpace(obj.SHA256) == "" || (obj.SegmentTotal >= 2 && (obj.SegmentID == "" || obj.TotalSize <= 0)) {
			headMeta, exists, headErr := tm.HeadObject(taskCtx, obj.Key)
			if headErr != nil {
				e.handleWorkerError(taskCtx, taskID, config.RoleDownloader, headErr)
				return headErr
			}
			if !exists {
				// Object was already deleted concurrently; continue cleanly.
				continue
			}
			obj.SHA256 = headMeta.SHA256
			obj.Size = headMeta.Size
			obj.OrigMtime = headMeta.OrigMtime
			if headMeta.SegmentID != "" {
				obj.SegmentID = headMeta.SegmentID
			}
			if headMeta.SegmentIndex > 0 {
				obj.SegmentIndex = headMeta.SegmentIndex
			}
			if headMeta.SegmentTotal > 0 {
				obj.SegmentTotal = headMeta.SegmentTotal
			}
			if headMeta.SegmentOffset > 0 || headMeta.SegmentID != "" {
				obj.SegmentOffset = headMeta.SegmentOffset
			}
			if headMeta.TotalSize > 0 {
				obj.TotalSize = headMeta.TotalSize
			}
			if headMeta.TotalSHA256 != "" {
				obj.TotalSHA256 = headMeta.TotalSHA256
			}
			if obj.RelPath == "" && headMeta.RelPath != "" {
				obj.RelPath = headMeta.RelPath
			}
		}

		logicalRel := obj.RelPath
		if parsedRel, parsedIdx, parsedTot, ok := r2.ParseSegmentRelPath(obj.RelPath); ok {
			logicalRel = parsedRel
			if obj.SegmentIndex == 0 {
				obj.SegmentIndex = parsedIdx
			}
			if obj.SegmentTotal == 0 {
				obj.SegmentTotal = parsedTot
			}
		}

		segIdx := 0
		segTot := 0
		initBytesDone := int64(0)
		displayTotal := obj.Size
		if obj.SegmentTotal >= 2 {
			segIdx = obj.SegmentIndex
			segTot = obj.SegmentTotal
			initBytesDone = obj.SegmentOffset
			if obj.TotalSize > 0 {
				displayTotal = obj.TotalSize
			}
		}

		dlSpeed := newSpeedTrackerAt(initBytesDone)
		verifySpeed := newSpeedTrackerAt(initBytesDone)

		e.updateTaskProgress(taskID, func(p *TaskProgress) {
			p.Active = true
			p.Role = config.RoleDownloader
			p.Phase = PhaseDownloading
			p.CurrentFile = logicalRel
			p.BytesDone = initBytesDone
			p.BytesTotal = displayTotal
			p.SpeedBPS = 0
			p.QueueCompleted = idx
			p.QueueTotal = total
			p.QueueRemaining = remaining
			p.SegmentIndex = segIdx
			p.SegmentTotal = segTot
			p.UploadThreads = 0
			if segTot >= 2 {
				p.Message = fmt.Sprintf("正在下载分段 %d/%d 并原位拼接...", segIdx, segTot)
			} else {
				p.Message = "正在分块下载中转文件..."
			}
		})

		res, dlErr := tm.DownloadObjectAndCleanup(taskCtx, obj, cfg.SyncDir, func(ev r2.ProgressEvent) {
			// DownloadObjectAndCleanup already emits whole-file cumulative bytes for segmented objects.
			done := ev.BytesDone
			tot := ev.BytesTotal
			if tot <= 0 {
				tot = displayTotal
			}
			if ev.Stage == "verifying" {
				bps := verifySpeed.Observe(done)
				e.updateTaskProgress(taskID, func(p *TaskProgress) {
					p.Phase = PhaseVerifyingCleaning
					p.CurrentFile = logicalRel
					p.BytesDone = done
					p.BytesTotal = tot
					p.SpeedBPS = bps
					p.SegmentIndex = segIdx
					p.SegmentTotal = segTot
					p.UploadThreads = 0
					if segTot >= 2 {
						p.Message = fmt.Sprintf("正在校验分段 %d/%d 并清理 R2 对象...", segIdx, segTot)
					} else {
						p.Message = "正在执行 SHA-256 完整性校验并清理 R2 对象..."
					}
				})
				return
			}
			bps := dlSpeed.Observe(done)
			e.updateTaskProgress(taskID, func(p *TaskProgress) {
				p.Phase = PhaseDownloading
				p.CurrentFile = logicalRel
				p.BytesDone = done
				p.BytesTotal = tot
				p.SpeedBPS = bps
				p.SegmentIndex = segIdx
				p.SegmentTotal = segTot
				p.UploadThreads = 0
			})
		})
		if dlErr != nil {
			e.handleWorkerError(taskCtx, taskID, config.RoleDownloader, dlErr)
			return dlErr
		}

		if res.Finalized && e.store != nil {
			histRel := res.LogicalRelPath
			if histRel == "" {
				histRel = logicalRel
			}
			histSize := res.FinalSize
			if histSize == 0 {
				histSize = displayTotal
			}
			histSHA := strings.ToLower(strings.TrimSpace(res.FinalSHA256))
			if histSHA == "" {
				histSHA = strings.ToLower(strings.TrimSpace(obj.SHA256))
			}
			if err := e.store.AddDownloadHistory(state.DownloadRecord{
				RelPath:     histRel,
				Size:        histSize,
				SHA256:      histSHA,
				CompletedAt: time.Now().Unix(),
			}); err != nil {
				e.failTask(taskID, config.RoleDownloader, err)
				return err
			}
		}

		if err := e.syncRemoteLedger(taskCtx, cfg, tm); err != nil {
			e.handleWorkerError(taskCtx, taskID, config.RoleDownloader, err)
			return err
		}

		lastFile = logicalRel
		lastFinalized = res.Finalized
		if res.Finalized {
			lastSize = res.FinalSize
			lastBytesDone = res.FinalSize
			lastSegIdx = 0
			lastSegTot = 0
		} else {
			lastSize = displayTotal
			if res.Segmented {
				lastBytesDone = obj.SegmentOffset + obj.Size
				if lastBytesDone > lastSize {
					lastBytesDone = lastSize
				}
				lastSegIdx = res.SegmentIndex
				lastSegTot = res.SegmentTotal
			} else {
				lastBytesDone = displayTotal
				lastSegIdx = 0
				lastSegTot = 0
			}
		}
		e.emitFilesChanged()
	}

	if postSnap, qErr := qg.InspectQuota(taskCtx, cfg, false); qErr == nil {
		e.emitQuota(postSnap)
	}

	e.finishTaskWithProgress(taskID, func(p *TaskProgress) {
		p.Active = false
		p.Role = config.RoleDownloader
		p.Phase = PhaseCompleted
		p.CurrentFile = lastFile
		p.BytesTotal = lastSize
		p.SpeedBPS = 0
		p.QueueCompleted = total
		p.QueueTotal = total
		p.QueueRemaining = 0
		p.UploadThreads = 0
		if !lastFinalized && lastSegTot >= 2 {
			p.BytesDone = lastBytesDone
			p.SegmentIndex = lastSegIdx
			p.SegmentTotal = lastSegTot
			p.Message = fmt.Sprintf("分段 %d/%d 已接收校验并拼接至临时文件，等待后续分段上传", lastSegIdx, lastSegTot)
		} else {
			p.BytesDone = lastSize
			p.SegmentIndex = 0
			p.SegmentTotal = 0
			p.Message = "已接收校验并从 R2 清理中转文件"
		}
	})
	return nil
}

func (e *Engine) buildClients(cfg config.Config) (r2.RawS3API, *r2.TransferManager, *r2.QuotaGuard, error) {
	norm := cfg.Normalized()
	key := rawCacheKey(norm)

	e.mu.Lock()
	raw := e.cachedRaw
	cachedKey := e.cachedRawKey
	factory := e.rawFactory
	overridePartSize := e.opts.PartSize
	store := e.store
	analytics := e.analytics
	e.mu.Unlock()

	if raw == nil || cachedKey != key {
		if factory == nil {
			return nil, nil, nil, errors.New("raw S3 client factory is nil")
		}
		created, err := factory(norm)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("create R2 S3 client: %w", err)
		}
		e.mu.Lock()
		if rawCacheKey(e.cfg) == key {
			e.cachedRaw = created
			e.cachedRawKey = key
		}
		e.mu.Unlock()
		raw = created
	}

	onOps := func(classA, classB int64) {
		if store != nil && (classA > 0 || classB > 0) {
			utcMonth := time.Now().UTC().Format("2006-01")
			_, _ = store.AddOps(utcMonth, classA, classB)
		}
	}

	var (
		tm *r2.TransferManager
		qg *r2.QuotaGuard
	)
	if overridePartSize > 0 {
		tm = r2.NewTransferManagerWithConcurrency(raw, overridePartSize, norm.UploadConcurrency, onOps)
		qg = r2.NewQuotaGuard(raw, tm, analytics, store, overridePartSize)
	} else {
		tm = r2.NewTransferManagerForConfig(raw, norm.PartSizeMB, norm.UploadConcurrency, onOps)
		qg = r2.NewQuotaGuard(raw, tm, analytics, store, 0)
	}
	return raw, tm, qg, nil
}

func (e *Engine) syncRemoteLedger(ctx context.Context, cfg config.Config, tm *r2.TransferManager) error {
	utcMonth := time.Now().UTC().Format("2006-01")
	remoteLedger, err := tm.ReadRemoteLedger(ctx, cfg.Prefix, utcMonth)
	if err != nil {
		return err
	}

	var localA, localB int64
	if e.store != nil {
		localNow := e.store.GetOps(utcMonth)
		localA = localNow.ClassAOps
		localB = localNow.ClassBOps

		var diffA, diffB int64
		if remoteLedger.ClassAOps > localA {
			diffA = remoteLedger.ClassAOps - localA
			localA = remoteLedger.ClassAOps
		}
		if remoteLedger.ClassBOps > localB {
			diffB = remoteLedger.ClassBOps - localB
			localB = remoteLedger.ClassBOps
		}
		if diffA > 0 || diffB > 0 {
			_, _ = e.store.AddOps(utcMonth, diffA, diffB)
		}
	}

	mergedA := localA
	if remoteLedger.ClassAOps > mergedA {
		mergedA = remoteLedger.ClassAOps
	}
	mergedB := localB
	if remoteLedger.ClassBOps > mergedB {
		mergedB = remoteLedger.ClassBOps
	}

	// Include the 1 Class A PutObject op that WriteRemoteLedger itself performs.
	return tm.WriteRemoteLedger(ctx, cfg.Prefix, r2.RemoteLedger{
		Month:     utcMonth,
		ClassAOps: mergedA + 1,
		ClassBOps: mergedB,
		UpdatedAt: time.Now().UTC().Unix(),
	})
}

func (e *Engine) handleWorkerError(ctx context.Context, taskID uint64, role config.Role, err error) {
	if err == nil {
		return
	}
	var qErr *r2.QuotaExceededError
	if errors.As(err, &qErr) && qErr != nil {
		e.tripCircuitBreaker(taskID, role, *qErr)
		return
	}
	if errors.Is(err, context.Canceled) || ctx.Err() != nil {
		e.finishTaskWithProgress(taskID, func(p *TaskProgress) {
			p.Active = false
			p.Role = role
			p.Phase = PhaseIdle
			p.SpeedBPS = 0
			p.QueueRemaining = 0
			p.Message = "任务已取消"
		})
		return
	}
	e.failTask(taskID, role, err)
}

func (e *Engine) tripCircuitBreaker(taskID uint64, role config.Role, qErr r2.QuotaExceededError) {
	var (
		updatedCfg    config.Config
		cfgPath       string
		oldPollCancel context.CancelFunc
		progToEmit    *TaskProgress
		cb            EngineCallbacks
	)

	e.mu.Lock()
	if e.closed || e.activeTaskID != taskID {
		e.mu.Unlock()
		return
	}
	cb = e.cb
	cfgPath = e.cfgPath
	if role == config.RoleUploader || e.cfg.Role == config.RoleUploader {
		e.cfg.AutoUpload = false
	}
	if role == config.RoleDownloader || e.cfg.Role == config.RoleDownloader {
		e.cfg.AutoDownload = false
	}
	updatedCfg = e.cfg

	e.uploadRunning = false
	e.downloadRunning = false
	e.activeCancel = nil
	e.uploadQueue = nil
	e.queuedSet = make(map[string]struct{})
	e.currentUploadRel = ""

	if !e.cfg.AutoDownload && e.pollCancel != nil {
		oldPollCancel = e.pollCancel
		e.pollCancel = nil
		e.pollDone = nil
	}

	e.progress.Active = false
	e.progress.Role = role
	e.progress.Phase = PhaseError
	e.progress.SpeedBPS = 0
	e.progress.QueueRemaining = 0
	e.progress.Message = qErr.Error()
	e.progress.LastError = qErr.Error()
	cp := e.progress
	progToEmit = &cp
	e.mu.Unlock()

	if oldPollCancel != nil {
		oldPollCancel()
	}
	if cfgPath != "" {
		_ = config.Save(cfgPath, updatedCfg)
	}
	if qErr.Snapshot.CheckedAt > 0 {
		e.emitQuota(qErr.Snapshot)
	}
	if progToEmit != nil {
		e.emitProgress(*progToEmit)
	}
	if cb.OnRiskBlocked != nil {
		cb.OnRiskBlocked(qErr, updatedCfg)
	}
}

func (e *Engine) failTask(taskID uint64, role config.Role, err error) {
	e.finishTaskWithProgress(taskID, func(p *TaskProgress) {
		p.Active = false
		p.Role = role
		p.Phase = PhaseError
		p.SpeedBPS = 0
		p.QueueRemaining = 0
		p.Message = err.Error()
		p.LastError = err.Error()
	})
}

func (e *Engine) finishTaskWithProgress(taskID uint64, mutate func(*TaskProgress)) {
	var progToEmit *TaskProgress

	e.mu.Lock()
	if !e.closed && e.activeTaskID == taskID {
		e.uploadRunning = false
		e.downloadRunning = false
		e.activeCancel = nil
		e.uploadQueue = nil
		e.queuedSet = make(map[string]struct{})
		e.currentUploadRel = ""
		mutate(&e.progress)
		cp := e.progress
		progToEmit = &cp
	}
	e.mu.Unlock()

	if progToEmit != nil {
		e.emitProgress(*progToEmit)
	}
}

func (e *Engine) popNextUploadOrFinish(taskID uint64, syncDir, lastFile string, lastSize int64) (string, bool) {
	var progToEmit *TaskProgress

	e.mu.Lock()
	if e.closed || e.activeTaskID != taskID {
		e.mu.Unlock()
		return "", false
	}
	if len(e.uploadQueue) == 0 {
		if e.store != nil && len(e.store.ListWaitingRemote(syncDir)) > 0 {
			e.mu.Unlock()
			return "", true
		}
		e.uploadRunning = false
		e.currentUploadRel = ""
		e.activeCancel = nil
		e.progress.Active = false
		e.progress.Role = config.RoleUploader
		e.progress.Phase = PhaseCompleted
		e.progress.CurrentFile = lastFile
		e.progress.BytesDone = lastSize
		e.progress.BytesTotal = lastSize
		e.progress.SpeedBPS = 0
		e.progress.QueueCompleted = e.batchCompleted
		e.progress.QueueTotal = e.batchTotal
		e.progress.QueueRemaining = 0
		e.progress.SegmentIndex = 0
		e.progress.SegmentTotal = 0
		e.progress.UploadThreads = 0
		e.progress.Message = "全部同步接力任务已完成"
		e.progress.LastError = ""
		cp := e.progress
		progToEmit = &cp
		e.mu.Unlock()

		if progToEmit != nil {
			e.emitProgress(*progToEmit)
		}
		return "", false
	}

	next := e.uploadQueue[0]
	e.uploadQueue = e.uploadQueue[1:]
	delete(e.queuedSet, next)
	e.currentUploadRel = next
	e.progress.QueueCompleted = e.batchCompleted
	e.progress.QueueTotal = e.batchTotal
	e.progress.QueueRemaining = len(e.uploadQueue)
	cp := e.progress
	progToEmit = &cp
	e.mu.Unlock()

	if progToEmit != nil {
		e.emitProgress(*progToEmit)
	}
	return next, true
}

func (e *Engine) adjustSkippedQueueItem(taskID uint64) {
	e.mu.Lock()
	if e.activeTaskID == taskID {
		e.currentUploadRel = ""
		if e.batchTotal > e.batchCompleted {
			e.batchTotal--
		}
		e.progress.QueueTotal = e.batchTotal
		e.progress.QueueRemaining = len(e.uploadQueue)
	}
	e.mu.Unlock()
}

func (e *Engine) updateTaskProgress(taskID uint64, mutate func(*TaskProgress)) {
	var progToEmit *TaskProgress

	e.mu.Lock()
	if e.activeTaskID == taskID {
		mutate(&e.progress)
		cp := e.progress
		progToEmit = &cp
	}
	e.mu.Unlock()

	if progToEmit != nil {
		e.emitProgress(*progToEmit)
	}
}

func (e *Engine) emitProgress(p TaskProgress) {
	e.mu.Lock()
	fn := e.cb.OnProgress
	e.mu.Unlock()
	if fn != nil {
		fn(p)
	}
}

func (e *Engine) emitQuota(snap r2.QuotaSnapshot) {
	e.mu.Lock()
	fn := e.cb.OnQuota
	e.mu.Unlock()
	if fn != nil {
		fn(snap)
	}
}

func (e *Engine) emitFilesChanged() {
	e.mu.Lock()
	fn := e.cb.OnFilesChanged
	e.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func rawCacheKey(cfg config.Config) string {
	return strings.Join([]string{
		cfg.AccountID,
		cfg.AccessKeyID,
		cfg.SecretAccessKey,
		cfg.BucketName,
		strconv.Itoa(cfg.UploadConcurrency),
	}, "|")
}

func ceilDivInt64(a, b int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	q := a / b
	if a%b != 0 {
		q++
	}
	return q
}

func newRelaySessionID() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

func verifySourceUnchanged(localPath, relPath string, expectedSize, expectedMtime int64) error {
	st, err := os.Stat(localPath)
	if err != nil {
		return fmt.Errorf("stat source file %q during multi-segment relay: %w", relPath, err)
	}
	if st.Size() != expectedSize || st.ModTime().Unix() != expectedMtime {
		return fmt.Errorf(
			"source file %q was modified during multi-segment relay (size %d->%d, mtime %d->%d)",
			relPath, expectedSize, st.Size(), expectedMtime, st.ModTime().Unix(),
		)
	}
	return nil
}

func sortPendingObjects(objs []r2.ObjectMeta) {
	sort.Slice(objs, func(i, j int) bool {
		if !objs[i].LastModified.Equal(objs[j].LastModified) {
			return objs[i].LastModified.Before(objs[j].LastModified)
		}
		return objs[i].Key < objs[j].Key
	})
}

type speedSample struct {
	at    time.Time
	bytes int64
}

type speedTracker struct {
	mu      sync.Mutex
	samples []speedSample
	lastBPS int64
}

func newSpeedTracker() *speedTracker {
	return newSpeedTrackerAt(0)
}

func newSpeedTrackerAt(initialBytes int64) *speedTracker {
	if initialBytes < 0 {
		initialBytes = 0
	}
	return &speedTracker{
		samples: []speedSample{{at: time.Now(), bytes: initialBytes}},
	}
}

func (s *speedTracker) Observe(doneBytes int64) int64 {
	if doneBytes < 0 {
		doneBytes = 0
	}
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.samples) == 0 {
		s.samples = append(s.samples, speedSample{at: now, bytes: doneBytes})
		return 0
	}

	last := s.samples[len(s.samples)-1]
	if now.Sub(last.at) >= 40*time.Millisecond || doneBytes < last.bytes {
		s.samples = append(s.samples, speedSample{at: now, bytes: doneBytes})
	}

	// Prune samples older than 1.25s while keeping at least one anchor sample.
	cutoff := now.Add(-1250 * time.Millisecond)
	keepIdx := 0
	for keepIdx+1 < len(s.samples) && s.samples[keepIdx+1].at.Before(cutoff) {
		keepIdx++
	}
	if keepIdx > 0 {
		s.samples = append([]speedSample(nil), s.samples[keepIdx:]...)
	}

	anchor := s.samples[0]
	dt := now.Sub(anchor.at).Seconds()
	db := doneBytes - anchor.bytes
	if dt >= 0.005 && db >= 0 {
		s.lastBPS = int64(float64(db) / dt)
	}
	return s.lastBPS
}
