package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"time"

	wailsruntime "github.com/wailsapp/wails/v2/pkg/runtime"

	"syncfiles/internal/config"
	"syncfiles/internal/r2"
	"syncfiles/internal/state"
	"syncfiles/internal/syncer"
	"syncfiles/internal/updater"
	"syncfiles/internal/version"
)

const (
	EventTaskProgress  = "task:progress"
	EventQuotaUpdated  = "quota:updated"
	EventFilesChanged  = "files:changed"
	EventRiskBlocked   = "risk:blocked"
	EventConfigUpdated = "config:updated"
	EventUpdateStatus  = "update:status"
)

// DownloaderViewData bundles pending remote relay objects, local download history, and live quota.
type DownloaderViewData struct {
	Pending []r2.ObjectMeta        `json:"pending"`
	History []state.DownloadRecord `json:"history"`
	Quota   r2.QuotaSnapshot       `json:"quota"`
}

// RiskBlockedEvent is emitted on "risk:blocked" when the 95% free-tier pre-flight guard rejects execution.
type RiskBlockedEvent struct {
	Reasons         []string         `json:"reasons"`
	Snapshot        r2.QuotaSnapshot `json:"snapshot"`
	EstStorageDelta int64            `json:"estStorageDelta"`
	EstClassADelta  int64            `json:"estClassADelta"`
	EstClassBDelta  int64            `json:"estClassBDelta"`
	Config          *config.Config   `json:"config,omitempty"`
}

// Options configures file paths and injectable dependencies for App (supporting headless unit testing).
type Options struct {
	ConfigPath              string
	StorePath               string
	RawFactory              func(config.Config) (r2.RawS3API, error)
	Analytics               r2.AnalyticsAPI
	EngineOptions           syncer.EngineOptions
	UpdaterOptions          *updater.ManagerOptions
	EnableBackgroundUpdater bool
	EventSink               func(eventName string, data any)
	DirPicker               func(defaultDir string) (string, error)
	DirOpener               func(dir string) error
}

// App binds the Go synchronization core to the Wails v2 desktop frontend.
type App struct {
	mu              sync.RWMutex
	wg              sync.WaitGroup
	ctx             context.Context
	hasWailsRuntime bool

	cfgPath    string
	store      *state.Store
	rawFactory func(config.Config) (r2.RawS3API, error)
	analytics  r2.AnalyticsAPI
	engine     *syncer.Engine
	updater    *updater.Manager

	eventSink func(eventName string, data any)
	dirPicker func(defaultDir string) (string, error)
	dirOpener func(dir string) error
}

// NewApp constructs a production App using OS-standard configuration and state paths.
func NewApp() (*App, error) {
	cfgPath, err := config.DefaultConfigPath()
	if err != nil {
		return nil, err
	}
	storePath, err := state.DefaultStorePath()
	if err != nil {
		return nil, err
	}
	return NewAppWithOptions(Options{
		ConfigPath:              cfgPath,
		StorePath:               storePath,
		EnableBackgroundUpdater: true,
	})
}

// NewHeadlessApp constructs an App with custom paths, mock S3/Analytics factories, and an optional
// event sink so tests can exercise every bound method without a live Wails GUI window.
func NewHeadlessApp(
	cfgPath string,
	storePath string,
	rawFactory func(config.Config) (r2.RawS3API, error),
	analytics r2.AnalyticsAPI,
	engineOpts syncer.EngineOptions,
	eventSink func(eventName string, data any),
) (*App, error) {
	return NewAppWithOptions(Options{
		ConfigPath:    cfgPath,
		StorePath:     storePath,
		RawFactory:    rawFactory,
		Analytics:     analytics,
		EngineOptions: engineOpts,
		EventSink:     eventSink,
	})
}

// NewAppWithOptions initializes persistent state, loads user config, and starts the sync Engine.
func NewAppWithOptions(opts Options) (*App, error) {
	cfgPath := strings.TrimSpace(opts.ConfigPath)
	storePath := strings.TrimSpace(opts.StorePath)
	if storePath == "" {
		var err error
		storePath, err = state.DefaultStorePath()
		if err != nil {
			return nil, err
		}
	}

	var (
		cfg config.Config
		err error
	)
	if cfgPath != "" {
		cfg, err = config.Load(cfgPath)
		if err != nil {
			return nil, err
		}
	} else {
		cfg = config.DefaultConfig()
	}

	store, err := state.NewStore(storePath)
	if err != nil {
		return nil, err
	}

	rawFactory := opts.RawFactory
	if rawFactory == nil {
		rawFactory = func(c config.Config) (r2.RawS3API, error) {
			return r2.NewS3Client(c)
		}
	}

	analytics := opts.Analytics
	if analytics == nil && opts.RawFactory == nil {
		analytics = r2.NewGraphQLAnalyticsClient(nil, "")
	}

	a := &App{
		ctx:        context.Background(),
		cfgPath:    cfgPath,
		store:      store,
		rawFactory: rawFactory,
		analytics:  analytics,
		eventSink:  opts.EventSink,
		dirPicker:  opts.DirPicker,
		dirOpener:  opts.DirOpener,
	}

	uOpts := updater.ManagerOptions{}
	if opts.UpdaterOptions != nil {
		uOpts = *opts.UpdaterOptions
	}
	if uOpts.IsBusy == nil {
		uOpts.IsBusy = func() bool {
			a.mu.RLock()
			eng := a.engine
			a.mu.RUnlock()
			if eng == nil {
				return false
			}
			return eng.CurrentProgress().Active
		}
	}
	origOnStatus := uOpts.OnStatus
	uOpts.OnStatus = func(st updater.UpdateStatus) {
		if origOnStatus != nil {
			origOnStatus(st)
		}
		a.emit(EventUpdateStatus, st)
	}
	if uOpts.OnRestart == nil {
		targetOS := uOpts.GOOS
		if targetOS == "" {
			targetOS = goruntime.GOOS
		}
		uOpts.OnRestart = func(targetPath string) error {
			if err := updater.DefaultRelaunch(targetOS, targetPath); err != nil {
				return err
			}
			a.mu.RLock()
			ctx := a.ctx
			hasRT := a.hasWailsRuntime
			a.mu.RUnlock()
			if hasRT && ctx != nil && ctx.Value("frontend") != nil {
				wailsruntime.Quit(ctx)
			}
			return nil
		}
	}
	a.updater = updater.NewManager(cfg, uOpts)

	eng := syncer.NewEngineWithOptions(
		cfgPath,
		cfg,
		store,
		rawFactory,
		analytics,
		syncer.EngineCallbacks{
			OnProgress: func(p syncer.TaskProgress) {
				a.emit(EventTaskProgress, p)
				if !p.Active && a.updater != nil {
					a.updater.NotifyIdle()
				}
			},
			OnQuota: func(snap r2.QuotaSnapshot) {
				a.emit(EventQuotaUpdated, snap)
			},
			OnFilesChanged: func() {
				a.emit(EventFilesChanged, time.Now().UnixMilli())
			},
			OnRiskBlocked: func(qErr r2.QuotaExceededError, updatedCfg config.Config) {
				cfgCopy := updatedCfg
				a.emit(EventConfigUpdated, updatedCfg)
				a.emit(EventRiskBlocked, RiskBlockedEvent{
					Reasons:         append([]string(nil), qErr.Reasons...),
					Snapshot:        qErr.Snapshot,
					EstStorageDelta: qErr.EstStorageDelta,
					EstClassADelta:  qErr.EstClassADelta,
					EstClassBDelta:  qErr.EstClassBDelta,
					Config:          &cfgCopy,
				})
			},
		},
		opts.EngineOptions,
	)
	a.mu.Lock()
	a.engine = eng
	a.mu.Unlock()

	if opts.EnableBackgroundUpdater || opts.UpdaterOptions != nil {
		a.updater.Start()
	}

	return a, nil
}

// Startup records the Wails lifecycle context when running inside a live GUI shell.
func (a *App) Startup(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	hasRT := ctx.Value("events") != nil && ctx.Value("frontend") != nil

	a.mu.Lock()
	a.ctx = ctx
	a.hasWailsRuntime = hasRT
	a.mu.Unlock()
}

// Shutdown cleanly stops background updater, watchers, auto-pollers, and in-flight transfer tasks.
func (a *App) Shutdown(ctx context.Context) {
	if a.updater != nil {
		a.updater.Close()
	}
	if a.engine != nil {
		_ = a.engine.Close()
	}
	a.wg.Wait()
}

// GetVersion returns the normalized application version string.
func (a *App) GetVersion() string {
	return version.DisplayVersion()
}

// GetUpdateStatus returns the latest auto-updater lifecycle snapshot.
func (a *App) GetUpdateStatus() updater.UpdateStatus {
	if a.updater == nil {
		return updater.UpdateStatus{
			State:          updater.StateIdle,
			CurrentVersion: version.DisplayVersion(),
		}
	}
	return a.updater.Status()
}

// CheckForUpdate queries GitHub Releases for a newer version immediately.
func (a *App) CheckForUpdate() (updater.UpdateStatus, error) {
	if a.updater == nil {
		return updater.UpdateStatus{
			State:          updater.StateIdle,
			CurrentVersion: version.DisplayVersion(),
		}, errors.New("updater is not initialized")
	}
	return a.updater.CheckNow(a.baseContext())
}

// ApplyUpdate downloads (if needed), verifies SHA-256, and applies the available update
// (or parks in waiting_idle while a sync task is active).
func (a *App) ApplyUpdate() (updater.UpdateStatus, error) {
	if a.updater == nil {
		return updater.UpdateStatus{
			State:          updater.StateIdle,
			CurrentVersion: version.DisplayVersion(),
		}, errors.New("updater is not initialized")
	}
	return a.updater.DownloadAndApply(a.baseContext())
}

// GetConfig returns the current normalized user configuration.
func (a *App) GetConfig() config.Config {
	return a.engine.GetConfig()
}

// SaveConfig validates, normalizes, and persists cfg, updating background watchers and pollers.
func (a *App) SaveConfig(cfg config.Config) error {
	if err := a.engine.UpdateConfig(cfg); err != nil {
		return err
	}
	updated := a.engine.GetConfig()
	if a.updater != nil {
		a.updater.UpdateConfig(updated)
	}
	a.emit(EventConfigUpdated, updated)
	a.emit(EventFilesChanged, time.Now().UnixMilli())
	return nil
}

// SetAutomation updates uploader/downloader automation switches and poll interval atomically.
func (a *App) SetAutomation(autoUpload bool, autoDownload bool, pollIntervalSec int) (config.Config, error) {
	cfg := a.engine.GetConfig()
	cfg.AutoUpload = autoUpload
	cfg.AutoDownload = autoDownload
	cfg.PollIntervalSec = pollIntervalSec

	if err := a.engine.UpdateConfig(cfg); err != nil {
		return a.engine.GetConfig(), err
	}
	updated := a.engine.GetConfig()
	a.emit(EventConfigUpdated, updated)
	return updated, nil
}

// SelectDirectory opens a native directory chooser dialog (or injected headless picker in tests).
func (a *App) SelectDirectory() (string, error) {
	var defaultDir string
	if curr := strings.TrimSpace(a.engine.GetConfig().SyncDir); curr != "" {
		if st, err := os.Stat(curr); err == nil && st.IsDir() {
			defaultDir = curr
		}
	}

	a.mu.RLock()
	picker := a.dirPicker
	ctx := a.ctx
	hasRT := a.hasWailsRuntime
	a.mu.RUnlock()

	if picker != nil {
		return picker(defaultDir)
	}
	if !hasRT || ctx == nil || ctx.Value("frontend") == nil {
		return "", errors.New("当前环境未启用桌面窗口选择器，请直接输入本地同步目录路径")
	}

	return wailsruntime.OpenDirectoryDialog(ctx, wailsruntime.OpenDialogOptions{
		Title:            "选择本地同步目录",
		DefaultDirectory: defaultDir,
	})
}

// OpenSyncDirectory opens the configured SyncDir in Finder (macOS) or Explorer (Windows 10).
func (a *App) OpenSyncDirectory() error {
	rawDir := strings.TrimSpace(a.engine.GetConfig().SyncDir)
	if rawDir == "" {
		return errors.New("请先在设置中配置本地同步目录")
	}

	cleanDir := filepath.Clean(rawDir)
	st, err := os.Stat(cleanDir)
	if err != nil {
		return fmt.Errorf("本地同步目录不存在或无法访问: %w", err)
	}
	if !st.IsDir() {
		return fmt.Errorf("同步路径不是文件夹: %s", cleanDir)
	}

	a.mu.RLock()
	opener := a.dirOpener
	a.mu.RUnlock()

	if opener != nil {
		return opener(cleanDir)
	}

	var cmd *exec.Cmd
	switch goruntime.GOOS {
	case "darwin":
		cmd = exec.Command("open", cleanDir)
	case "windows":
		cmd = exec.Command("explorer", filepath.FromSlash(cleanDir))
	default:
		cmd = exec.Command("xdg-open", cleanDir)
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() {
		_ = cmd.Wait()
	}()
	return nil
}

// TestConnection verifies R2 S3 connectivity and inspects current free-tier quota for draft settings.
func (a *App) TestConnection(cfg config.Config) (r2.QuotaSnapshot, error) {
	norm := cfg.Normalized()
	if norm.AccountID == "" {
		return r2.QuotaSnapshot{}, errors.New("请填写 Cloudflare Account ID")
	}
	if norm.AccessKeyID == "" {
		return r2.QuotaSnapshot{}, errors.New("请填写 R2 Access Key ID")
	}
	if norm.SecretAccessKey == "" {
		return r2.QuotaSnapshot{}, errors.New("请填写 R2 Secret Access Key")
	}
	if norm.BucketName == "" {
		return r2.QuotaSnapshot{}, errors.New("请填写 Bucket Name")
	}

	raw, err := a.rawFactory(norm)
	if err != nil {
		return r2.QuotaSnapshot{}, err
	}

	tm := r2.NewTransferManagerForConfig(raw, norm.PartSizeMB, norm.UploadConcurrency, func(classA, classB int64) {
		if a.store != nil && (classA > 0 || classB > 0) {
			utcMonth := time.Now().UTC().Format("2006-01")
			_, _ = a.store.AddOps(utcMonth, classA, classB)
		}
	})
	qg := r2.NewQuotaGuard(raw, tm, a.analytics, a.store, 0)

	snap, err := qg.InspectQuota(a.baseContext(), norm, false)
	if err != nil {
		return r2.QuotaSnapshot{}, err
	}
	return snap, nil
}

// RefreshQuota queries live Cloudflare R2 storage and Class A/B usage for the saved configuration.
func (a *App) RefreshQuota() (r2.QuotaSnapshot, error) {
	return a.engine.RefreshQuota(a.baseContext())
}

// GetLocalFiles scans SyncDir and returns local files annotated with relay synchronization state.
func (a *App) GetLocalFiles() ([]syncer.LocalFileItem, error) {
	if strings.TrimSpace(a.engine.GetConfig().SyncDir) == "" {
		return make([]syncer.LocalFileItem, 0), nil
	}
	items, err := a.engine.ScanLocalFiles()
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = make([]syncer.LocalFileItem, 0)
	}
	return items, nil
}

// GetRemoteAndHistory lists pending R2 relay objects, recent local download history, and live quota.
func (a *App) GetRemoteAndHistory() (DownloaderViewData, error) {
	history := make([]state.DownloadRecord, 0)
	if a.store != nil {
		history = a.store.ListDownloadHistory(100)
	}

	cfg := a.engine.GetConfig().Normalized()
	if cfg.ValidateForSync() != nil {
		return DownloaderViewData{
			Pending: make([]r2.ObjectMeta, 0),
			History: history,
			Quota: r2.QuotaSnapshot{
				SafeStorageBytes:    r2.SafeStorageLimitBytes,
				SafeClassAOps:       r2.SafeClassALimitOps,
				SafeClassBOps:       r2.SafeClassBLimitOps,
				RelayPendingObjects: make([]r2.ObjectMeta, 0),
				AnalyticsVerified:   cfg.CFAPIToken != "",
			},
		}, nil
	}

	pending, snap, err := a.engine.InspectRemotePending(a.baseContext())
	if err != nil {
		return DownloaderViewData{
			Pending: make([]r2.ObjectMeta, 0),
			History: history,
		}, err
	}
	if pending == nil {
		pending = make([]r2.ObjectMeta, 0)
	}
	return DownloaderViewData{
		Pending: pending,
		History: history,
		Quota:   snap,
	}, nil
}

// StartUpload enqueues selected relative paths into the single-file end-to-end relay upload queue.
func (a *App) StartUpload(relPaths []string) error {
	if len(relPaths) == 0 {
		return errors.New("请先勾选至少一个待上传文件")
	}
	return a.engine.EnqueueUploads(relPaths)
}

// StartDownload triggers an asynchronous pre-flight quota check, resumable download, SHA-256 verification, and R2 cleanup.
func (a *App) StartDownload() error {
	cfg := a.engine.GetConfig().Normalized()
	if err := cfg.ValidateForSync(); err != nil {
		return err
	}
	if a.engine.CurrentProgress().Active {
		return syncer.ErrTaskAlreadyActive
	}

	ctx := a.baseContext()
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		_ = a.engine.TriggerDownloadCheck(ctx)
	}()
	return nil
}

// CancelTask cancels any active upload, remote-delete polling wait, or download task.
func (a *App) CancelTask() {
	a.engine.CancelActiveTask()
}

// GetTaskProgress returns a snapshot of the active or most recent synchronization task.
func (a *App) GetTaskProgress() syncer.TaskProgress {
	return a.engine.CurrentProgress()
}

func (a *App) baseContext() context.Context {
	a.mu.RLock()
	ctx := a.ctx
	a.mu.RUnlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func (a *App) emit(eventName string, data any) {
	a.mu.RLock()
	sink := a.eventSink
	ctx := a.ctx
	hasRT := a.hasWailsRuntime
	a.mu.RUnlock()

	if sink != nil {
		sink(eventName, data)
	}
	if hasRT && ctx != nil && ctx.Value("events") != nil {
		wailsruntime.EventsEmit(ctx, eventName, data)
	}
}
