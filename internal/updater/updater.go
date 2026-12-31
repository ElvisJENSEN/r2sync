package updater

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"syncfiles/internal/config"
	"syncfiles/internal/version"
)

const (
	defaultAPIBaseURL    = "https://api.github.com"
	defaultInitialDelay  = 5 * time.Second
	defaultCheckInterval = 6 * time.Hour
	maxChecksumsBytes    = 1 << 20 // 1 MiB
	progressEmitInterval = 200 * time.Millisecond
)

// UpdateState identifies the current auto-updater lifecycle state reported to the UI.
type UpdateState string

const (
	StateIdle           UpdateState = "idle"
	StateChecking       UpdateState = "checking"
	StateUpToDate       UpdateState = "up_to_date"
	StateAvailable      UpdateState = "available"
	StateDownloading    UpdateState = "downloading"
	StateWaitingIdle    UpdateState = "waiting_idle"
	StateApplying       UpdateState = "applying"
	StateManualRequired UpdateState = "manual_required"
	StateError          UpdateState = "error"
)

// UpdateStatus is the JSON-serializable snapshot pushed to the frontend via "update:status".
type UpdateStatus struct {
	State           UpdateState `json:"state"`
	CurrentVersion  string      `json:"currentVersion"`
	LatestVersion   string      `json:"latestVersion"`
	ReleaseURL      string      `json:"releaseUrl"`
	ReleaseNotes    string      `json:"releaseNotes"`
	AssetName       string      `json:"assetName"`
	DownloadedBytes int64       `json:"downloadedBytes"`
	TotalBytes      int64       `json:"totalBytes"`
	Message         string      `json:"message"`
	CheckedAt       int64       `json:"checkedAt"`
}

// ManagerOptions configures endpoints, paths, platform overrides, and lifecycle hooks.
type ManagerOptions struct {
	CurrentVersion string
	APIBaseURL     string
	HTTPClient     *http.Client
	CacheDir       string
	GOOS           string
	GOARCH         string
	ExecutablePath string
	InitialDelay   time.Duration
	CheckInterval  time.Duration
	IsBusy         func() bool
	OnStatus       func(UpdateStatus)
	OnRestart      func(targetPath string) error
}

type githubRelease struct {
	TagName    string        `json:"tag_name"`
	HTMLURL    string        `json:"html_url"`
	Body       string        `json:"body"`
	Draft      bool          `json:"draft"`
	Prerelease bool          `json:"prerelease"`
	Assets     []githubAsset `json:"assets"`
}

type githubAsset struct {
	Name               string `json:"name"`
	BrowserDownloadURL string `json:"browser_download_url"`
	Size               int64  `json:"size"`
	Digest             string `json:"digest"`
}

type resolvedRelease struct {
	tag           string
	htmlURL       string
	notes         string
	asset         githubAsset
	checksumAsset *githubAsset
	checkedAt     int64
}

type verifiedPackage struct {
	release   resolvedRelease
	localPath string
	sha256    string
}

// Manager checks GitHub Releases, verifies downloaded update packages with SHA-256,
// parks updates while the sync engine is active, and performs atomic .old swaps.
type Manager struct {
	mu sync.Mutex
	wg sync.WaitGroup

	started  bool
	closed   bool
	busyOp   bool
	applying bool

	baseCtx    context.Context
	baseCancel context.CancelFunc
	cfgWakeCh  chan struct{}

	cfg            config.Config
	currentVersion string
	apiBaseURL     string
	httpClient     *http.Client
	cacheDir       string
	goos           string
	goarch         string
	executablePath string
	initialDelay   time.Duration
	checkInterval  time.Duration
	isBusyFn       func() bool
	onStatus       func(UpdateStatus)
	onRestart      func(targetPath string) error

	status         UpdateStatus
	pendingRelease *resolvedRelease
	pendingPkg     *verifiedPackage
}

// NewManager creates an updater Manager using normalized configuration and safe defaults.
func NewManager(cfg config.Config, opts ManagerOptions) *Manager {
	normCfg := cfg.Normalized()
	curVer := strings.TrimSpace(opts.CurrentVersion)
	if curVer == "" {
		curVer = version.DisplayVersion()
	} else {
		curVer = normalizeTag(curVer)
	}

	apiBase := strings.TrimRight(strings.TrimSpace(opts.APIBaseURL), "/")
	if apiBase == "" {
		apiBase = defaultAPIBaseURL
	}

	requireHTTPS := strings.HasPrefix(strings.ToLower(apiBase), "https://")
	client := opts.HTTPClient
	if client == nil {
		tr := &http.Transport{
			ResponseHeaderTimeout: 15 * time.Second,
		}
		if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
			tr = base.Clone()
			tr.ResponseHeaderTimeout = 15 * time.Second
		}
		client = &http.Client{
			Transport: tr,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 10 {
					return errors.New("stopped after 10 redirects")
				}
				if requireHTTPS && !strings.EqualFold(req.URL.Scheme, "https") {
					return fmt.Errorf("refusing redirect to non-HTTPS URL scheme %q", req.URL.Scheme)
				}
				if len(via) > 0 && strings.EqualFold(via[len(via)-1].URL.Scheme, "https") && !strings.EqualFold(req.URL.Scheme, "https") {
					return fmt.Errorf("refusing HTTPS downgrade redirect to %q", req.URL.Scheme)
				}
				return nil
			},
		}
	}

	cacheDir := strings.TrimSpace(opts.CacheDir)
	if cacheDir == "" {
		if base, err := os.UserCacheDir(); err == nil && base != "" {
			cacheDir = filepath.Join(base, "r2sync")
		} else {
			cacheDir = filepath.Join(os.TempDir(), "r2sync")
		}
	}

	goos := strings.ToLower(strings.TrimSpace(opts.GOOS))
	if goos == "" {
		goos = runtime.GOOS
	}
	goarch := strings.ToLower(strings.TrimSpace(opts.GOARCH))
	if goarch == "" {
		goarch = runtime.GOARCH
	}

	initialDelay := opts.InitialDelay
	if initialDelay <= 0 {
		initialDelay = defaultInitialDelay
	}
	checkInterval := opts.CheckInterval
	if checkInterval <= 0 {
		checkInterval = defaultCheckInterval
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())

	return &Manager{
		baseCtx:        baseCtx,
		baseCancel:     baseCancel,
		cfgWakeCh:      make(chan struct{}, 1),
		cfg:            normCfg,
		currentVersion: curVer,
		apiBaseURL:     apiBase,
		httpClient:     client,
		cacheDir:       cacheDir,
		goos:           goos,
		goarch:         goarch,
		executablePath: strings.TrimSpace(opts.ExecutablePath),
		initialDelay:   initialDelay,
		checkInterval:  checkInterval,
		isBusyFn:       opts.IsBusy,
		onStatus:       opts.OnStatus,
		onRestart:      opts.OnRestart,
		status: UpdateStatus{
			State:          StateIdle,
			CurrentVersion: curVer,
		},
	}
}

// Start cleans up stale .old backups and launches the periodic background release checker.
func (m *Manager) Start() {
	m.mu.Lock()
	if m.closed || m.started {
		m.mu.Unlock()
		return
	}
	m.started = true
	goos := m.goos
	exePath := m.executablePath
	cacheDir := m.cacheDir
	m.wg.Add(1)
	m.mu.Unlock()

	CleanupStaleBackups(goos, exePath, cacheDir)
	go m.backgroundLoop()
}

// Close cancels the background loop and waits for any in-flight update tasks to stop.
func (m *Manager) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	m.baseCancel()
	m.mu.Unlock()

	m.wg.Wait()
}

// UpdateConfig updates auto-update and GitHub repository settings dynamically.
func (m *Manager) UpdateConfig(cfg config.Config) {
	norm := cfg.Normalized()
	wake := false
	var (
		statusToEmit *UpdateStatus
		statusCb     func(UpdateStatus)
	)

	m.mu.Lock()
	prev := m.cfg
	m.cfg = norm
	if version.NormalizeGitHubRepo(prev.GitHubRepo) != version.NormalizeGitHubRepo(norm.GitHubRepo) {
		m.pendingRelease = nil
		m.pendingPkg = nil
	}
	if prev.AutoUpdate && !norm.AutoUpdate {
		m.pendingPkg = nil
		if m.status.State == StateWaitingIdle {
			verLabel := m.status.LatestVersion
			if verLabel == "" && m.pendingRelease != nil {
				verLabel = m.pendingRelease.tag
			}
			next := m.status
			next.State = StateAvailable
			next.DownloadedBytes = 0
			if verLabel != "" {
				next.Message = fmt.Sprintf("发现新版本 %s（自动更新已关闭，可手动点击立即更新）", verLabel)
			} else {
				next.Message = "发现新版本（自动更新已关闭，可手动点击立即更新）"
			}
			m.status = next
			cp := next
			statusToEmit = &cp
			statusCb = m.onStatus
		}
	}
	if !prev.AutoUpdate && norm.AutoUpdate {
		wake = true
	}
	m.mu.Unlock()

	if statusCb != nil && statusToEmit != nil {
		statusCb(*statusToEmit)
	}
	if wake {
		select {
		case m.cfgWakeCh <- struct{}{}:
		default:
		}
	}
}

// Status returns a copy of the latest UpdateStatus snapshot.
func (m *Manager) Status() UpdateStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status
}

// CheckNow checks GitHub Releases for a newer version. If AutoUpdate is enabled
// and a newer compatible release exists, it proceeds directly to download, verify,
// and apply (or park in StateWaitingIdle while busy).
func (m *Manager) CheckNow(ctx context.Context) (UpdateStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	if err := m.beginOp(); err != nil {
		return m.Status(), err
	}
	defer m.endOp()

	m.mu.Lock()
	autoUpdate := m.cfg.AutoUpdate
	curVer := m.currentVersion
	existingPkg := m.pendingPkg
	m.mu.Unlock()

	m.setStatus(UpdateStatus{
		State:          StateChecking,
		CurrentVersion: curVer,
		Message:        "正在检查新版本…",
	})

	rel, skippedMsg, err := m.fetchLatestRelease(ctx)
	if err != nil {
		st := m.setStatus(UpdateStatus{
			State:          StateError,
			CurrentVersion: curVer,
			Message:        err.Error(),
			CheckedAt:      time.Now().UnixMilli(),
		})
		return st, err
	}
	if skippedMsg != "" {
		m.mu.Lock()
		m.pendingRelease = nil
		m.pendingPkg = nil
		m.mu.Unlock()
		st := m.setStatus(UpdateStatus{
			State:          StateUpToDate,
			CurrentVersion: curVer,
			Message:        skippedMsg,
			CheckedAt:      time.Now().UnixMilli(),
		})
		return st, nil
	}

	if rel.asset.Name == "" {
		m.mu.Lock()
		m.pendingRelease = nil
		m.pendingPkg = nil
		m.mu.Unlock()
		st := m.setStatus(UpdateStatus{
			State:          StateManualRequired,
			CurrentVersion: curVer,
			LatestVersion:  rel.tag,
			ReleaseURL:     rel.htmlURL,
			ReleaseNotes:   rel.notes,
			Message:        fmt.Sprintf("发现新版本 %s，但未找到适用于 %s/%s 的安装包，请前往 GitHub Releases 手动下载", rel.tag, m.goos, m.goarch),
			CheckedAt:      rel.checkedAt,
		})
		return st, nil
	}

	m.mu.Lock()
	relCopy := rel
	m.pendingRelease = &relCopy
	m.mu.Unlock()

	if !autoUpdate {
		st := m.setStatus(UpdateStatus{
			State:          StateAvailable,
			CurrentVersion: curVer,
			LatestVersion:  rel.tag,
			ReleaseURL:     rel.htmlURL,
			ReleaseNotes:   rel.notes,
			AssetName:      rel.asset.Name,
			TotalBytes:     rel.asset.Size,
			Message:        fmt.Sprintf("发现新版本 %s", rel.tag),
			CheckedAt:      rel.checkedAt,
		})
		return st, nil
	}

	// Avoid re-downloading an already verified package for the same release.
	if existingPkg != nil && existingPkg.release.tag == rel.tag && existingPkg.release.asset.Name == rel.asset.Name {
		if _, err := os.Stat(existingPkg.localPath); err == nil {
			if !m.autoUpdateEnabled() {
				st := m.setStatus(UpdateStatus{
					State:          StateAvailable,
					CurrentVersion: curVer,
					LatestVersion:  rel.tag,
					ReleaseURL:     rel.htmlURL,
					ReleaseNotes:   rel.notes,
					AssetName:      rel.asset.Name,
					TotalBytes:     rel.asset.Size,
					Message:        fmt.Sprintf("发现新版本 %s（自动更新已关闭，可手动点击立即更新）", rel.tag),
					CheckedAt:      rel.checkedAt,
				})
				return st, nil
			}
			return m.applyOrWait(ctx, existingPkg)
		}
	}

	return m.downloadAndApplyRelease(ctx, rel, true)
}

// DownloadAndApply downloads (if not already cached and verified) and applies the
// latest release, parking in StateWaitingIdle if the sync engine is currently busy.
func (m *Manager) DownloadAndApply(ctx context.Context) (UpdateStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	if err := m.beginOp(); err != nil {
		return m.Status(), err
	}
	defer m.endOp()

	m.mu.Lock()
	curVer := m.currentVersion
	pkg := m.pendingPkg
	rel := m.pendingRelease
	m.mu.Unlock()

	if pkg != nil {
		if _, err := os.Stat(pkg.localPath); err == nil {
			return m.applyOrWait(ctx, pkg)
		}
		m.mu.Lock()
		m.pendingPkg = nil
		m.mu.Unlock()
	}

	if rel == nil {
		m.setStatus(UpdateStatus{
			State:          StateChecking,
			CurrentVersion: curVer,
			Message:        "正在获取最新版本信息…",
		})
		fetched, skippedMsg, err := m.fetchLatestRelease(ctx)
		if err != nil {
			st := m.setStatus(UpdateStatus{
				State:          StateError,
				CurrentVersion: curVer,
				Message:        err.Error(),
				CheckedAt:      time.Now().UnixMilli(),
			})
			return st, err
		}
		if skippedMsg != "" {
			st := m.setStatus(UpdateStatus{
				State:          StateUpToDate,
				CurrentVersion: curVer,
				Message:        skippedMsg,
				CheckedAt:      time.Now().UnixMilli(),
			})
			return st, nil
		}
		if fetched.asset.Name == "" {
			st := m.setStatus(UpdateStatus{
				State:          StateManualRequired,
				CurrentVersion: curVer,
				LatestVersion:  fetched.tag,
				ReleaseURL:     fetched.htmlURL,
				ReleaseNotes:   fetched.notes,
				Message:        fmt.Sprintf("发现新版本 %s，但未找到适用于 %s/%s 的安装包，请前往 GitHub Releases 手动下载", fetched.tag, m.goos, m.goarch),
				CheckedAt:      fetched.checkedAt,
			})
			return st, nil
		}
		relCopy := fetched
		m.mu.Lock()
		m.pendingRelease = &relCopy
		m.mu.Unlock()
		rel = &relCopy
	}

	return m.downloadAndApplyRelease(ctx, *rel, false)
}

// NotifyIdle applies a verified package parked in StateWaitingIdle once the sync engine
// reports idle. It runs the swap in a tracked goroutine so callbacks never deadlock.
func (m *Manager) NotifyIdle() {
	m.mu.Lock()
	if m.closed || m.busyOp || m.applying || m.pendingPkg == nil {
		m.mu.Unlock()
		return
	}
	isBusyFn := m.isBusyFn
	m.mu.Unlock()

	if isBusyFn != nil && isBusyFn() {
		return
	}

	m.mu.Lock()
	if m.closed || m.busyOp || m.applying || m.pendingPkg == nil {
		m.mu.Unlock()
		return
	}
	pkg := m.pendingPkg
	m.pendingPkg = nil
	m.applying = true
	ctx := m.baseCtx
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		defer func() {
			m.mu.Lock()
			m.applying = false
			m.mu.Unlock()
			m.recheckPendingIdle()
		}()
		_, _ = m.applyVerifiedPackage(ctx, pkg)
	}()
}

func (m *Manager) backgroundLoop() {
	defer m.wg.Done()

	timer := time.NewTimer(m.initialDelay)
	defer timer.Stop()

	select {
	case <-m.baseCtx.Done():
		return
	case <-timer.C:
		if m.autoUpdateEnabled() {
			_, _ = m.CheckNow(m.baseCtx)
		}
	case <-m.cfgWakeCh:
		if m.autoUpdateEnabled() {
			_, _ = m.CheckNow(m.baseCtx)
		}
	}

	ticker := time.NewTicker(m.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.baseCtx.Done():
			return
		case <-ticker.C:
			if m.autoUpdateEnabled() {
				_, _ = m.CheckNow(m.baseCtx)
			}
		case <-m.cfgWakeCh:
			if m.autoUpdateEnabled() {
				_, _ = m.CheckNow(m.baseCtx)
			}
		}
	}
}

func (m *Manager) autoUpdateEnabled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cfg.AutoUpdate
}

func (m *Manager) requireHTTPS() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return strings.HasPrefix(strings.ToLower(m.apiBaseURL), "https://")
}

func (m *Manager) beginOp() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errors.New("updater is closed")
	}
	if m.busyOp || m.applying {
		return errors.New("更新操作正在进行中，请稍候")
	}
	m.busyOp = true
	return nil
}

func (m *Manager) endOp() {
	m.mu.Lock()
	m.busyOp = false
	m.mu.Unlock()
	m.recheckPendingIdle()
}

func (m *Manager) recheckPendingIdle() {
	m.mu.Lock()
	shouldCheck := !m.closed && !m.busyOp && !m.applying && m.pendingPkg != nil
	isBusyFn := m.isBusyFn
	m.mu.Unlock()

	if shouldCheck && (isBusyFn == nil || !isBusyFn()) {
		m.NotifyIdle()
	}
}

func (m *Manager) isBusy() bool {
	m.mu.Lock()
	fn := m.isBusyFn
	m.mu.Unlock()
	if fn == nil {
		return false
	}
	return fn()
}

func (m *Manager) setStatus(next UpdateStatus) UpdateStatus {
	m.mu.Lock()
	m.status = next
	cb := m.onStatus
	m.mu.Unlock()

	if cb != nil {
		cb(next)
	}
	return next
}

func (m *Manager) fetchLatestRelease(ctx context.Context) (resolvedRelease, string, error) {
	m.mu.Lock()
	repo := version.NormalizeGitHubRepo(m.cfg.GitHubRepo)
	apiBase := m.apiBaseURL
	curVer := m.currentVersion
	client := m.httpClient
	goos := m.goos
	goarch := m.goarch
	m.mu.Unlock()

	endpoint := fmt.Sprintf("%s/repos/%s/releases/latest", apiBase, repo)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return resolvedRelease{}, "", fmt.Errorf("构建版本检测请求失败: %w", err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "r2sync/"+curVer)

	resp, err := client.Do(req)
	if err != nil {
		return resolvedRelease{}, "", fmt.Errorf("检查更新失败: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return resolvedRelease{}, "", fmt.Errorf("检查更新失败 (HTTP %d)", resp.StatusCode)
	}

	var raw githubRelease
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&raw); err != nil {
		return resolvedRelease{}, "", fmt.Errorf("解析 GitHub Release 响应失败: %w", err)
	}

	now := time.Now().UnixMilli()
	if raw.Draft || raw.Prerelease {
		return resolvedRelease{}, "当前已是最新正式版本", nil
	}

	tag := normalizeTag(raw.TagName)
	cmp, err := version.CompareSemVer(tag, curVer)
	if err != nil {
		return resolvedRelease{}, "", fmt.Errorf("版本号比较失败: %w", err)
	}
	if cmp <= 0 {
		return resolvedRelease{}, "当前已是最新版本", nil
	}

	asset := selectPlatformAsset(raw.Assets, goos, goarch)
	checksumAsset := findChecksumsAsset(raw.Assets)

	return resolvedRelease{
		tag:           tag,
		htmlURL:       strings.TrimSpace(raw.HTMLURL),
		notes:         raw.Body,
		asset:         asset,
		checksumAsset: checksumAsset,
		checkedAt:     now,
	}, "", nil
}

func (m *Manager) downloadAndApplyRelease(ctx context.Context, rel resolvedRelease, respectAutoUpdate bool) (UpdateStatus, error) {
	m.mu.Lock()
	curVer := m.currentVersion
	m.mu.Unlock()

	expectedSHA, err := m.resolveExpectedSHA256(ctx, rel)
	if err != nil {
		st := m.setStatus(UpdateStatus{
			State:          StateError,
			CurrentVersion: curVer,
			LatestVersion:  rel.tag,
			ReleaseURL:     rel.htmlURL,
			ReleaseNotes:   rel.notes,
			AssetName:      rel.asset.Name,
			TotalBytes:     rel.asset.Size,
			Message:        err.Error(),
			CheckedAt:      rel.checkedAt,
		})
		return st, err
	}

	localPath, err := m.downloadAndVerifyAsset(ctx, rel, expectedSHA)
	if err != nil {
		st := m.setStatus(UpdateStatus{
			State:          StateError,
			CurrentVersion: curVer,
			LatestVersion:  rel.tag,
			ReleaseURL:     rel.htmlURL,
			ReleaseNotes:   rel.notes,
			AssetName:      rel.asset.Name,
			TotalBytes:     rel.asset.Size,
			Message:        err.Error(),
			CheckedAt:      rel.checkedAt,
		})
		return st, err
	}

	if respectAutoUpdate && !m.autoUpdateEnabled() {
		st := m.setStatus(UpdateStatus{
			State:          StateAvailable,
			CurrentVersion: curVer,
			LatestVersion:  rel.tag,
			ReleaseURL:     rel.htmlURL,
			ReleaseNotes:   rel.notes,
			AssetName:      rel.asset.Name,
			TotalBytes:     rel.asset.Size,
			Message:        fmt.Sprintf("发现新版本 %s（自动更新已关闭，可手动点击立即更新）", rel.tag),
			CheckedAt:      rel.checkedAt,
		})
		return st, nil
	}

	pkg := &verifiedPackage{
		release:   rel,
		localPath: localPath,
		sha256:    expectedSHA,
	}
	return m.applyOrWait(ctx, pkg)
}

func (m *Manager) applyOrWait(ctx context.Context, pkg *verifiedPackage) (UpdateStatus, error) {
	if m.isBusy() {
		m.mu.Lock()
		m.pendingPkg = pkg
		curVer := m.currentVersion
		m.mu.Unlock()
		return m.setStatus(UpdateStatus{
			State:           StateWaitingIdle,
			CurrentVersion:  curVer,
			LatestVersion:   pkg.release.tag,
			ReleaseURL:      pkg.release.htmlURL,
			ReleaseNotes:    pkg.release.notes,
			AssetName:       pkg.release.asset.Name,
			DownloadedBytes: pkg.release.asset.Size,
			TotalBytes:      pkg.release.asset.Size,
			Message:         "新版本已下载并校验完成，等待当前同步任务结束后自动更新",
			CheckedAt:       pkg.release.checkedAt,
		}), nil
	}
	return m.applyVerifiedPackage(ctx, pkg)
}

func (m *Manager) applyVerifiedPackage(ctx context.Context, pkg *verifiedPackage) (UpdateStatus, error) {
	if m.isBusy() {
		m.mu.Lock()
		m.pendingPkg = pkg
		curVer := m.currentVersion
		m.mu.Unlock()
		return m.setStatus(UpdateStatus{
			State:           StateWaitingIdle,
			CurrentVersion:  curVer,
			LatestVersion:   pkg.release.tag,
			ReleaseURL:      pkg.release.htmlURL,
			ReleaseNotes:    pkg.release.notes,
			AssetName:       pkg.release.asset.Name,
			DownloadedBytes: pkg.release.asset.Size,
			TotalBytes:      pkg.release.asset.Size,
			Message:         "新版本已下载并校验完成，等待当前同步任务结束后自动更新",
			CheckedAt:       pkg.release.checkedAt,
		}), nil
	}

	m.mu.Lock()
	curVer := m.currentVersion
	goos := m.goos
	exePath := m.executablePath
	onRestart := m.onRestart
	m.mu.Unlock()

	m.setStatus(UpdateStatus{
		State:           StateApplying,
		CurrentVersion:  curVer,
		LatestVersion:   pkg.release.tag,
		ReleaseURL:      pkg.release.htmlURL,
		ReleaseNotes:    pkg.release.notes,
		AssetName:       pkg.release.asset.Name,
		DownloadedBytes: pkg.release.asset.Size,
		TotalBytes:      pkg.release.asset.Size,
		Message:         fmt.Sprintf("正在应用更新 %s…", pkg.release.tag),
		CheckedAt:       pkg.release.checkedAt,
	})

	_ = ctx
	targetPath, err := applyUpdatePackage(pkg.localPath, goos, exePath)
	if err != nil {
		m.mu.Lock()
		m.pendingPkg = nil
		m.mu.Unlock()

		var manualErr *ManualRequiredError
		if errors.As(err, &manualErr) {
			return m.setStatus(UpdateStatus{
				State:          StateManualRequired,
				CurrentVersion: curVer,
				LatestVersion:  pkg.release.tag,
				ReleaseURL:     pkg.release.htmlURL,
				ReleaseNotes:   pkg.release.notes,
				AssetName:      pkg.release.asset.Name,
				TotalBytes:     pkg.release.asset.Size,
				Message:        manualErr.Message,
				CheckedAt:      pkg.release.checkedAt,
			}), nil
		}

		st := m.setStatus(UpdateStatus{
			State:          StateError,
			CurrentVersion: curVer,
			LatestVersion:  pkg.release.tag,
			ReleaseURL:     pkg.release.htmlURL,
			ReleaseNotes:   pkg.release.notes,
			AssetName:      pkg.release.asset.Name,
			TotalBytes:     pkg.release.asset.Size,
			Message:        fmt.Sprintf("应用更新失败: %v", err),
			CheckedAt:      pkg.release.checkedAt,
		})
		return st, err
	}

	m.mu.Lock()
	cacheDir := m.cacheDir
	m.pendingPkg = nil
	m.pendingRelease = nil
	m.mu.Unlock()

	if pkg.localPath != "" {
		updatesRoot := filepath.Clean(filepath.Join(cacheDir, "updates"))
		stageDir := filepath.Clean(filepath.Dir(pkg.localPath))
		if isStrictlyWithinDir(updatesRoot, stageDir) {
			_ = os.RemoveAll(stageDir)
		}
	}

	if onRestart == nil {
		onRestart = func(p string) error {
			return DefaultRelaunch(goos, p)
		}
	}
	if err := onRestart(targetPath); err != nil {
		st := m.setStatus(UpdateStatus{
			State:          StateError,
			CurrentVersion: curVer,
			LatestVersion:  pkg.release.tag,
			ReleaseURL:     pkg.release.htmlURL,
			ReleaseNotes:   pkg.release.notes,
			AssetName:      pkg.release.asset.Name,
			TotalBytes:     pkg.release.asset.Size,
			Message:        fmt.Sprintf("更新已完成但重启失败，请手动重新打开应用: %v", err),
			CheckedAt:      pkg.release.checkedAt,
		})
		return st, err
	}

	return m.setStatus(UpdateStatus{
		State:           StateApplying,
		CurrentVersion:  curVer,
		LatestVersion:   pkg.release.tag,
		ReleaseURL:      pkg.release.htmlURL,
		ReleaseNotes:    pkg.release.notes,
		AssetName:       pkg.release.asset.Name,
		DownloadedBytes: pkg.release.asset.Size,
		TotalBytes:      pkg.release.asset.Size,
		Message:         fmt.Sprintf("已更新至 %s，正在重启应用…", pkg.release.tag),
		CheckedAt:       pkg.release.checkedAt,
	}), nil
}

func (m *Manager) resolveExpectedSHA256(ctx context.Context, rel resolvedRelease) (string, error) {
	if rel.checksumAsset != nil {
		dlURL, err := validateDownloadURL(rel.checksumAsset.BrowserDownloadURL, m.requireHTTPS())
		if err != nil {
			return "", fmt.Errorf("checksums.txt 下载地址无效: %w", err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
		if err != nil {
			return "", fmt.Errorf("构建 checksums.txt 请求失败: %w", err)
		}
		req.Header.Set("User-Agent", "r2sync/"+m.currentVersion)

		resp, err := m.httpClient.Do(req)
		if err != nil {
			return "", fmt.Errorf("下载 checksums.txt 失败: %w", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxChecksumsBytes))
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("下载 checksums.txt 失败 (HTTP %d)", resp.StatusCode)
		}
		if readErr != nil {
			return "", fmt.Errorf("读取 checksums.txt 失败: %w", readErr)
		}
		if sum, ok := parseChecksumsTxt(body, rel.asset.Name); ok {
			return sum, nil
		}
	}

	if sum, ok := parseAssetDigest(rel.asset.Digest); ok {
		return sum, nil
	}

	return "", fmt.Errorf("更新包 %s 缺少 SHA-256 校验摘要，已拒绝自动更新", rel.asset.Name)
}

func (m *Manager) downloadAndVerifyAsset(ctx context.Context, rel resolvedRelease, expectedSHA string) (string, error) {
	dlURL, err := validateDownloadURL(rel.asset.BrowserDownloadURL, m.requireHTTPS())
	if err != nil {
		return "", fmt.Errorf("更新包下载地址无效: %w", err)
	}

	safeTag := sanitizeSegment(rel.tag)
	safeName := sanitizeSegment(filepath.Base(rel.asset.Name))
	if safeTag == "" || safeName == "" {
		return "", errors.New("无效的版本标签或安装包文件名")
	}

	updateDir := filepath.Join(m.cacheDir, "updates", safeTag)
	if err := os.MkdirAll(updateDir, 0o700); err != nil {
		return "", fmt.Errorf("创建更新缓存目录失败: %w", err)
	}

	destPath := filepath.Join(updateDir, safeName)
	tmpPath := destPath + ".tmp"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
	if err != nil {
		return "", fmt.Errorf("构建更新包下载请求失败: %w", err)
	}
	req.Header.Set("User-Agent", "r2sync/"+m.currentVersion)

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("下载更新包失败: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("下载更新包失败 (HTTP %d)", resp.StatusCode)
	}

	totalBytes := rel.asset.Size
	if totalBytes <= 0 && resp.ContentLength > 0 {
		totalBytes = resp.ContentLength
	}

	out, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return "", fmt.Errorf("创建临时更新包失败: %w", err)
	}
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	writer := io.MultiWriter(out, hasher)

	m.setStatus(UpdateStatus{
		State:           StateDownloading,
		CurrentVersion:  m.currentVersion,
		LatestVersion:   rel.tag,
		ReleaseURL:      rel.htmlURL,
		ReleaseNotes:    rel.notes,
		AssetName:       rel.asset.Name,
		DownloadedBytes: 0,
		TotalBytes:      totalBytes,
		Message:         fmt.Sprintf("正在下载 %s…", rel.tag),
		CheckedAt:       rel.checkedAt,
	})

	buf := make([]byte, 64*1024)
	var downloaded int64
	lastEmit := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			_ = out.Close()
			return "", fmt.Errorf("下载更新已取消: %w", err)
		}
		nr, readErr := resp.Body.Read(buf)
		if nr > 0 {
			nw, writeErr := writer.Write(buf[:nr])
			downloaded += int64(nw)
			if writeErr != nil {
				_ = out.Close()
				return "", fmt.Errorf("写入更新包失败: %w", writeErr)
			}
			if nw != nr {
				_ = out.Close()
				return "", io.ErrShortWrite
			}
			if time.Since(lastEmit) >= progressEmitInterval {
				lastEmit = time.Now()
				m.setStatus(UpdateStatus{
					State:           StateDownloading,
					CurrentVersion:  m.currentVersion,
					LatestVersion:   rel.tag,
					ReleaseURL:      rel.htmlURL,
					ReleaseNotes:    rel.notes,
					AssetName:       rel.asset.Name,
					DownloadedBytes: downloaded,
					TotalBytes:      totalBytes,
					Message:         fmt.Sprintf("正在下载 %s…", rel.tag),
					CheckedAt:       rel.checkedAt,
				})
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			_ = out.Close()
			return "", fmt.Errorf("读取更新包流失败: %w", readErr)
		}
	}

	if err := out.Sync(); err != nil {
		_ = out.Close()
		return "", fmt.Errorf("同步临时更新包失败: %w", err)
	}
	if err := out.Close(); err != nil {
		return "", fmt.Errorf("关闭临时更新包失败: %w", err)
	}

	actualSHA := hex.EncodeToString(hasher.Sum(nil))
	if !strings.EqualFold(actualSHA, expectedSHA) {
		return "", fmt.Errorf("更新包 SHA-256 校验失败 (期望 %s，实际 %s)，已拒绝替换", expectedSHA, actualSHA)
	}

	if err := os.Rename(tmpPath, destPath); err != nil {
		return "", fmt.Errorf("保存校验通过的更新包失败: %w", err)
	}
	success = true
	return destPath, nil
}

func selectPlatformAsset(assets []githubAsset, goos, goarch string) githubAsset {
	var candidates []string
	switch goos {
	case "darwin":
		candidates = []string{
			fmt.Sprintf("r2sync-darwin-%s.zip", goarch),
		}
	case "windows":
		candidates = []string{
			fmt.Sprintf("r2sync-windows-%s.exe", goarch),
			fmt.Sprintf("r2sync-windows-%s.zip", goarch),
		}
	default:
		candidates = []string{
			fmt.Sprintf("r2sync-%s-%s.zip", goos, goarch),
			fmt.Sprintf("r2sync-%s-%s", goos, goarch),
		}
	}

	for _, want := range candidates {
		for _, a := range assets {
			if strings.EqualFold(a.Name, want) {
				return a
			}
		}
	}
	return githubAsset{}
}

func findChecksumsAsset(assets []githubAsset) *githubAsset {
	for i := range assets {
		if strings.EqualFold(assets[i].Name, "checksums.txt") {
			cp := assets[i]
			return &cp
		}
	}
	return nil
}

func parseChecksumsTxt(data []byte, assetName string) (string, bool) {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		sum := strings.ToLower(fields[0])
		if !isValidSHA256Hex(sum) {
			continue
		}
		name := strings.TrimPrefix(fields[1], "*")
		base := path.Base(strings.ReplaceAll(name, "\\", "/"))
		if strings.EqualFold(name, assetName) || strings.EqualFold(base, assetName) {
			return sum, true
		}
	}
	return "", false
}

func parseAssetDigest(digest string) (string, bool) {
	s := strings.TrimSpace(digest)
	if len(s) < 7 || !strings.EqualFold(s[:7], "sha256:") {
		return "", false
	}
	sum := strings.ToLower(strings.TrimSpace(s[7:]))
	if !isValidSHA256Hex(sum) {
		return "", false
	}
	return sum, true
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func validateDownloadURL(raw string, requireHTTPS bool) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", err
	}
	scheme := strings.ToLower(u.Scheme)
	if requireHTTPS {
		if scheme != "https" {
			return "", fmt.Errorf("HTTPS required for URL scheme %q", u.Scheme)
		}
	} else if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("unsupported URL scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return "", errors.New("missing URL host")
	}
	return u.String(), nil
}

func normalizeTag(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if (s[0] == 'v' || s[0] == 'V') && len(s) > 1 && s[1] >= '0' && s[1] <= '9' {
		return "v" + s[1:]
	}
	if s[0] >= '0' && s[0] <= '9' {
		return "v" + s
	}
	return s
}

func sanitizeSegment(s string) string {
	s = strings.TrimSpace(s)
	s = strings.ReplaceAll(s, "..", "")
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), ".")
}
