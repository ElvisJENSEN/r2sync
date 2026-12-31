package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"syncfiles/internal/config"
	"syncfiles/internal/r2"
	"syncfiles/internal/syncer"
	"syncfiles/internal/updater"
)

type memObject struct {
	data         []byte
	virtualBytes int64
	metadata     map[string]string
	etag         string
	lastModified time.Time
}

func (o *memObject) size() int64 {
	if o.virtualBytes > 0 {
		return o.virtualBytes
	}
	return int64(len(o.data))
}

type memMultipart struct {
	key      string
	metadata map[string]string
	parts    map[int32][]byte
}

type memS3 struct {
	mu                   sync.Mutex
	objects              map[string]*memObject
	multiparts           map[string]*memMultipart
	mpSeq                int
	putByKey             map[string]int
	createMultipartByKey map[string]int
	uploadPartSizesByKey map[string]map[int32]int64
}

func newMemS3() *memS3 {
	return &memS3{
		objects:              make(map[string]*memObject),
		multiparts:           make(map[string]*memMultipart),
		putByKey:             make(map[string]int),
		createMultipartByKey: make(map[string]int),
		uploadPartSizesByKey: make(map[string]map[int32]int64),
	}
}

func (m *memS3) seedVirtual(key string, virtualBytes int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = &memObject{
		virtualBytes: virtualBytes,
		metadata:     map[string]string{},
		etag:         "virtual-etag",
		lastModified: time.Now().UTC(),
	}
}

func (m *memS3) PutSingle(ctx context.Context, key string, body io.Reader, size int64, metadata map[string]string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	metaCopy := make(map[string]string, len(metadata))
	for k, v := range metadata {
		metaCopy[strings.ToLower(k)] = v
	}
	sum := sha256.Sum256(raw)
	m.mu.Lock()
	m.putByKey[key]++
	m.objects[key] = &memObject{
		data:         raw,
		metadata:     metaCopy,
		etag:         hex.EncodeToString(sum[:8]),
		lastModified: time.Now().UTC(),
	}
	m.mu.Unlock()
	return nil
}

func (m *memS3) CreateMultipart(ctx context.Context, key string, metadata map[string]string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	metaCopy := make(map[string]string, len(metadata))
	for k, v := range metadata {
		metaCopy[strings.ToLower(k)] = v
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mpSeq++
	id := "mp-" + strconv.Itoa(m.mpSeq)
	m.createMultipartByKey[key]++
	m.multiparts[id] = &memMultipart{
		key:      key,
		metadata: metaCopy,
		parts:    make(map[int32][]byte),
	}
	return id, nil
}

func (m *memS3) UploadPart(ctx context.Context, key, uploadID string, partNumber int32, body io.Reader, size int64) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	etag := hex.EncodeToString(sum[:8])
	m.mu.Lock()
	defer m.mu.Unlock()
	if mp, ok := m.multiparts[uploadID]; ok && mp.key == key {
		mp.parts[partNumber] = raw
	}
	if m.uploadPartSizesByKey[key] == nil {
		m.uploadPartSizesByKey[key] = make(map[int32]int64)
	}
	m.uploadPartSizesByKey[key][partNumber] = size
	return etag, nil
}

func (m *memS3) CompleteMultipart(ctx context.Context, key, uploadID string, parts []r2.CompletedPart) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	mp, ok := m.multiparts[uploadID]
	if !ok {
		return nil
	}
	var buf bytes.Buffer
	for _, p := range parts {
		buf.Write(mp.parts[p.PartNumber])
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	m.objects[key] = &memObject{
		data:         append([]byte(nil), raw...),
		metadata:     mp.metadata,
		etag:         hex.EncodeToString(sum[:8]),
		lastModified: time.Now().UTC(),
	}
	delete(m.multiparts, uploadID)
	return nil
}

func (m *memS3) AbortMultipart(ctx context.Context, key, uploadID string) error {
	return nil
}

func (m *memS3) ListMultipartOlderThan(ctx context.Context, prefix string, cutoff time.Time) ([]r2.MultipartUploadInfo, int64, error) {
	return nil, 1, nil
}

func (m *memS3) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	m.mu.Lock()
	obj, ok := m.objects[key]
	if !ok {
		m.mu.Unlock()
		return nil, r2.ErrObjectNotFound
	}
	data := append([]byte(nil), obj.data...)
	m.mu.Unlock()

	if offset > int64(len(data)) {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	if length <= 0 {
		return io.NopCloser(bytes.NewReader(data[offset:])), nil
	}
	end := offset + length
	if end > int64(len(data)) {
		end = int64(len(data))
	}
	return io.NopCloser(bytes.NewReader(data[offset:end])), nil
}

func (m *memS3) HeadObject(ctx context.Context, key string) (r2.ObjectMeta, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	obj, ok := m.objects[key]
	if !ok {
		return r2.ObjectMeta{}, false, nil
	}
	var mtime int64
	if raw := obj.metadata["mtime"]; raw != "" {
		mtime, _ = strconv.ParseInt(raw, 10, 64)
	}
	return r2.ObjectMeta{
		Key:          key,
		RelPath:      deriveRel(key),
		Size:         obj.size(),
		SHA256:       obj.metadata["sha256"],
		OrigMtime:    mtime,
		LastModified: obj.lastModified,
		ETag:         obj.etag,
	}, true, nil
}

func (m *memS3) ListObjects(ctx context.Context, prefix string) ([]r2.ObjectMeta, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []r2.ObjectMeta
	for k, obj := range m.objects {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		var mtime int64
		if raw := obj.metadata["mtime"]; raw != "" {
			mtime, _ = strconv.ParseInt(raw, 10, 64)
		}
		out = append(out, r2.ObjectMeta{
			Key:          k,
			RelPath:      deriveRel(k),
			Size:         obj.size(),
			SHA256:       obj.metadata["sha256"],
			OrigMtime:    mtime,
			LastModified: obj.lastModified,
			ETag:         obj.etag,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Key < out[j].Key
	})
	return out, 1, nil
}

func (m *memS3) DeleteObject(ctx context.Context, key string) error {
	m.mu.Lock()
	delete(m.objects, key)
	m.mu.Unlock()
	return nil
}

func deriveRel(key string) string {
	if idx := strings.Index(key, "/files/"); idx >= 0 {
		return key[idx+len("/files/"):]
	}
	if strings.HasPrefix(key, "files/") {
		return strings.TrimPrefix(key, "files/")
	}
	return key
}

type capturedEvent struct {
	name string
	data any
}

type eventRecorder struct {
	mu     sync.Mutex
	events []capturedEvent
}

func (r *eventRecorder) record(name string, data any) {
	r.mu.Lock()
	r.events = append(r.events, capturedEvent{name: name, data: data})
	r.mu.Unlock()
}

func (r *eventRecorder) count(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, ev := range r.events {
		if ev.name == name {
			n++
		}
	}
	return n
}

func (r *eventRecorder) last(name string) (any, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := len(r.events) - 1; i >= 0; i-- {
		if r.events[i].name == name {
			return r.events[i].data, true
		}
	}
	return nil, false
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestAppHeadlessSaveConfigSetAutomationAndDirectoryHelpers(t *testing.T) {
	tmp := t.TempDir()
	uploadDir := filepath.Join(tmp, "upload-dir")
	if err := os.MkdirAll(uploadDir, 0o755); err != nil {
		t.Fatalf("mkdir uploadDir: %v", err)
	}

	s3Mock := newMemS3()
	rec := &eventRecorder{}

	var openedDir string
	a, err := NewAppWithOptions(Options{
		ConfigPath: filepath.Join(tmp, "config.json"),
		StorePath:  filepath.Join(tmp, "state.json"),
		RawFactory: func(cfg config.Config) (r2.RawS3API, error) {
			return s3Mock, nil
		},
		EngineOptions: syncer.EngineOptions{
			SettleWindow:            30 * time.Millisecond,
			WatcherTickInterval:     15 * time.Millisecond,
			InitialHeadPollInterval: 20 * time.Millisecond,
		},
		EventSink: rec.record,
		DirPicker: func(defaultDir string) (string, error) {
			return uploadDir, nil
		},
		DirOpener: func(dir string) error {
			openedDir = dir
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewAppWithOptions: %v", err)
	}
	// Passing a plain context.Background() to Startup must NEVER crash Wails runtime helpers.
	a.Startup(context.Background())
	defer a.Shutdown(context.Background())

	picked, err := a.SelectDirectory()
	if err != nil {
		t.Fatalf("SelectDirectory: %v", err)
	}
	if picked != uploadDir {
		t.Fatalf("SelectDirectory got %q, want %q", picked, uploadDir)
	}

	cfg := config.Config{
		Role:            config.RoleUploader,
		SyncDir:         uploadDir,
		AccountID:       "acct-123",
		AccessKeyID:     "ak-123",
		SecretAccessKey: "sk-123",
		BucketName:      "relay-bucket",
		Prefix:          "team-relay",
	}
	if err := a.SaveConfig(cfg); err != nil {
		t.Fatalf("SaveConfig: %v", err)
	}

	gotCfg := a.GetConfig()
	if gotCfg.Prefix != "team-relay/" {
		t.Fatalf("GetConfig().Prefix = %q, want %q", gotCfg.Prefix, "team-relay/")
	}
	if rec.count(EventConfigUpdated) == 0 {
		t.Fatalf("expected %q event after SaveConfig", EventConfigUpdated)
	}

	updatedCfg, err := a.SetAutomation(true, false, 30)
	if err != nil {
		t.Fatalf("SetAutomation: %v", err)
	}
	if !updatedCfg.AutoUpload || updatedCfg.PollIntervalSec != 30 {
		t.Fatalf("unexpected SetAutomation result: %+v", updatedCfg)
	}

	if err := a.OpenSyncDirectory(); err != nil {
		t.Fatalf("OpenSyncDirectory: %v", err)
	}
	if openedDir != filepath.Clean(uploadDir) {
		t.Fatalf("OpenSyncDirectory opened %q, want %q", openedDir, filepath.Clean(uploadDir))
	}

	quotaEventsBeforeTest := rec.count(EventQuotaUpdated)
	draftCfg := gotCfg
	draftCfg.BucketName = "unsaved-draft-bucket"
	snap, err := a.TestConnection(draftCfg)
	if err != nil {
		t.Fatalf("TestConnection: %v", err)
	}
	if snap.SafeStorageBytes != r2.SafeStorageLimitBytes {
		t.Fatalf("TestConnection SafeStorageBytes = %d, want %d", snap.SafeStorageBytes, r2.SafeStorageLimitBytes)
	}
	if got := rec.count(EventQuotaUpdated); got != quotaEventsBeforeTest {
		t.Fatalf("TestConnection must not emit %q for unsaved draft config: count=%d, want %d", EventQuotaUpdated, got, quotaEventsBeforeTest)
	}
}

func TestAppHeadlessRelayUploadAndDownloadLifecycle(t *testing.T) {
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "src")
	dstDir := filepath.Join(tmp, "dst")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		t.Fatalf("mkdir dst: %v", err)
	}

	payload := []byte("hello across borders via cloudflare r2 free tier")
	if err := os.WriteFile(filepath.Join(srcDir, "report.txt"), payload, 0o644); err != nil {
		t.Fatalf("write report.txt: %v", err)
	}

	sharedS3 := newMemS3()
	upRec := &eventRecorder{}
	dlRec := &eventRecorder{}

	fastOpts := syncer.EngineOptions{
		SettleWindow:            25 * time.Millisecond,
		WatcherTickInterval:     10 * time.Millisecond,
		InitialHeadPollInterval: 20 * time.Millisecond,
	}

	uploader, err := NewHeadlessApp(
		filepath.Join(tmp, "up-config.json"),
		filepath.Join(tmp, "up-state.json"),
		func(cfg config.Config) (r2.RawS3API, error) { return sharedS3, nil },
		nil,
		fastOpts,
		upRec.record,
	)
	if err != nil {
		t.Fatalf("NewHeadlessApp uploader: %v", err)
	}
	defer uploader.Shutdown(context.Background())

	if err := uploader.SaveConfig(config.Config{
		Role:            config.RoleUploader,
		SyncDir:         srcDir,
		AccountID:       "acct-1",
		AccessKeyID:     "ak-1",
		SecretAccessKey: "sk-1",
		BucketName:      "relay-bucket",
		Prefix:          "sync-relay/",
	}); err != nil {
		t.Fatalf("uploader SaveConfig: %v", err)
	}

	files, err := uploader.GetLocalFiles()
	if err != nil {
		t.Fatalf("GetLocalFiles: %v", err)
	}
	if len(files) != 1 || files[0].RelPath != "report.txt" || files[0].Status != syncer.FileStatusPending || !files[0].DefaultChecked {
		t.Fatalf("unexpected GetLocalFiles before upload: %+v", files)
	}

	if err := uploader.StartUpload([]string{"report.txt"}); err != nil {
		t.Fatalf("StartUpload: %v", err)
	}

	// Wait until uploader reaches waiting_remote phase.
	waitForCondition(t, 3*time.Second, "uploader waiting_remote phase", func() bool {
		p := uploader.GetTaskProgress()
		return p.Phase == syncer.PhaseWaitingRemote
	})

	downloader, err := NewHeadlessApp(
		filepath.Join(tmp, "dl-config.json"),
		filepath.Join(tmp, "dl-state.json"),
		func(cfg config.Config) (r2.RawS3API, error) { return sharedS3, nil },
		nil,
		fastOpts,
		dlRec.record,
	)
	if err != nil {
		t.Fatalf("NewHeadlessApp downloader: %v", err)
	}
	defer downloader.Shutdown(context.Background())

	if err := downloader.SaveConfig(config.Config{
		Role:            config.RoleDownloader,
		SyncDir:         dstDir,
		AccountID:       "acct-1",
		AccessKeyID:     "ak-1",
		SecretAccessKey: "sk-1",
		BucketName:      "relay-bucket",
		Prefix:          "sync-relay/",
	}); err != nil {
		t.Fatalf("downloader SaveConfig: %v", err)
	}

	viewBefore, err := downloader.GetRemoteAndHistory()
	if err != nil {
		t.Fatalf("GetRemoteAndHistory before download: %v", err)
	}
	if len(viewBefore.Pending) != 1 || viewBefore.Pending[0].RelPath != "report.txt" {
		t.Fatalf("expected 1 pending remote file, got %+v", viewBefore.Pending)
	}

	if err := downloader.StartDownload(); err != nil {
		t.Fatalf("StartDownload: %v", err)
	}

	// Wait until downloader finishes and uploader observes 404 -> synced.
	waitForCondition(t, 3*time.Second, "downloader completion and uploader synced state", func() bool {
		dlProg := downloader.GetTaskProgress()
		upProg := uploader.GetTaskProgress()
		return !dlProg.Active && dlProg.Phase == syncer.PhaseCompleted && !upProg.Active && upProg.Phase == syncer.PhaseCompleted
	})

	gotBytes, err := os.ReadFile(filepath.Join(dstDir, "report.txt"))
	if err != nil {
		t.Fatalf("read downloaded report.txt: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatalf("downloaded bytes mismatch: got %q, want %q", gotBytes, payload)
	}

	viewAfter, err := downloader.GetRemoteAndHistory()
	if err != nil {
		t.Fatalf("GetRemoteAndHistory after download: %v", err)
	}
	if len(viewAfter.Pending) != 0 {
		t.Fatalf("expected 0 pending remote objects after cleanup, got %d", len(viewAfter.Pending))
	}
	if len(viewAfter.History) != 1 || viewAfter.History[0].RelPath != "report.txt" {
		t.Fatalf("expected 1 download history record, got %+v", viewAfter.History)
	}

	afterFiles, err := uploader.GetLocalFiles()
	if err != nil {
		t.Fatalf("GetLocalFiles after relay completion: %v", err)
	}
	if len(afterFiles) != 1 || afterFiles[0].Status != syncer.FileStatusSynced || afterFiles[0].DefaultChecked {
		t.Fatalf("expected synced & unchecked file after relay completion, got %+v", afterFiles)
	}
	if upRec.count(EventTaskProgress) == 0 || upRec.count(EventQuotaUpdated) == 0 {
		t.Fatalf("expected task:progress and quota:updated events on uploader")
	}
}

func TestAppHeadlessRiskBlockEmitsEventAndDisablesAutomation(t *testing.T) {
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "src")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "movie.mp4"), []byte("1234567890"), 0o644); err != nil {
		t.Fatalf("write movie.mp4: %v", err)
	}

	s3Mock := newMemS3()
	// Seed 9.50 GB existing bucket usage so adding even 10 B crosses SafeStorageLimitBytes (9,500,000,000 B).
	s3Mock.seedVirtual("other-data/existing.bin", r2.SafeStorageLimitBytes)

	rec := &eventRecorder{}
	a, err := NewHeadlessApp(
		filepath.Join(tmp, "cfg.json"),
		filepath.Join(tmp, "state.json"),
		func(cfg config.Config) (r2.RawS3API, error) { return s3Mock, nil },
		nil,
		syncer.EngineOptions{
			SettleWindow:            25 * time.Millisecond,
			WatcherTickInterval:     10 * time.Millisecond,
			InitialHeadPollInterval: 20 * time.Millisecond,
		},
		rec.record,
	)
	if err != nil {
		t.Fatalf("NewHeadlessApp: %v", err)
	}
	defer a.Shutdown(context.Background())

	if err := a.SaveConfig(config.Config{
		Role:            config.RoleUploader,
		SyncDir:         srcDir,
		AccountID:       "acct-1",
		AccessKeyID:     "ak-1",
		SecretAccessKey: "sk-1",
		BucketName:      "relay-bucket",
		Prefix:          "sync-relay/",
		AutoUpload:      true,
	}); err != nil {
		t.Fatalf("SaveConfig: %v", err)
	}

	if err := a.StartUpload([]string{"movie.mp4"}); err != nil {
		t.Fatalf("StartUpload: %v", err)
	}

	waitForCondition(t, 3*time.Second, "risk:blocked event", func() bool {
		return rec.count(EventRiskBlocked) > 0
	})

	rawEv, ok := rec.last(EventRiskBlocked)
	if !ok {
		t.Fatalf("missing %q event payload", EventRiskBlocked)
	}
	riskEv, ok := rawEv.(RiskBlockedEvent)
	if !ok {
		t.Fatalf("unexpected risk event type %T", rawEv)
	}
	if len(riskEv.Reasons) == 0 {
		t.Fatalf("expected non-empty rejection reasons in RiskBlockedEvent")
	}

	// Automation toggle must have been auto-disabled when blocked.
	if a.GetConfig().AutoUpload {
		t.Fatalf("expected AutoUpload to be auto-disabled after risk block")
	}
}

func TestAppVersionAndUpdateBindings(t *testing.T) {
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "src")
	dstDir := filepath.Join(tmp, "dst")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		t.Fatalf("mkdir dst: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "payload.bin"), []byte("hello-update-gate"), 0o644); err != nil {
		t.Fatalf("write payload.bin: %v", err)
	}

	exePath := filepath.Join(tmp, "r2sync.exe")
	if err := os.WriteFile(exePath, []byte("old-app-v1.1.0"), 0o755); err != nil {
		t.Fatalf("write fake exe: %v", err)
	}
	newExeBytes := []byte("new-app-v1.2.0")
	newExeHash := sha256.Sum256(newExeBytes)
	checksums := hex.EncodeToString(newExeHash[:]) + "  r2sync-windows-amd64.exe\n"

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/ElvisJENSEN/r2sync/releases/latest":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v1.2.0",
				"html_url": "https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0",
				"body":     "v1.2.0 notes",
				"assets": []map[string]any{
					{
						"name":                 "r2sync-windows-amd64.exe",
						"browser_download_url": srv.URL + "/download/r2sync-windows-amd64.exe",
						"size":                 len(newExeBytes),
					},
					{
						"name":                 "checksums.txt",
						"browser_download_url": srv.URL + "/download/checksums.txt",
						"size":                 len(checksums),
					},
				},
			})
		case "/download/r2sync-windows-amd64.exe":
			_, _ = w.Write(newExeBytes)
		case "/download/checksums.txt":
			_, _ = w.Write([]byte(checksums))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	sharedS3 := newMemS3()
	rec := &eventRecorder{}

	var (
		mu              sync.Mutex
		restartedTarget string
	)
	fastOpts := syncer.EngineOptions{
		SettleWindow:            25 * time.Millisecond,
		WatcherTickInterval:     10 * time.Millisecond,
		InitialHeadPollInterval: 20 * time.Millisecond,
	}

	uploader, err := NewAppWithOptions(Options{
		ConfigPath:    filepath.Join(tmp, "up-config.json"),
		StorePath:     filepath.Join(tmp, "up-state.json"),
		RawFactory:    func(cfg config.Config) (r2.RawS3API, error) { return sharedS3, nil },
		EngineOptions: fastOpts,
		EventSink:     rec.record,
		UpdaterOptions: &updater.ManagerOptions{
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache"),
			GOOS:           "windows",
			GOARCH:         "amd64",
			ExecutablePath: exePath,
			InitialDelay:   time.Hour,
			CheckInterval:  time.Hour,
			OnRestart: func(target string) error {
				mu.Lock()
				restartedTarget = target
				mu.Unlock()
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAppWithOptions uploader: %v", err)
	}
	defer uploader.Shutdown(context.Background())

	if gotVer := uploader.GetVersion(); gotVer != "v1.1.0" {
		t.Fatalf("GetVersion() = %q, want %q", gotVer, "v1.1.0")
	}

	// Save config with AutoUpdate=false first so CheckForUpdate stops at StateAvailable.
	if err := uploader.SaveConfig(config.Config{
		Role:            config.RoleUploader,
		SyncDir:         srcDir,
		AccountID:       "acct-1",
		AccessKeyID:     "ak-1",
		SecretAccessKey: "sk-1",
		BucketName:      "relay-bucket",
		Prefix:          "sync-relay/",
		AutoUpdate:      false,
	}); err != nil {
		t.Fatalf("uploader SaveConfig: %v", err)
	}

	st, err := uploader.CheckForUpdate()
	if err != nil {
		t.Fatalf("CheckForUpdate: %v", err)
	}
	if st.State != updater.StateAvailable {
		t.Fatalf("CheckForUpdate state = %q, want %q", st.State, updater.StateAvailable)
	}
	if rec.count(EventUpdateStatus) == 0 {
		t.Fatalf("expected %q event to be emitted", EventUpdateStatus)
	}

	// Start an active upload task so ApplyUpdate parks in waiting_idle.
	if err := uploader.StartUpload([]string{"payload.bin"}); err != nil {
		t.Fatalf("StartUpload: %v", err)
	}
	waitForCondition(t, 3*time.Second, "uploader waiting_remote", func() bool {
		return uploader.GetTaskProgress().Phase == syncer.PhaseWaitingRemote
	})

	st, err = uploader.ApplyUpdate()
	if err != nil {
		t.Fatalf("ApplyUpdate while busy: %v", err)
	}
	if st.State != updater.StateWaitingIdle {
		t.Fatalf("ApplyUpdate while busy state = %q, want %q", st.State, updater.StateWaitingIdle)
	}
	if uploader.GetUpdateStatus().State != updater.StateWaitingIdle {
		t.Fatalf("GetUpdateStatus() = %q, want %q", uploader.GetUpdateStatus().State, updater.StateWaitingIdle)
	}

	// Completing the upload via downloader triggers Engine idle -> NotifyIdle -> applies update!
	downloader, err := NewHeadlessApp(
		filepath.Join(tmp, "dl-config.json"),
		filepath.Join(tmp, "dl-state.json"),
		func(cfg config.Config) (r2.RawS3API, error) { return sharedS3, nil },
		nil,
		fastOpts,
		nil,
	)
	if err != nil {
		t.Fatalf("NewHeadlessApp downloader: %v", err)
	}
	defer downloader.Shutdown(context.Background())

	if err := downloader.SaveConfig(config.Config{
		Role:            config.RoleDownloader,
		SyncDir:         dstDir,
		AccountID:       "acct-1",
		AccessKeyID:     "ak-1",
		SecretAccessKey: "sk-1",
		BucketName:      "relay-bucket",
		Prefix:          "sync-relay/",
	}); err != nil {
		t.Fatalf("downloader SaveConfig: %v", err)
	}
	if err := downloader.StartDownload(); err != nil {
		t.Fatalf("StartDownload: %v", err)
	}

	wantExePath := exePath
	if resolved, evalErr := filepath.EvalSymlinks(exePath); evalErr == nil {
		wantExePath = resolved
	}
	waitForCondition(t, 5*time.Second, "update automatically applied after task became idle", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return restartedTarget == wantExePath
	})

	gotBytes, err := os.ReadFile(exePath)
	if err != nil {
		t.Fatalf("read updated exe: %v", err)
	}
	if !bytes.Equal(gotBytes, newExeBytes) {
		t.Fatalf("updated exe content = %q, want %q", gotBytes, newExeBytes)
	}
}

func TestAppShutdownDoesNotTriggerWaitingIdleUpdate(t *testing.T) {
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "src")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "payload.bin"), []byte("active-during-shutdown"), 0o644); err != nil {
		t.Fatalf("write payload.bin: %v", err)
	}

	exePath := filepath.Join(tmp, "r2sync.exe")
	origExe := []byte("old-app-v1.1.0")
	if err := os.WriteFile(exePath, origExe, 0o755); err != nil {
		t.Fatalf("write fake exe: %v", err)
	}
	newExeBytes := []byte("new-app-v1.2.0")
	newExeHash := sha256.Sum256(newExeBytes)
	checksums := hex.EncodeToString(newExeHash[:]) + "  r2sync-windows-amd64.exe\n"

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/ElvisJENSEN/r2sync/releases/latest":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v1.2.0",
				"html_url": "https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0",
				"assets": []map[string]any{
					{
						"name":                 "r2sync-windows-amd64.exe",
						"browser_download_url": srv.URL + "/download/r2sync-windows-amd64.exe",
						"size":                 len(newExeBytes),
					},
					{
						"name":                 "checksums.txt",
						"browser_download_url": srv.URL + "/download/checksums.txt",
						"size":                 len(checksums),
					},
				},
			})
		case "/download/r2sync-windows-amd64.exe":
			_, _ = w.Write(newExeBytes)
		case "/download/checksums.txt":
			_, _ = w.Write([]byte(checksums))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	var restarts atomic.Int32
	a, err := NewAppWithOptions(Options{
		ConfigPath: filepath.Join(tmp, "cfg.json"),
		StorePath:  filepath.Join(tmp, "state.json"),
		RawFactory: func(cfg config.Config) (r2.RawS3API, error) { return newMemS3(), nil },
		EngineOptions: syncer.EngineOptions{
			SettleWindow:            25 * time.Millisecond,
			WatcherTickInterval:     10 * time.Millisecond,
			InitialHeadPollInterval: 20 * time.Millisecond,
		},
		UpdaterOptions: &updater.ManagerOptions{
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache"),
			GOOS:           "windows",
			GOARCH:         "amd64",
			ExecutablePath: exePath,
			InitialDelay:   time.Hour,
			CheckInterval:  time.Hour,
			OnRestart: func(string) error {
				restarts.Add(1)
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAppWithOptions: %v", err)
	}

	if err := a.SaveConfig(config.Config{
		Role:            config.RoleUploader,
		SyncDir:         srcDir,
		AccountID:       "acct-1",
		AccessKeyID:     "ak-1",
		SecretAccessKey: "sk-1",
		BucketName:      "relay-bucket",
		Prefix:          "sync-relay/",
		AutoUpdate:      true,
	}); err != nil {
		t.Fatalf("SaveConfig: %v", err)
	}

	if err := a.StartUpload([]string{"payload.bin"}); err != nil {
		t.Fatalf("StartUpload: %v", err)
	}
	waitForCondition(t, 3*time.Second, "uploader waiting_remote", func() bool {
		return a.GetTaskProgress().Phase == syncer.PhaseWaitingRemote
	})

	st, err := a.CheckForUpdate()
	if err != nil || st.State != updater.StateWaitingIdle {
		t.Fatalf("expected waiting_idle update while uploading, got state=%q err=%v", st.State, err)
	}

	a.Shutdown(context.Background())
	time.Sleep(80 * time.Millisecond)

	if restarts.Load() != 0 {
		t.Fatalf("App.Shutdown must not trigger waiting_idle update apply/restart, got %d restarts", restarts.Load())
	}
	gotExe, err := os.ReadFile(exePath)
	if err != nil || !bytes.Equal(gotExe, origExe) {
		t.Fatalf("exe must stay untouched on shutdown, got %q (err=%v)", gotExe, err)
	}
}

func TestAppCustomPartSizeConfigAndTestConnection(t *testing.T) {
	const miB = int64(1024 * 1024)

	tmp := t.TempDir()
	uploadDir := filepath.Join(tmp, "upload-dir")
	if err := os.MkdirAll(uploadDir, 0o755); err != nil {
		t.Fatalf("mkdir uploadDir: %v", err)
	}

	cfgPath := filepath.Join(tmp, "config.json")
	s3Mock := newMemS3()
	rec := &eventRecorder{}

	var (
		factoryMu      sync.Mutex
		lastFactoryCfg config.Config
	)
	a, err := NewHeadlessApp(
		cfgPath,
		filepath.Join(tmp, "state.json"),
		func(cfg config.Config) (r2.RawS3API, error) {
			factoryMu.Lock()
			lastFactoryCfg = cfg
			factoryMu.Unlock()
			return s3Mock, nil
		},
		nil,
		syncer.EngineOptions{
			SettleWindow:            25 * time.Millisecond,
			WatcherTickInterval:     10 * time.Millisecond,
			InitialHeadPollInterval: 20 * time.Millisecond,
		},
		rec.record,
	)
	if err != nil {
		t.Fatalf("NewHeadlessApp: %v", err)
	}
	defer a.Shutdown(context.Background())

	savedCfg := config.Config{
		Role:              config.RoleUploader,
		SyncDir:           uploadDir,
		AccountID:         "acct-custom-part",
		AccessKeyID:       "ak-custom-part",
		SecretAccessKey:   "sk-custom-part",
		BucketName:        "relay-bucket",
		Prefix:            "sync-relay/",
		UploadConcurrency: 6,
		PartSizeMB:        24,
	}
	if err := a.SaveConfig(savedCfg); err != nil {
		t.Fatalf("SaveConfig(PartSizeMB=24): %v", err)
	}

	if got := a.GetConfig().PartSizeMB; got != 24 {
		t.Fatalf("GetConfig().PartSizeMB = %d, want 24", got)
	}

	persisted, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if persisted.PartSizeMB != 24 {
		t.Fatalf("persisted PartSizeMB = %d, want 24", persisted.PartSizeMB)
	}

	rawEv, ok := rec.last(EventConfigUpdated)
	if !ok {
		t.Fatalf("expected %q event after SaveConfig", EventConfigUpdated)
	}
	emittedCfg, ok := rawEv.(config.Config)
	if !ok || emittedCfg.PartSizeMB != 24 {
		t.Fatalf("emitted %q payload = %#v, want config.Config with PartSizeMB=24", EventConfigUpdated, rawEv)
	}

	// TestConnection succeeds with unsaved draft PartSizeMB=16 without mutating saved PartSizeMB=24.
	draftCfg := a.GetConfig()
	draftCfg.BucketName = "draft-relay-bucket"
	draftCfg.PartSizeMB = 16
	draftCfg.UploadConcurrency = 4

	snap, err := a.TestConnection(draftCfg)
	if err != nil {
		t.Fatalf("TestConnection(PartSizeMB=16): %v", err)
	}
	if snap.SafeStorageBytes != r2.SafeStorageLimitBytes {
		t.Fatalf("TestConnection SafeStorageBytes = %d, want %d", snap.SafeStorageBytes, r2.SafeStorageLimitBytes)
	}
	factoryMu.Lock()
	gotFactoryCfg := lastFactoryCfg
	factoryMu.Unlock()
	if gotFactoryCfg.PartSizeMB != 16 || gotFactoryCfg.UploadConcurrency != 4 {
		t.Fatalf("TestConnection passed cfg=%+v to RawFactory, want PartSizeMB=16 UploadConcurrency=4", gotFactoryCfg)
	}
	if got := a.GetConfig().PartSizeMB; got != 24 {
		t.Fatalf("TestConnection must not mutate saved PartSizeMB: got %d, want 24", got)
	}

	// Saving PartSizeMB=5 must drive App.StartUpload to split a 6 MiB file into 5 MiB + 1 MiB multipart parts.
	savedCfg.PartSizeMB = 5
	savedCfg.UploadConcurrency = 2
	if err := a.SaveConfig(savedCfg); err != nil {
		t.Fatalf("SaveConfig(PartSizeMB=5): %v", err)
	}

	payload6MiB := bytes.Repeat([]byte("r2sync-6m-part!"), int((6*miB)/15)+1)[:6*miB]
	if err := os.WriteFile(filepath.Join(uploadDir, "six-mib.bin"), payload6MiB, 0o644); err != nil {
		t.Fatalf("write six-mib.bin: %v", err)
	}
	if err := a.StartUpload([]string{"six-mib.bin"}); err != nil {
		t.Fatalf("StartUpload(six-mib.bin): %v", err)
	}

	waitForCondition(t, 5*time.Second, "uploader waiting_remote for six-mib.bin", func() bool {
		return a.GetTaskProgress().Phase == syncer.PhaseWaitingRemote
	})

	remoteKey := "sync-relay/files/six-mib.bin"
	s3Mock.mu.Lock()
	putCount := s3Mock.putByKey[remoteKey]
	mpCount := s3Mock.createMultipartByKey[remoteKey]
	partSizes := make(map[int32]int64, len(s3Mock.uploadPartSizesByKey[remoteKey]))
	for k, v := range s3Mock.uploadPartSizesByKey[remoteKey] {
		partSizes[k] = v
	}
	s3Mock.mu.Unlock()

	if putCount != 0 || mpCount != 1 {
		t.Fatalf("expected multipart upload (put=0, mp=1) for 6 MiB file at PartSizeMB=5, got put=%d mp=%d", putCount, mpCount)
	}
	if len(partSizes) != 2 || partSizes[1] != 5*miB || partSizes[2] != 1*miB {
		t.Fatalf("expected 2 UploadPart calls [5 MiB, 1 MiB], got %+v", partSizes)
	}
}
