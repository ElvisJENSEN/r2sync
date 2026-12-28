package syncer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"syncfiles/internal/config"
	"syncfiles/internal/r2"
	"syncfiles/internal/state"
)

type testStoredObject struct {
	data         []byte
	virtualSize  int64
	metadata     map[string]string
	etag         string
	lastModified time.Time
}

func (o *testStoredObject) size() int64 {
	if o.virtualSize > 0 {
		return o.virtualSize
	}
	return int64(len(o.data))
}

type testMultipart struct {
	key       string
	uploadID  string
	metadata  map[string]string
	initiated time.Time
	parts     map[int32][]byte
	partETags map[int32]string
}

type testFakeS3 struct {
	mu sync.Mutex

	objects    map[string]*testStoredObject
	multiparts map[string]*testMultipart
	seq        int

	putByKey             map[string]int
	createMultipartByKey map[string]int
	headByKey            map[string]int
	deleteByKey          map[string]int
}

func newTestFakeS3() *testFakeS3 {
	return &testFakeS3{
		objects:              make(map[string]*testStoredObject),
		multiparts:           make(map[string]*testMultipart),
		putByKey:             make(map[string]int),
		createMultipartByKey: make(map[string]int),
		headByKey:            make(map[string]int),
		deleteByKey:          make(map[string]int),
	}
}

func copyMetadata(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[strings.ToLower(k)] = v
	}
	return out
}

func (f *testFakeS3) seedVirtualObject(key string, virtualBytes int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = &testStoredObject{
		virtualSize:  virtualBytes,
		metadata:     map[string]string{},
		etag:         "virtual-etag",
		lastModified: time.Now().UTC(),
	}
}

func (f *testFakeS3) seedRelayFile(key string, payload []byte, mtimeUnix int64) string {
	sum := sha256.Sum256(payload)
	shaHex := hex.EncodeToString(sum[:])
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = &testStoredObject{
		data: append([]byte(nil), payload...),
		metadata: map[string]string{
			"sha256": shaHex,
			"size":   strconv.Itoa(len(payload)),
			"mtime":  strconv.FormatInt(mtimeUnix, 10),
		},
		etag:         shaHex[:16],
		lastModified: time.Now().UTC(),
	}
	return shaHex
}

func (f *testFakeS3) hasObject(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.objects[key]
	return ok
}

func (f *testFakeS3) objectBytes(key string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	obj, ok := f.objects[key]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), obj.data...), true
}

func (f *testFakeS3) uploadCountForKey(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.putByKey[key] + f.createMultipartByKey[key]
}

func (f *testFakeS3) relayObjectKeys(prefix string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func (f *testFakeS3) PutSingle(ctx context.Context, key string, body io.Reader, size int64, metadata map[string]string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	if int64(len(raw)) != size {
		return fmt.Errorf("PutSingle size mismatch for %q: got %d, want %d", key, len(raw), size)
	}
	sum := sha256.Sum256(raw)

	f.mu.Lock()
	defer f.mu.Unlock()
	f.putByKey[key]++
	f.objects[key] = &testStoredObject{
		data:         raw,
		metadata:     copyMetadata(metadata),
		etag:         hex.EncodeToString(sum[:8]),
		lastModified: time.Now().UTC(),
	}
	return nil
}

func (f *testFakeS3) CreateMultipart(ctx context.Context, key string, metadata map[string]string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createMultipartByKey[key]++
	f.seq++
	id := fmt.Sprintf("upload-%d", f.seq)
	f.multiparts[id] = &testMultipart{
		key:       key,
		uploadID:  id,
		metadata:  copyMetadata(metadata),
		initiated: time.Now().UTC(),
		parts:     make(map[int32][]byte),
		partETags: make(map[int32]string),
	}
	return id, nil
}

func (f *testFakeS3) UploadPart(ctx context.Context, key, uploadID string, partNumber int32, body io.Reader, size int64) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		return "", err
	}
	if int64(len(raw)) != size {
		return "", fmt.Errorf("UploadPart size mismatch: got %d, want %d", len(raw), size)
	}
	sum := sha256.Sum256(raw)
	etag := hex.EncodeToString(sum[:8])

	f.mu.Lock()
	defer f.mu.Unlock()
	mp, ok := f.multiparts[uploadID]
	if !ok || mp.key != key {
		return "", fmt.Errorf("multipart %q not found", uploadID)
	}
	mp.parts[partNumber] = raw
	mp.partETags[partNumber] = etag
	return etag, nil
}

func (f *testFakeS3) CompleteMultipart(ctx context.Context, key, uploadID string, parts []r2.CompletedPart) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	mp, ok := f.multiparts[uploadID]
	if !ok || mp.key != key {
		return fmt.Errorf("multipart %q not found", uploadID)
	}
	var buf bytes.Buffer
	for _, p := range parts {
		chunk, exists := mp.parts[p.PartNumber]
		if !exists || mp.partETags[p.PartNumber] != p.ETag {
			return fmt.Errorf("invalid part %d", p.PartNumber)
		}
		buf.Write(chunk)
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	f.objects[key] = &testStoredObject{
		data:         append([]byte(nil), raw...),
		metadata:     copyMetadata(mp.metadata),
		etag:         hex.EncodeToString(sum[:8]),
		lastModified: time.Now().UTC(),
	}
	delete(f.multiparts, uploadID)
	return nil
}

func (f *testFakeS3) AbortMultipart(ctx context.Context, _ string, uploadID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.multiparts, uploadID)
	return nil
}

func (f *testFakeS3) ListMultipartOlderThan(ctx context.Context, prefix string, cutoff time.Time) ([]r2.MultipartUploadInfo, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []r2.MultipartUploadInfo
	for _, mp := range f.multiparts {
		if prefix != "" && !strings.HasPrefix(mp.key, prefix) {
			continue
		}
		if !mp.initiated.After(cutoff) {
			out = append(out, r2.MultipartUploadInfo{
				Key:       mp.key,
				UploadID:  mp.uploadID,
				Initiated: mp.initiated,
			})
		}
	}
	return out, 1, nil
}

func (f *testFakeS3) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	obj, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%s: %w", key, r2.ErrObjectNotFound)
	}
	if length <= 0 {
		return io.NopCloser(bytes.NewReader(append([]byte(nil), obj.data...))), nil
	}
	if offset >= int64(len(obj.data)) {
		return nil, fmt.Errorf("offset %d out of range %d", offset, len(obj.data))
	}
	end := offset + length
	if end > int64(len(obj.data)) {
		end = int64(len(obj.data))
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), obj.data[offset:end]...))), nil
}

func (f *testFakeS3) HeadObject(ctx context.Context, key string) (r2.ObjectMeta, bool, error) {
	if err := ctx.Err(); err != nil {
		return r2.ObjectMeta{}, false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.headByKey[key]++
	obj, ok := f.objects[key]
	if !ok {
		return r2.ObjectMeta{}, false, nil
	}
	mtime, _ := strconv.ParseInt(obj.metadata["mtime"], 10, 64)
	return r2.ObjectMeta{
		Key:          key,
		Size:         obj.size(),
		SHA256:       obj.metadata["sha256"],
		OrigMtime:    mtime,
		LastModified: obj.lastModified,
		ETag:         obj.etag,
	}, true, nil
}

func (f *testFakeS3) ListObjects(ctx context.Context, prefix string) ([]r2.ObjectMeta, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := make([]string, 0, len(f.objects))
	for k := range f.objects {
		if prefix == "" || strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]r2.ObjectMeta, 0, len(keys))
	for _, k := range keys {
		obj := f.objects[k]
		rel := k
		if prefix != "" {
			rel = strings.TrimPrefix(k, prefix)
		}
		out = append(out, r2.ObjectMeta{
			Key:          k,
			RelPath:      rel,
			Size:         obj.size(),
			LastModified: obj.lastModified,
			ETag:         obj.etag,
		})
	}
	return out, 1, nil
}

func (f *testFakeS3) DeleteObject(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteByKey[key]++
	delete(f.objects, key)
	return nil
}

func makeTestConfig(role config.Role, syncDir string, autoUpload, autoDownload bool) config.Config {
	return config.Config{
		Role:            role,
		SyncDir:         syncDir,
		AccountID:       "acct-test-123",
		AccessKeyID:     "ak-test",
		SecretAccessKey: "sk-test",
		BucketName:      "relay-bucket",
		Prefix:          "sync-relay/",
		AutoUpload:      autoUpload,
		AutoDownload:    autoDownload,
		PollIntervalSec: 60,
	}.Normalized()
}

func fastTestOptions() EngineOptions {
	return EngineOptions{
		SettleWindow:             80 * time.Millisecond,
		InitialHeadPollInterval:  30 * time.Millisecond,
		ExtendedHeadPollInterval: 90 * time.Millisecond,
		HeadPollBackoffAfter:     5 * time.Second,
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, desc)
}

func findItem(items []LocalFileItem, relPath string) (LocalFileItem, bool) {
	for _, it := range items {
		if it.RelPath == relPath {
			return it, true
		}
	}
	return LocalFileItem{}, false
}

func TestScannerNeverAutoSelectsSyncedEvenWhenModified(t *testing.T) {
	baseDir := t.TempDir()
	upDir := filepath.Join(baseDir, "up")
	downDir := filepath.Join(baseDir, "down")
	if err := os.MkdirAll(upDir, 0o755); err != nil {
		t.Fatalf("mkdir upDir: %v", err)
	}
	if err := os.MkdirAll(downDir, 0o755); err != nil {
		t.Fatalf("mkdir downDir: %v", err)
	}

	upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
	if err != nil {
		t.Fatalf("new upStore: %v", err)
	}
	downStore, err := state.NewStore(filepath.Join(baseDir, "down-state.json"))
	if err != nil {
		t.Fatalf("new downStore: %v", err)
	}

	fakeS3 := newTestFakeS3()
	factory := func(config.Config) (r2.RawS3API, error) { return fakeS3, nil }

	// Write a.bin and ignored OS/part files before starting uploader.
	origA := []byte("original-a-payload")
	if err := os.WriteFile(filepath.Join(upDir, "a.bin"), origA, 0o644); err != nil {
		t.Fatalf("write a.bin: %v", err)
	}
	for _, ignored := range []string{".DS_Store", "Thumbs.db", "desktop.ini", "temp.r2sync.part", "temp.r2sync.part.meta"} {
		if err := os.WriteFile(filepath.Join(upDir, ignored), []byte("ignore-me"), 0o644); err != nil {
			t.Fatalf("write %s: %v", ignored, err)
		}
	}

	upCfg := makeTestConfig(config.RoleUploader, upDir, false, false)
	downCfg := makeTestConfig(config.RoleDownloader, downDir, false, false)

	uploader := NewEngineWithOptions(filepath.Join(baseDir, "up-cfg.json"), upCfg, upStore, factory, nil, EngineCallbacks{}, fastTestOptions())
	defer func() { _ = uploader.Close() }()

	downloader := NewEngineWithOptions(filepath.Join(baseDir, "down-cfg.json"), downCfg, downStore, factory, nil, EngineCallbacks{}, fastTestOptions())
	defer func() { _ = downloader.Close() }()

	// Sync a.bin end-to-end.
	if err := uploader.EnqueueUploads([]string{"a.bin"}); err != nil {
		t.Fatalf("EnqueueUploads(a.bin): %v", err)
	}
	waitForCondition(t, 3*time.Second, "a.bin uploaded and waiting_remote", func() bool {
		return fakeS3.hasObject("sync-relay/files/a.bin") && uploader.CurrentProgress().Phase == PhaseWaitingRemote
	})
	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("TriggerDownloadCheck for initial a.bin: %v", err)
	}
	waitForCondition(t, 3*time.Second, "a.bin marked synced in upStore", func() bool {
		rec, ok := upStore.GetFile(upDir, "a.bin")
		return ok && rec.Status == state.StatusSynced
	})

	// Modify a.bin locally and add new b.bin.
	modifiedA := []byte("modified-a-payload-with-new-bytes")
	if err := os.WriteFile(filepath.Join(upDir, "a.bin"), modifiedA, 0o644); err != nil {
		t.Fatalf("modify a.bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(upDir, "b.bin"), []byte("fresh-b-payload"), 0o644); err != nil {
		t.Fatalf("write b.bin: %v", err)
	}

	// Wait for b.bin to finish its 80ms settle window.
	waitForCondition(t, 2*time.Second, "b.bin settled to pending", func() bool {
		items, scanErr := uploader.ScanLocalFiles()
		if scanErr != nil {
			return false
		}
		bItem, ok := findItem(items, "b.bin")
		return ok && bItem.Status == "pending"
	})

	items, err := uploader.ScanLocalFiles()
	if err != nil {
		t.Fatalf("ScanLocalFiles: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected exactly 2 non-ignored files (a.bin, b.bin), got %d: %+v", len(items), items)
	}

	aItem, ok := findItem(items, "a.bin")
	if !ok {
		t.Fatalf("a.bin missing from ScanLocalFiles: %+v", items)
	}
	if aItem.Status != "synced" || !aItem.LocalModified || aItem.DefaultChecked {
		t.Fatalf("unexpected a.bin item: got %+v, want Status=synced LocalModified=true DefaultChecked=false", aItem)
	}

	bItem, ok := findItem(items, "b.bin")
	if !ok {
		t.Fatalf("b.bin missing from ScanLocalFiles: %+v", items)
	}
	if bItem.Status != "pending" || bItem.LocalModified || !bItem.DefaultChecked {
		t.Fatalf("unexpected b.bin item: got %+v, want Status=pending LocalModified=false DefaultChecked=true", bItem)
	}

	// Manual re-sync of modified a.bin must succeed.
	if err := uploader.EnqueueUploads([]string{"a.bin"}); err != nil {
		t.Fatalf("manual EnqueueUploads(a.bin): %v", err)
	}
	waitForCondition(t, 3*time.Second, "re-uploaded a.bin waiting_remote", func() bool {
		return fakeS3.hasObject("sync-relay/files/a.bin")
	})
	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("TriggerDownloadCheck for re-synced a.bin: %v", err)
	}
	waitForCondition(t, 3*time.Second, "re-synced a.bin marked synced", func() bool {
		items, scanErr := uploader.ScanLocalFiles()
		if scanErr != nil {
			return false
		}
		it, found := findItem(items, "a.bin")
		return found && it.Status == "synced" && !it.LocalModified && !it.DefaultChecked
	})

	gotDownA, err := os.ReadFile(filepath.Join(downDir, "a.bin"))
	if err != nil {
		t.Fatalf("read downloaded a.bin: %v", err)
	}
	if !bytes.Equal(gotDownA, modifiedA) {
		t.Fatalf("downloaded re-synced a.bin mismatch: got %q, want %q", gotDownA, modifiedA)
	}
}

func TestSingleFileEndToEndRelayQueue(t *testing.T) {
	baseDir := t.TempDir()
	upDir := filepath.Join(baseDir, "up")
	downDir := filepath.Join(baseDir, "down")
	if err := os.MkdirAll(filepath.Join(upDir, "nested"), 0o755); err != nil {
		t.Fatalf("mkdir upDir/nested: %v", err)
	}
	if err := os.MkdirAll(downDir, 0o755); err != nil {
		t.Fatalf("mkdir downDir: %v", err)
	}

	payload1 := []byte("relay-file-1-contents")
	payload2 := []byte("relay-file-2-contents-in-subdir")
	if err := os.WriteFile(filepath.Join(upDir, "file1.bin"), payload1, 0o644); err != nil {
		t.Fatalf("write file1.bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(upDir, "nested", "file2.bin"), payload2, 0o644); err != nil {
		t.Fatalf("write nested/file2.bin: %v", err)
	}

	upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
	if err != nil {
		t.Fatalf("new upStore: %v", err)
	}
	downStore, err := state.NewStore(filepath.Join(baseDir, "down-state.json"))
	if err != nil {
		t.Fatalf("new downStore: %v", err)
	}

	fakeS3 := newTestFakeS3()
	factory := func(config.Config) (r2.RawS3API, error) { return fakeS3, nil }

	uploader := NewEngineWithOptions(
		filepath.Join(baseDir, "up-cfg.json"),
		makeTestConfig(config.RoleUploader, upDir, false, false),
		upStore,
		factory,
		nil,
		EngineCallbacks{},
		fastTestOptions(),
	)
	defer func() { _ = uploader.Close() }()

	downloader := NewEngineWithOptions(
		filepath.Join(baseDir, "down-cfg.json"),
		makeTestConfig(config.RoleDownloader, downDir, false, false),
		downStore,
		factory,
		nil,
		EngineCallbacks{},
		fastTestOptions(),
	)
	defer func() { _ = downloader.Close() }()

	// Pass Windows-style backslash path for nested\file2.bin to verify cross-platform normalization.
	if err := uploader.EnqueueUploads([]string{"file1.bin", `nested\file2.bin`}); err != nil {
		t.Fatalf("EnqueueUploads: %v", err)
	}

	waitForCondition(t, 3*time.Second, "file1.bin uploaded and uploader in PhaseWaitingRemote", func() bool {
		prog := uploader.CurrentProgress()
		return prog.Phase == PhaseWaitingRemote && prog.CurrentFile == "file1.bin" && fakeS3.hasObject("sync-relay/files/file1.bin")
	})

	// Sleep past multiple poll intervals to prove file2.bin NEVER starts while file1.bin sits on R2.
	time.Sleep(100 * time.Millisecond)
	relayKeys := fakeS3.relayObjectKeys("sync-relay/files/")
	if len(relayKeys) != 1 || relayKeys[0] != "sync-relay/files/file1.bin" {
		t.Fatalf("expected R2 to hold ONLY file1.bin during relay wait, got %v", relayKeys)
	}
	if got := fakeS3.uploadCountForKey("sync-relay/files/nested/file2.bin"); got != 0 {
		t.Fatalf("expected 0 upload calls for file2.bin while file1.bin waits on R2, got %d", got)
	}

	// Downloader pulls, verifies SHA-256, and deletes file1.bin from R2.
	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("downloader TriggerDownloadCheck #1: %v", err)
	}
	if fakeS3.hasObject("sync-relay/files/file1.bin") {
		t.Fatalf("expected downloader to delete file1.bin from R2")
	}
	got1, err := os.ReadFile(filepath.Join(downDir, "file1.bin"))
	if err != nil || !bytes.Equal(got1, payload1) {
		t.Fatalf("downloaded file1.bin mismatch: err=%v got=%q", err, got1)
	}

	// Uploader HeadObject loop must detect 404, mark file1.bin synced, and upload file2.bin.
	waitForCondition(t, 3*time.Second, "file1.bin marked synced and file2.bin uploaded to R2", func() bool {
		rec1, ok1 := upStore.GetFile(upDir, "file1.bin")
		prog := uploader.CurrentProgress()
		return ok1 && rec1.Status == state.StatusSynced &&
			fakeS3.hasObject("sync-relay/files/nested/file2.bin") &&
			prog.Phase == PhaseWaitingRemote &&
			prog.CurrentFile == "nested/file2.bin"
	})

	// Downloader pulls and deletes file2.bin.
	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("downloader TriggerDownloadCheck #2: %v", err)
	}
	got2, err := os.ReadFile(filepath.Join(downDir, "nested", "file2.bin"))
	if err != nil || !bytes.Equal(got2, payload2) {
		t.Fatalf("downloaded nested/file2.bin mismatch: err=%v got=%q", err, got2)
	}

	waitForCondition(t, 3*time.Second, "file2.bin marked synced and queue completed", func() bool {
		rec2, ok2 := upStore.GetFile(upDir, "nested/file2.bin")
		prog := uploader.CurrentProgress()
		return ok2 && rec2.Status == state.StatusSynced && !prog.Active && prog.Phase == PhaseCompleted
	})

	history := downStore.ListDownloadHistory(10)
	if len(history) != 2 {
		t.Fatalf("expected 2 download history records, got %d: %+v", len(history), history)
	}
}

func TestUploaderRestartDuringWaitingRemoteDoesNotReupload(t *testing.T) {
	baseDir := t.TempDir()
	upDir := filepath.Join(baseDir, "up")
	downDir := filepath.Join(baseDir, "down")
	if err := os.MkdirAll(upDir, 0o755); err != nil {
		t.Fatalf("mkdir upDir: %v", err)
	}
	if err := os.MkdirAll(downDir, 0o755); err != nil {
		t.Fatalf("mkdir downDir: %v", err)
	}

	payload1 := []byte("already-on-r2-before-restart")
	payload2 := []byte("queued-after-restart")
	p1Path := filepath.Join(upDir, "file1.bin")
	p2Path := filepath.Join(upDir, "file2.bin")
	if err := os.WriteFile(p1Path, payload1, 0o644); err != nil {
		t.Fatalf("write file1.bin: %v", err)
	}
	if err := os.WriteFile(p2Path, payload2, 0o644); err != nil {
		t.Fatalf("write file2.bin: %v", err)
	}
	st1, err := os.Stat(p1Path)
	if err != nil {
		t.Fatalf("stat file1.bin: %v", err)
	}

	fakeS3 := newTestFakeS3()
	sha1 := fakeS3.seedRelayFile("sync-relay/files/file1.bin", payload1, st1.ModTime().Unix())

	upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
	if err != nil {
		t.Fatalf("new upStore: %v", err)
	}
	if err := upStore.UpsertFile(upDir, state.FileRecord{
		RelPath:     "file1.bin",
		Status:      state.StatusWaitingRemote,
		SyncedSize:  st1.Size(),
		SyncedMtime: st1.ModTime().Unix(),
		SHA256:      sha1,
		RemoteKey:   "sync-relay/files/file1.bin",
	}); err != nil {
		t.Fatalf("seed StatusWaitingRemote for file1.bin: %v", err)
	}

	downStore, err := state.NewStore(filepath.Join(baseDir, "down-state.json"))
	if err != nil {
		t.Fatalf("new downStore: %v", err)
	}

	factory := func(config.Config) (r2.RawS3API, error) { return fakeS3, nil }

	// Fresh Engine simulates restarting the uploader while file1.bin is still waiting on R2.
	uploader := NewEngineWithOptions(
		filepath.Join(baseDir, "up-cfg.json"),
		makeTestConfig(config.RoleUploader, upDir, false, false),
		upStore,
		factory,
		nil,
		EngineCallbacks{},
		fastTestOptions(),
	)
	defer func() { _ = uploader.Close() }()

	downloader := NewEngineWithOptions(
		filepath.Join(baseDir, "down-cfg.json"),
		makeTestConfig(config.RoleDownloader, downDir, false, false),
		downStore,
		factory,
		nil,
		EngineCallbacks{},
		fastTestOptions(),
	)
	defer func() { _ = downloader.Close() }()

	if err := uploader.EnqueueUploads([]string{"file2.bin"}); err != nil {
		t.Fatalf("EnqueueUploads(file2.bin): %v", err)
	}

	waitForCondition(t, 3*time.Second, "uploader waiting on file1.bin HeadObject", func() bool {
		prog := uploader.CurrentProgress()
		return prog.Phase == PhaseWaitingRemote && prog.CurrentFile == "file1.bin"
	})

	time.Sleep(90 * time.Millisecond)
	if got := fakeS3.uploadCountForKey("sync-relay/files/file1.bin"); got != 0 {
		t.Fatalf("expected 0 PutSingle/CreateMultipart calls for file1.bin after restart, got %d", got)
	}
	if got := fakeS3.uploadCountForKey("sync-relay/files/file2.bin"); got != 0 {
		t.Fatalf("expected file2.bin to wait until file1.bin is deleted on R2, got %d upload calls", got)
	}

	// Downloader pulls and deletes file1.bin from R2.
	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("TriggerDownloadCheck: %v", err)
	}

	// Verify file1.bin transitions to synced with 0 upload calls, and file2.bin then uploads.
	waitForCondition(t, 3*time.Second, "file1.bin synced and file2.bin uploaded", func() bool {
		rec1, ok := upStore.GetFile(upDir, "file1.bin")
		return ok && rec1.Status == state.StatusSynced && fakeS3.hasObject("sync-relay/files/file2.bin")
	})

	if got := fakeS3.uploadCountForKey("sync-relay/files/file1.bin"); got != 0 {
		t.Fatalf("expected PutSingle/CreateMultipart count for file1.bin to remain 0, got %d", got)
	}
	if got := fakeS3.uploadCountForKey("sync-relay/files/file2.bin"); got != 1 {
		t.Fatalf("expected file2.bin to be uploaded once after file1.bin cleared, got %d", got)
	}
}

func TestQuotaExceededTripsCircuitBreaker(t *testing.T) {
	baseDir := t.TempDir()
	upDir := filepath.Join(baseDir, "up")
	if err := os.MkdirAll(upDir, 0o755); err != nil {
		t.Fatalf("mkdir upDir: %v", err)
	}

	// Pre-fill bucket to 9.4999995 GB + 1024 B file > 9.50 GB SafeStorageLimitBytes.
	fakeS3 := newTestFakeS3()
	fakeS3.seedVirtualObject("existing-archive/large.bin", 9_499_999_500)

	candidate := bytes.Repeat([]byte("Q"), 1024)
	if err := os.WriteFile(filepath.Join(upDir, "over-limit.bin"), candidate, 0o644); err != nil {
		t.Fatalf("write over-limit.bin: %v", err)
	}

	upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
	if err != nil {
		t.Fatalf("new upStore: %v", err)
	}

	cfgPath := filepath.Join(baseDir, "config.json")
	initialCfg := makeTestConfig(config.RoleUploader, upDir, true, false)
	if err := config.Save(cfgPath, initialCfg); err != nil {
		t.Fatalf("save initial config: %v", err)
	}

	var (
		riskMu      sync.Mutex
		riskCalled  bool
		blockedErr  r2.QuotaExceededError
		blockedCfg  config.Config
	)

	uploader := NewEngineWithOptions(
		cfgPath,
		initialCfg,
		upStore,
		func(config.Config) (r2.RawS3API, error) { return fakeS3, nil },
		nil,
		EngineCallbacks{
			OnRiskBlocked: func(qErr r2.QuotaExceededError, updatedCfg config.Config) {
				riskMu.Lock()
				riskCalled = true
				blockedErr = qErr
				blockedCfg = updatedCfg
				riskMu.Unlock()
			},
		},
		fastTestOptions(),
	)
	defer func() { _ = uploader.Close() }()

	if err := uploader.EnqueueUploads([]string{"over-limit.bin"}); err != nil {
		t.Fatalf("EnqueueUploads: %v", err)
	}

	waitForCondition(t, 3*time.Second, "OnRiskBlocked circuit breaker fired", func() bool {
		riskMu.Lock()
		defer riskMu.Unlock()
		return riskCalled
	})

	riskMu.Lock()
	gotErr := blockedErr
	gotCfg := blockedCfg
	riskMu.Unlock()

	if len(gotErr.Reasons) == 0 {
		t.Fatalf("expected non-empty QuotaExceededError reasons")
	}
	if gotCfg.AutoUpload {
		t.Fatalf("expected callback config AutoUpload=false after circuit breaker")
	}

	persistedCfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("reload config from disk: %v", err)
	}
	if persistedCfg.AutoUpload {
		t.Fatalf("expected persisted config AutoUpload=false on disk")
	}

	if got := fakeS3.uploadCountForKey("sync-relay/files/over-limit.bin"); got != 0 {
		t.Fatalf("expected zero uploaded bytes for over-limit.bin, got %d upload calls", got)
	}
	if fakeS3.hasObject("sync-relay/files/over-limit.bin") {
		t.Fatalf("over-limit.bin must not exist on R2")
	}
	if prog := uploader.CurrentProgress(); prog.Phase != PhaseError || prog.Active {
		t.Fatalf("expected PhaseError and Active=false after risk block, got %+v", prog)
	}
}

func TestMultiFileSettlingWatcher(t *testing.T) {
	baseDir := t.TempDir()
	upDir := filepath.Join(baseDir, "up")
	downDir := filepath.Join(baseDir, "down")
	if err := os.MkdirAll(upDir, 0o755); err != nil {
		t.Fatalf("mkdir upDir: %v", err)
	}
	if err := os.MkdirAll(downDir, 0o755); err != nil {
		t.Fatalf("mkdir downDir: %v", err)
	}

	upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
	if err != nil {
		t.Fatalf("new upStore: %v", err)
	}
	downStore, err := state.NewStore(filepath.Join(baseDir, "down-state.json"))
	if err != nil {
		t.Fatalf("new downStore: %v", err)
	}

	// Pre-create fileC.bin as already synced before starting watcher.
	cPath := filepath.Join(upDir, "fileC.bin")
	if err := os.WriteFile(cPath, []byte("initial-synced-c"), 0o644); err != nil {
		t.Fatalf("write fileC.bin: %v", err)
	}
	cInfo, err := os.Stat(cPath)
	if err != nil {
		t.Fatalf("stat fileC.bin: %v", err)
	}
	if err := upStore.UpsertFile(upDir, state.FileRecord{
		RelPath:     "fileC.bin",
		Status:      state.StatusSynced,
		SyncedSize:  cInfo.Size(),
		SyncedMtime: cInfo.ModTime().Unix(),
		SHA256:      "deadbeef",
		RemoteKey:   "sync-relay/files/fileC.bin",
	}); err != nil {
		t.Fatalf("seed fileC synced: %v", err)
	}

	fakeS3 := newTestFakeS3()
	factory := func(config.Config) (r2.RawS3API, error) { return fakeS3, nil }

	uploader := NewEngineWithOptions(
		filepath.Join(baseDir, "up-cfg.json"),
		makeTestConfig(config.RoleUploader, upDir, true, false),
		upStore,
		factory,
		nil,
		EngineCallbacks{},
		fastTestOptions(),
	)
	defer func() { _ = uploader.Close() }()

	downloader := NewEngineWithOptions(
		filepath.Join(baseDir, "down-cfg.json"),
		makeTestConfig(config.RoleDownloader, downDir, false, false),
		downStore,
		factory,
		nil,
		EngineCallbacks{},
		fastTestOptions(),
	)
	defer func() { _ = downloader.Close() }()

	// Give fsnotify watcher a brief moment to attach before writing new files.
	time.Sleep(25 * time.Millisecond)

	// Modify already-synced fileC.bin: must NEVER auto-enqueue.
	if err := os.WriteFile(cPath, []byte("modified-synced-c-should-not-auto-upload"), 0o644); err != nil {
		t.Fatalf("modify fileC.bin: %v", err)
	}

	// File A finishes writing immediately.
	wantA := []byte("complete-file-A-payload")
	if err := os.WriteFile(filepath.Join(upDir, "fileA.bin"), wantA, 0o644); err != nil {
		t.Fatalf("write fileA.bin: %v", err)
	}

	// File B receives appended chunks over ~125ms (longer than 80ms SettleWindow).
	bPath := filepath.Join(upDir, "fileB.bin")
	bFile, err := os.OpenFile(bPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatalf("open fileB.bin: %v", err)
	}

	var wantBBuf bytes.Buffer
	writeDone := make(chan error, 1)
	go func() {
		defer func() { _ = bFile.Close() }()
		for i := 0; i < 6; i++ {
			chunk := []byte(fmt.Sprintf("chunk-%d-payload|", i))
			if _, werr := bFile.Write(chunk); werr != nil {
				writeDone <- werr
				return
			}
			_ = bFile.Sync()
			if i < 5 {
				time.Sleep(25 * time.Millisecond)
			}
		}
		writeDone <- nil
	}()
	for i := 0; i < 6; i++ {
		wantBBuf.WriteString(fmt.Sprintf("chunk-%d-payload|", i))
	}
	wantB := wantBBuf.Bytes()

	// While fileB is actively growing, ScanLocalFiles must observe fileB as Status="writing" (DefaultChecked=false).
	waitForCondition(t, 150*time.Millisecond, "fileB reported as writing while growing", func() bool {
		items, scanErr := uploader.ScanLocalFiles()
		if scanErr != nil {
			return false
		}
		bItem, ok := findItem(items, "fileB.bin")
		return ok && bItem.Status == "writing" && !bItem.DefaultChecked
	})

	// Before fileB finishes writing, fileB must NOT have been uploaded at all.
	if fakeS3.uploadCountForKey("sync-relay/files/fileB.bin") != 0 {
		t.Fatalf("fileB.bin was uploaded prematurely while still being written")
	}

	if werr := <-writeDone; werr != nil {
		t.Fatalf("background writer for fileB.bin failed: %v", werr)
	}

	// Wait for fileA.bin to auto-upload to fake R2, then pull & delete via downloader so relay advances to fileB.bin.
	waitForCondition(t, 3*time.Second, "fileA.bin auto-uploaded to R2", func() bool {
		return fakeS3.hasObject("sync-relay/files/fileA.bin")
	})
	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("TriggerDownloadCheck for fileA.bin: %v", err)
	}

	// Wait for fileB.bin to settle and auto-upload with full bytes.
	waitForCondition(t, 3*time.Second, "fileB.bin settled and auto-uploaded to R2", func() bool {
		return fakeS3.hasObject("sync-relay/files/fileB.bin")
	})
	gotR2B, ok := fakeS3.objectBytes("sync-relay/files/fileB.bin")
	if !ok {
		t.Fatalf("expected fileB.bin on fake R2")
	}
	if !bytes.Equal(gotR2B, wantB) {
		t.Fatalf("fileB.bin uploaded partial/corrupt bytes: got %q (%d B), want %q (%d B)", gotR2B, len(gotR2B), wantB, len(wantB))
	}
	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("TriggerDownloadCheck for fileB.bin: %v", err)
	}

	waitForCondition(t, 3*time.Second, "fileA and fileB both synced", func() bool {
		recA, okA := upStore.GetFile(upDir, "fileA.bin")
		recB, okB := upStore.GetFile(upDir, "fileB.bin")
		return okA && recA.Status == state.StatusSynced && okB && recB.Status == state.StatusSynced
	})

	// Modified synced fileC.bin must NEVER have been auto-uploaded.
	if got := fakeS3.uploadCountForKey("sync-relay/files/fileC.bin"); got != 0 {
		t.Fatalf("expected 0 auto-upload calls for already-synced fileC.bin, got %d", got)
	}
}

func TestAutoDownloadPollerAndDownloaderQuotaCircuitBreaker(t *testing.T) {
	baseDir := t.TempDir()
	downDir := filepath.Join(baseDir, "down")
	if err := os.MkdirAll(downDir, 0o755); err != nil {
		t.Fatalf("mkdir downDir: %v", err)
	}

	downStore, err := state.NewStore(filepath.Join(baseDir, "down-state.json"))
	if err != nil {
		t.Fatalf("new downStore: %v", err)
	}

	fakeS3 := newTestFakeS3()
	wantPayload := []byte("auto-polled-download-payload")
	fakeS3.seedRelayFile("sync-relay/files/auto.bin", wantPayload, time.Now().Unix())

	cfgPath := filepath.Join(baseDir, "down-cfg.json")
	downCfg := makeTestConfig(config.RoleDownloader, downDir, false, true)
	if err := config.Save(cfgPath, downCfg); err != nil {
		t.Fatalf("save downCfg: %v", err)
	}

	var (
		riskMu     sync.Mutex
		riskFired  bool
		blockedCfg config.Config
	)

	// Exercise the exact required NewEngine constructor signature + SetOptions.
	downloader := NewEngine(
		cfgPath,
		downCfg,
		downStore,
		func(config.Config) (r2.RawS3API, error) { return fakeS3, nil },
		nil,
		EngineCallbacks{
			OnRiskBlocked: func(_ r2.QuotaExceededError, cfg config.Config) {
				riskMu.Lock()
				riskFired = true
				blockedCfg = cfg
				riskMu.Unlock()
			},
		},
	)
	defer func() { _ = downloader.Close() }()

	opts := fastTestOptions()
	opts.DownloadPollInterval = 35 * time.Millisecond
	downloader.SetOptions(opts)

	// Auto-download poller must pull, verify, and delete auto.bin without manual TriggerDownloadCheck.
	waitForCondition(t, 3*time.Second, "auto-poller downloaded and deleted auto.bin", func() bool {
		raw, readErr := os.ReadFile(filepath.Join(downDir, "auto.bin"))
		return readErr == nil && bytes.Equal(raw, wantPayload) && !fakeS3.hasObject("sync-relay/files/auto.bin")
	})

	// Push local monthly Class B ops to SafeClassBLimitOps so next poll trips downloader circuit breaker.
	utcMonth := time.Now().UTC().Format("2006-01")
	curOps := downStore.GetOps(utcMonth)
	if delta := r2.SafeClassBLimitOps - curOps.ClassBOps; delta > 0 {
		if _, err := downStore.AddOps(utcMonth, 0, delta); err != nil {
			t.Fatalf("AddOps: %v", err)
		}
	}

	waitForCondition(t, 3*time.Second, "downloader circuit breaker fired", func() bool {
		riskMu.Lock()
		defer riskMu.Unlock()
		return riskFired
	})

	riskMu.Lock()
	gotBlockedCfg := blockedCfg
	riskMu.Unlock()
	if gotBlockedCfg.AutoDownload {
		t.Fatalf("expected callback config AutoDownload=false")
	}

	persisted, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load persisted downCfg: %v", err)
	}
	if persisted.AutoDownload {
		t.Fatalf("expected persisted AutoDownload=false after downloader circuit breaker")
	}
}

func TestWatcherNewSubdirectoryCancelAndUntrackedRemoteWait(t *testing.T) {
	baseDir := t.TempDir()
	upDir := filepath.Join(baseDir, "up")
	if err := os.MkdirAll(upDir, 0o755); err != nil {
		t.Fatalf("mkdir upDir: %v", err)
	}

	upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
	if err != nil {
		t.Fatalf("new upStore: %v", err)
	}

	fakeS3 := newTestFakeS3()
	// Seed an untracked relay object (not in upStore) on R2 first.
	fakeS3.seedRelayFile("sync-relay/files/untracked.bin", []byte("in-flight-untracked"), time.Now().Unix())

	uploader := NewEngineWithOptions(
		filepath.Join(baseDir, "up-cfg.json"),
		makeTestConfig(config.RoleUploader, upDir, true, false),
		upStore,
		func(config.Config) (r2.RawS3API, error) { return fakeS3, nil },
		nil,
		EngineCallbacks{},
		fastTestOptions(),
	)
	defer func() { _ = uploader.Close() }()

	pendingObjs, snap, err := uploader.InspectRemotePending(context.Background())
	if err != nil {
		t.Fatalf("InspectRemotePending: %v", err)
	}
	if len(pendingObjs) != 1 || pendingObjs[0].RelPath != "untracked.bin" || snap.CheckedAt == 0 {
		t.Fatalf("unexpected pendingObjs=%+v snap=%+v", pendingObjs, snap)
	}

	time.Sleep(25 * time.Millisecond)

	// Create a brand new nested directory tree after watcher startup and write a file inside it.
	nestedDir := filepath.Join(upDir, "sub", "deep")
	if err := os.MkdirAll(nestedDir, 0o755); err != nil {
		t.Fatalf("mkdir nestedDir: %v", err)
	}
	nestedPayload := []byte("nested-auto-watched-payload")
	if err := os.WriteFile(filepath.Join(nestedDir, "clip.bin"), nestedPayload, 0o644); err != nil {
		t.Fatalf("write clip.bin: %v", err)
	}

	// Uploader must wait on untracked.bin before uploading sub/deep/clip.bin.
	waitForCondition(t, 3*time.Second, "uploader waiting on untracked.bin before uploading clip.bin", func() bool {
		prog := uploader.CurrentProgress()
		return prog.Phase == PhaseWaitingRemote && prog.CurrentFile == "untracked.bin"
	})
	if fakeS3.hasObject("sync-relay/files/sub/deep/clip.bin") {
		t.Fatalf("clip.bin must not upload while untracked.bin is still on R2")
	}

	// Remove untracked.bin from R2 -> uploader must detect 404 and upload sub/deep/clip.bin.
	_ = fakeS3.DeleteObject(context.Background(), "sync-relay/files/untracked.bin")

	waitForCondition(t, 3*time.Second, "sub/deep/clip.bin uploaded and waiting_remote", func() bool {
		prog := uploader.CurrentProgress()
		return fakeS3.hasObject("sync-relay/files/sub/deep/clip.bin") &&
			prog.Phase == PhaseWaitingRemote &&
			prog.CurrentFile == "sub/deep/clip.bin"
	})

	// Cancel active task while in PhaseWaitingRemote and immediately enqueue a fresh file on the very next line.
	if err := os.WriteFile(filepath.Join(upDir, "after-cancel.bin"), []byte("post-cancel"), 0o644); err != nil {
		t.Fatalf("write after-cancel.bin: %v", err)
	}
	_ = fakeS3.DeleteObject(context.Background(), "sync-relay/files/sub/deep/clip.bin")
	uploader.CancelActiveTask()
	if prog := uploader.CurrentProgress(); prog.Active || prog.Phase != PhaseIdle {
		t.Fatalf("expected immediate idle state after CancelActiveTask, got %+v", prog)
	}
	if err := uploader.EnqueueUploads([]string{"after-cancel.bin"}); err != nil {
		t.Fatalf("immediate EnqueueUploads after CancelActiveTask: %v", err)
	}
	waitForCondition(t, 3*time.Second, "after-cancel.bin uploaded after immediate re-enqueue", func() bool {
		return fakeS3.hasObject("sync-relay/files/after-cancel.bin")
	})
	uploader.CancelActiveTask()

	// UpdateConfig switching AutoUpload must persist and update GetConfig cleanly.
	updatedCfg := uploader.GetConfig()
	updatedCfg.AutoUpload = false
	if err := uploader.UpdateConfig(updatedCfg); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}
	if uploader.GetConfig().AutoUpload {
		t.Fatalf("expected GetConfig().AutoUpload == false")
	}
}

