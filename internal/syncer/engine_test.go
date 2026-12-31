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

	maxRelayBytes int64
	maxAllBytes   int64

	putSingleHook func(ctx context.Context, key string) error
	getRangeHook  func(ctx context.Context, key string) error
}

func (f *testFakeS3) recordStoredBytesLocked() {
	var relayBytes, allBytes int64
	for k, obj := range f.objects {
		sz := obj.size()
		allBytes += sz
		if strings.HasPrefix(k, "sync-relay/files/") {
			relayBytes += sz
		}
	}
	if relayBytes > f.maxRelayBytes {
		f.maxRelayBytes = relayBytes
	}
	if allBytes > f.maxAllBytes {
		f.maxAllBytes = allBytes
	}
}

func (f *testFakeS3) peakStoredBytes() (relayBytes, allBytes int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxRelayBytes, f.maxAllBytes
}

func populateFakeSegmentMeta(meta *r2.ObjectMeta, rawMeta map[string]string) {
	if logicalRel, segIdx, segTot, ok := r2.ParseSegmentRelPath(meta.RelPath); ok {
		meta.RelPath = logicalRel
		meta.SegmentIndex = segIdx
		meta.SegmentTotal = segTot
	}
	if len(rawMeta) == 0 {
		return
	}
	if v := strings.TrimSpace(rawMeta["seg-id"]); v != "" {
		meta.SegmentID = v
	}
	if parsed, err := strconv.Atoi(strings.TrimSpace(rawMeta["seg-index"])); err == nil && parsed > 0 {
		meta.SegmentIndex = parsed
	}
	if parsed, err := strconv.Atoi(strings.TrimSpace(rawMeta["seg-total"])); err == nil && parsed > 0 {
		meta.SegmentTotal = parsed
	}
	if parsed, err := strconv.ParseInt(strings.TrimSpace(rawMeta["seg-offset"]), 10, 64); err == nil && parsed >= 0 {
		meta.SegmentOffset = parsed
	}
	if parsed, err := strconv.ParseInt(strings.TrimSpace(rawMeta["total-size"]), 10, 64); err == nil && parsed >= 0 {
		meta.TotalSize = parsed
	}
	if v := strings.ToLower(strings.TrimSpace(rawMeta["total-sha256"])); v != "" {
		meta.TotalSHA256 = v
	}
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
	f.mu.Lock()
	hook := f.putSingleHook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, key); err != nil {
			return err
		}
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
	f.recordStoredBytesLocked()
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
	f.recordStoredBytesLocked()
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
	f.mu.Lock()
	hook := f.getRangeHook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, key); err != nil {
			return nil, err
		}
	}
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
	meta := r2.ObjectMeta{
		Key:          key,
		RelPath:      strings.TrimPrefix(key, "sync-relay/files/"),
		Size:         obj.size(),
		SHA256:       obj.metadata["sha256"],
		OrigMtime:    mtime,
		LastModified: obj.lastModified,
		ETag:         obj.etag,
	}
	populateFakeSegmentMeta(&meta, obj.metadata)
	return meta, true, nil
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
		meta := r2.ObjectMeta{
			Key:          k,
			RelPath:      rel,
			Size:         obj.size(),
			LastModified: obj.lastModified,
			ETag:         obj.etag,
		}
		populateFakeSegmentMeta(&meta, nil)
		out = append(out, meta)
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

func TestUntrackedLargeRelayObjectDrainsWithoutFalseStorageCircuitBreaker(t *testing.T) {
	baseDir := t.TempDir()
	upDir := filepath.Join(baseDir, "up")
	if err := os.MkdirAll(upDir, 0o755); err != nil {
		t.Fatalf("mkdir upDir: %v", err)
	}

	upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
	if err != nil {
		t.Fatalf("new upStore: %v", err)
	}

	// Seed a 6.00 GB untracked pending relay object under sync-relay/files/ plus 3.4999995 GB
	// non-relay storage = 9.4999995 GB currently in bucket. Adding a 1024 B queued file projects
	// > 9.50 GB UNTIL the 6.00 GB in-flight relay object is pulled and deleted by the downloader.
	fakeS3 := newTestFakeS3()
	fakeS3.seedVirtualObject("sync-relay/files/untracked-6gb.bin", 6_000_000_000)
	fakeS3.seedVirtualObject("other-data/archive.bin", 3_499_999_500)

	queuedPayload := bytes.Repeat([]byte("R"), 1024)
	if err := os.WriteFile(filepath.Join(upDir, "next-4gb-sim.bin"), queuedPayload, 0o644); err != nil {
		t.Fatalf("write next-4gb-sim.bin: %v", err)
	}

	cfgPath := filepath.Join(baseDir, "up-cfg.json")
	upCfg := makeTestConfig(config.RoleUploader, upDir, true, false)
	if err := config.Save(cfgPath, upCfg); err != nil {
		t.Fatalf("save upCfg: %v", err)
	}

	var (
		riskMu     sync.Mutex
		riskCalled bool
	)

	uploader := NewEngineWithOptions(
		cfgPath,
		upCfg,
		upStore,
		func(config.Config) (r2.RawS3API, error) { return fakeS3, nil },
		nil,
		EngineCallbacks{
			OnRiskBlocked: func(r2.QuotaExceededError, config.Config) {
				riskMu.Lock()
				riskCalled = true
				riskMu.Unlock()
			},
		},
		fastTestOptions(),
	)
	defer func() { _ = uploader.Close() }()

	if err := uploader.EnqueueUploads([]string{"next-4gb-sim.bin"}); err != nil {
		t.Fatalf("EnqueueUploads: %v", err)
	}

	// Uploader must enter PhaseWaitingRemote on untracked-6gb.bin rather than tripping the 9.5 GB breaker.
	waitForCondition(t, 3*time.Second, "uploader waiting on untracked-6gb.bin without tripping circuit breaker", func() bool {
		prog := uploader.CurrentProgress()
		return prog.Phase == PhaseWaitingRemote && prog.CurrentFile == "untracked-6gb.bin"
	})

	riskMu.Lock()
	calledBeforeDrain := riskCalled
	riskMu.Unlock()
	if calledBeforeDrain {
		t.Fatalf("circuit breaker must NOT fire due to an in-flight relay object awaiting remote deletion")
	}
	if !uploader.GetConfig().AutoUpload {
		t.Fatalf("AutoUpload must remain true while waiting for in-flight relay object deletion")
	}

	// Simulate downloader finishing download and deleting untracked-6gb.bin (freeing 6.00 GB).
	if err := fakeS3.DeleteObject(context.Background(), "sync-relay/files/untracked-6gb.bin"); err != nil {
		t.Fatalf("delete untracked-6gb.bin: %v", err)
	}

	// Uploader must detect 404, re-run PreFlightUpload (~3.50 GB + 1024 B <= 9.50 GB), and upload next-4gb-sim.bin.
	waitForCondition(t, 3*time.Second, "next-4gb-sim.bin uploaded after untracked relay object drained", func() bool {
		return fakeS3.hasObject("sync-relay/files/next-4gb-sim.bin")
	})

	gotBytes, ok := fakeS3.objectBytes("sync-relay/files/next-4gb-sim.bin")
	if !ok || !bytes.Equal(gotBytes, queuedPayload) {
		t.Fatalf("uploaded next-4gb-sim.bin payload mismatch")
	}
	riskMu.Lock()
	calledAfter := riskCalled
	riskMu.Unlock()
	if calledAfter || !uploader.GetConfig().AutoUpload {
		t.Fatalf("expected riskCalled=false and AutoUpload=true, got riskCalled=%v AutoUpload=%v", calledAfter, uploader.GetConfig().AutoUpload)
	}
}

func TestTerminalCallbacksImmediateReEnqueueAndFencedCircuitBreaker(t *testing.T) {
	t.Run("immediate_reenqueue_in_onprogress_on_upload_error_and_breaker", func(t *testing.T) {
		baseDir := t.TempDir()
		upDir := filepath.Join(baseDir, "up")
		if err := os.MkdirAll(upDir, 0o755); err != nil {
			t.Fatalf("mkdir upDir: %v", err)
		}
		for name, content := range map[string]string{
			"fail-once.bin":     "will-fail-first-put",
			"recover.bin":       "recovered-from-onprogress",
			"breaker.bin":       "trips-breaker",
			"after-breaker.bin": "recovered-from-onriskblocked",
		} {
			if err := os.WriteFile(filepath.Join(upDir, name), []byte(content), 0o644); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
		}

		upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
		if err != nil {
			t.Fatalf("new upStore: %v", err)
		}

		fakeS3 := newTestFakeS3()
		fakeS3.putSingleHook = func(_ context.Context, key string) error {
			if key == "sync-relay/files/fail-once.bin" {
				return fmt.Errorf("simulated transient put failure")
			}
			return nil
		}

		var (
			uploader       *Engine
			cbMu           sync.Mutex
			reEnqueueErr   error
			breakerReErr   error
			reEnqueuedOnce bool
		)

		uploader = NewEngineWithOptions(
			filepath.Join(baseDir, "up-cfg.json"),
			makeTestConfig(config.RoleUploader, upDir, false, false),
			upStore,
			func(config.Config) (r2.RawS3API, error) { return fakeS3, nil },
			nil,
			EngineCallbacks{
				OnProgress: func(p TaskProgress) {
					if !p.Active && p.Phase == PhaseError && p.CurrentFile == "fail-once.bin" {
						cbMu.Lock()
						already := reEnqueuedOnce
						reEnqueuedOnce = true
						cbMu.Unlock()
						if !already {
							err := uploader.EnqueueUploads([]string{"recover.bin"})
							cbMu.Lock()
							reEnqueueErr = err
							cbMu.Unlock()
						}
					}
				},
				OnRiskBlocked: func(r2.QuotaExceededError, config.Config) {
					_ = fakeS3.DeleteObject(context.Background(), "other/9_5gb.bin")
					err := uploader.EnqueueUploads([]string{"after-breaker.bin"})
					cbMu.Lock()
					breakerReErr = err
					cbMu.Unlock()
				},
			},
			fastTestOptions(),
		)
		defer func() { _ = uploader.Close() }()

		if err := uploader.EnqueueUploads([]string{"fail-once.bin"}); err != nil {
			t.Fatalf("EnqueueUploads(fail-once.bin): %v", err)
		}

		waitForCondition(t, 3*time.Second, "recover.bin uploaded from inside OnProgress(Active=false)", func() bool {
			return fakeS3.hasObject("sync-relay/files/recover.bin")
		})
		cbMu.Lock()
		gotReErr := reEnqueueErr
		cbMu.Unlock()
		if gotReErr != nil {
			t.Fatalf("EnqueueUploads inside OnProgress returned error: %v", gotReErr)
		}

		// Clear recover.bin so uploader finishes and returns to idle, then test immediate EnqueueUploads inside OnRiskBlocked.
		_ = fakeS3.DeleteObject(context.Background(), "sync-relay/files/recover.bin")
		waitForCondition(t, 3*time.Second, "recover.bin marked synced and uploader idle", func() bool {
			return !uploader.CurrentProgress().Active
		})

		fakeS3.seedVirtualObject("other/9_5gb.bin", 9_499_999_995)
		if err := uploader.EnqueueUploads([]string{"breaker.bin"}); err != nil {
			t.Fatalf("EnqueueUploads(breaker.bin): %v", err)
		}

		waitForCondition(t, 3*time.Second, "after-breaker.bin uploaded from inside OnRiskBlocked", func() bool {
			return fakeS3.hasObject("sync-relay/files/after-breaker.bin")
		})
		cbMu.Lock()
		gotBreakerReErr := breakerReErr
		cbMu.Unlock()
		if gotBreakerReErr != nil {
			t.Fatalf("EnqueueUploads inside OnRiskBlocked returned error: %v", gotBreakerReErr)
		}
	})

	t.Run("immediate_trigger_download_in_onprogress_on_download_completion", func(t *testing.T) {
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
		fakeS3.seedRelayFile("sync-relay/files/first.bin", []byte("first-dl"), time.Now().Unix())

		var (
			downloader  *Engine
			cbMu        sync.Mutex
			chainedOnce bool
			chainedErr  error
		)

		downloader = NewEngineWithOptions(
			filepath.Join(baseDir, "down-cfg.json"),
			makeTestConfig(config.RoleDownloader, downDir, false, false),
			downStore,
			func(config.Config) (r2.RawS3API, error) { return fakeS3, nil },
			nil,
			EngineCallbacks{
				OnProgress: func(p TaskProgress) {
					if !p.Active && p.Phase == PhaseCompleted && p.CurrentFile == "first.bin" {
						cbMu.Lock()
						already := chainedOnce
						chainedOnce = true
						cbMu.Unlock()
						if !already {
							fakeS3.seedRelayFile("sync-relay/files/second.bin", []byte("second-dl"), time.Now().Unix())
							err := downloader.TriggerDownloadCheck(context.Background())
							cbMu.Lock()
							chainedErr = err
							cbMu.Unlock()
						}
					}
				},
			},
			fastTestOptions(),
		)
		defer func() { _ = downloader.Close() }()

		if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
			t.Fatalf("initial TriggerDownloadCheck: %v", err)
		}

		cbMu.Lock()
		gotChainedErr := chainedErr
		cbMu.Unlock()
		if gotChainedErr != nil {
			t.Fatalf("synchronous TriggerDownloadCheck inside OnProgress(Active=false) failed: %v", gotChainedErr)
		}
		gotSecond, err := os.ReadFile(filepath.Join(downDir, "second.bin"))
		if err != nil || string(gotSecond) != "second-dl" {
			t.Fatalf("expected second.bin downloaded cleanly, err=%v got=%q", err, gotSecond)
		}
	})

	t.Run("superseded_task_circuit_breaker_is_fenced_after_bucket_switch", func(t *testing.T) {
		baseDir := t.TempDir()
		upDir := filepath.Join(baseDir, "up")
		if err := os.MkdirAll(upDir, 0o755); err != nil {
			t.Fatalf("mkdir upDir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(upDir, "stale.bin"), bytes.Repeat([]byte("A"), 256), 0o644); err != nil {
			t.Fatalf("write stale.bin: %v", err)
		}
		if err := os.WriteFile(filepath.Join(upDir, "fresh.bin"), []byte("clean-bucket-b-payload"), 0o644); err != nil {
			t.Fatalf("write fresh.bin: %v", err)
		}

		upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
		if err != nil {
			t.Fatalf("new upStore: %v", err)
		}

		bucketAS3 := newTestFakeS3()
		bucketAS3.seedVirtualObject("archive/huge.bin", 9_499_999_900)
		enteredLedgerCh := make(chan struct{})
		releaseBucketACh := make(chan struct{})
		var enterOnce sync.Once
		bucketAS3.getRangeHook = func(_ context.Context, key string) error {
			if strings.Contains(key, ".usage-") {
				enterOnce.Do(func() { close(enteredLedgerCh) })
				<-releaseBucketACh
				return r2.ErrObjectNotFound
			}
			return nil
		}

		bucketBS3 := newTestFakeS3()

		cfgPath := filepath.Join(baseDir, "cfg.json")
		cfgA := makeTestConfig(config.RoleUploader, upDir, true, false)
		cfgA.BucketName = "full-bucket-a"
		if err := config.Save(cfgPath, cfgA); err != nil {
			t.Fatalf("save cfgA: %v", err)
		}

		var (
			riskMu    sync.Mutex
			riskCount int
		)

		uploader := NewEngineWithOptions(
			cfgPath,
			cfgA,
			upStore,
			func(c config.Config) (r2.RawS3API, error) {
				if c.BucketName == "full-bucket-a" {
					return bucketAS3, nil
				}
				return bucketBS3, nil
			},
			nil,
			EngineCallbacks{
				OnRiskBlocked: func(r2.QuotaExceededError, config.Config) {
					riskMu.Lock()
					riskCount++
					riskMu.Unlock()
				},
			},
			fastTestOptions(),
		)
		defer func() { _ = uploader.Close() }()

		if err := uploader.EnqueueUploads([]string{"stale.bin"}); err != nil {
			t.Fatalf("EnqueueUploads(stale.bin): %v", err)
		}

		// Wait until Task 1 is at the final ledger read inside PreFlightUpload on full-bucket-a.
		<-enteredLedgerCh

		// Switch Engine to clean-bucket-b (superseding Task 1) and enqueue fresh.bin.
		cfgB := cfgA
		cfgB.BucketName = "clean-bucket-b"
		cfgB.AutoUpload = true
		if err := uploader.UpdateConfig(cfgB); err != nil {
			t.Fatalf("UpdateConfig(cfgB): %v", err)
		}
		if err := uploader.EnqueueUploads([]string{"fresh.bin"}); err != nil {
			t.Fatalf("EnqueueUploads(fresh.bin): %v", err)
		}

		// Release Task 1 so it returns *r2.QuotaExceededError into tripCircuitBreaker(taskID=1).
		close(releaseBucketACh)

		waitForCondition(t, 3*time.Second, "fresh.bin uploaded to clean-bucket-b", func() bool {
			return bucketBS3.hasObject("sync-relay/files/fresh.bin")
		})
		// Give stale goroutine time to exit completely.
		time.Sleep(50 * time.Millisecond)

		riskMu.Lock()
		gotRiskCount := riskCount
		riskMu.Unlock()
		if gotRiskCount != 0 {
			t.Fatalf("expected stale superseded task circuit breaker to be fenced (0 OnRiskBlocked calls), got %d", gotRiskCount)
		}
		if !uploader.GetConfig().AutoUpload || uploader.GetConfig().BucketName != "clean-bucket-b" {
			t.Fatalf("expected clean-bucket-b with AutoUpload=true preserved, got %+v", uploader.GetConfig())
		}
		persisted, err := config.Load(cfgPath)
		if err != nil {
			t.Fatalf("load persisted config: %v", err)
		}
		if !persisted.AutoUpload || persisted.BucketName != "clean-bucket-b" {
			t.Fatalf("stale task clobbered persisted config: %+v", persisted)
		}
	})
}

func makePatternBytes(size int) []byte {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte((i*31 + 17) % 251)
	}
	return out
}

func TestEngineOversizedFileMultiSegmentEndToEndRelay(t *testing.T) {
	if !IsIgnoredFileName("big.bin.r2seg.000001_of_000003") {
		t.Fatalf("expected IsIgnoredFileName to ignore segment temp suffix")
	}

	baseDir := t.TempDir()
	upDir := filepath.Join(baseDir, "up")
	downDir := filepath.Join(baseDir, "down")
	if err := os.MkdirAll(upDir, 0o755); err != nil {
		t.Fatalf("mkdir upDir: %v", err)
	}
	if err := os.MkdirAll(downDir, 0o755); err != nil {
		t.Fatalf("mkdir downDir: %v", err)
	}

	// Local leftover segment artifact must be ignored by scanner.
	if err := os.WriteFile(filepath.Join(upDir, "leftover.bin.r2seg.000001_of_000002"), []byte("ignore"), 0o644); err != nil {
		t.Fatalf("write leftover segment: %v", err)
	}

	payload := makePatternBytes(6000)
	origPath := filepath.Join(upDir, "big.bin")
	if err := os.WriteFile(origPath, payload, 0o644); err != nil {
		t.Fatalf("write big.bin: %v", err)
	}
	wantSum := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(wantSum[:])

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

	upCfg := makeTestConfig(config.RoleUploader, upDir, false, false)
	upCfg.UploadConcurrency = 6
	downCfg := makeTestConfig(config.RoleDownloader, downDir, false, true)

	opts := fastTestOptions()
	opts.PartSize = 1024
	opts.SegmentSize = 2500
	opts.DownloadPollInterval = 25 * time.Millisecond

	var (
		progMu    sync.Mutex
		upProgs   []TaskProgress
		downProgs []TaskProgress
	)

	uploader := NewEngineWithOptions(
		filepath.Join(baseDir, "up-cfg.json"),
		upCfg,
		upStore,
		factory,
		nil,
		EngineCallbacks{
			OnProgress: func(p TaskProgress) {
				progMu.Lock()
				upProgs = append(upProgs, p)
				progMu.Unlock()
			},
		},
		opts,
	)
	defer func() { _ = uploader.Close() }()

	downloader := NewEngineWithOptions(
		filepath.Join(baseDir, "down-cfg.json"),
		downCfg,
		downStore,
		factory,
		nil,
		EngineCallbacks{
			OnProgress: func(p TaskProgress) {
				progMu.Lock()
				downProgs = append(downProgs, p)
				progMu.Unlock()
			},
		},
		opts,
	)
	defer func() { _ = downloader.Close() }()

	items, err := uploader.ScanLocalFiles()
	if err != nil {
		t.Fatalf("ScanLocalFiles: %v", err)
	}
	if len(items) != 1 || items[0].RelPath != "big.bin" {
		t.Fatalf("expected only big.bin in scan (ignoring .r2seg.), got %+v", items)
	}

	if err := uploader.EnqueueUploads([]string{"big.bin"}); err != nil {
		t.Fatalf("EnqueueUploads(big.bin): %v", err)
	}

	waitForCondition(t, 5*time.Second, "3-segment relay completed end-to-end", func() bool {
		rec, ok := upStore.GetFile(upDir, "big.bin")
		prog := uploader.CurrentProgress()
		return ok && rec.Status == state.StatusSynced && !prog.Active && prog.Phase == PhaseCompleted
	})
	if rec, ok := upStore.GetFile(upDir, "big.bin"); !ok || rec.SegmentIndex != 0 || rec.SegmentTotal != 0 || rec.SegmentBaseSize != 0 || rec.SessionID != "" {
		t.Fatalf("expected cleared segment fields on StatusSynced, got ok=%v rec=%+v", ok, rec)
	}

	// Verify peak R2 storage never exceeded 1 segment (2500 B + small ledger JSON).
	peakRelay, peakAll := fakeS3.peakStoredBytes()
	if peakRelay > 2500 {
		t.Fatalf("R2 relay bytes exceeded single segment cap 2500 B: peak=%d", peakRelay)
	}
	if peakAll > 2500+1024 {
		t.Fatalf("R2 total bytes exceeded single segment + ledger JSON: peak=%d", peakAll)
	}
	if keys := fakeS3.relayObjectKeys("sync-relay/files/"); len(keys) != 0 {
		t.Fatalf("expected all relay segments cleaned from R2, remaining: %v", keys)
	}

	// Verify each segment uploaded exactly once.
	for i := 1; i <= 3; i++ {
		key := "sync-relay/files/" + r2.FormatSegmentRelPath("big.bin", i, 3)
		if got := fakeS3.uploadCountForKey(key); got != 1 {
			t.Fatalf("expected segment %d uploaded once, got %d (%s)", i, got, key)
		}
	}

	// Verify assembled local file and single DownloadRecord.
	gotBytes, err := os.ReadFile(filepath.Join(downDir, "big.bin"))
	if err != nil {
		t.Fatalf("read downloaded big.bin: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatalf("downloaded big.bin mismatch: got %d B, want %d B", len(gotBytes), len(payload))
	}
	history := downStore.ListDownloadHistory(10)
	if len(history) != 1 {
		t.Fatalf("expected exactly 1 DownloadRecord for 3-segment file, got %d: %+v", len(history), history)
	}
	if history[0].RelPath != "big.bin" || history[0].Size != 6000 || history[0].SHA256 != wantSHA {
		t.Fatalf("unexpected DownloadRecord: %+v (want rel=big.bin size=6000 sha=%s)", history[0], wantSHA)
	}

	// Verify emitted TaskProgress snapshots report SegmentIndex 1..3, SegmentTotal==3, UploadThreads==6, BytesTotal==6000.
	progMu.Lock()
	capturedUp := append([]TaskProgress(nil), upProgs...)
	capturedDown := append([]TaskProgress(nil), downProgs...)
	progMu.Unlock()

	seenUpSegs := make(map[int]bool)
	for _, p := range capturedUp {
		if p.Phase == PhaseUploading || p.Phase == PhaseWaitingRemote {
			if p.SegmentTotal != 3 || p.UploadThreads != 6 || p.BytesTotal != 6000 {
				t.Fatalf("unexpected uploader TaskProgress during segmented relay: %+v", p)
			}
			seenUpSegs[p.SegmentIndex] = true
		}
	}
	for i := 1; i <= 3; i++ {
		if !seenUpSegs[i] {
			t.Fatalf("uploader TaskProgress never emitted SegmentIndex=%d (seen=%v)", i, seenUpSegs)
		}
	}

	seenDownSegs := make(map[int]bool)
	for _, p := range capturedDown {
		if p.Phase == PhaseDownloading || p.Phase == PhaseVerifyingCleaning {
			if p.SegmentTotal != 3 || p.BytesTotal != 6000 {
				t.Fatalf("unexpected downloader TaskProgress during segmented relay: %+v", p)
			}
			seenDownSegs[p.SegmentIndex] = true
		}
	}
	for i := 1; i <= 3; i++ {
		if !seenDownSegs[i] {
			t.Fatalf("downloader TaskProgress never emitted SegmentIndex=%d (seen=%v)", i, seenDownSegs)
		}
	}
}

func TestEngineMultiSegmentResumeAndSourceModifiedGuard(t *testing.T) {
	t.Run("crash_resume_from_waiting_remote_segment_1", func(t *testing.T) {
		baseDir := t.TempDir()
		upDir := filepath.Join(baseDir, "up")
		downDir := filepath.Join(baseDir, "down")
		if err := os.MkdirAll(upDir, 0o755); err != nil {
			t.Fatalf("mkdir upDir: %v", err)
		}
		if err := os.MkdirAll(downDir, 0o755); err != nil {
			t.Fatalf("mkdir downDir: %v", err)
		}

		payload := makePatternBytes(6000)
		if err := os.WriteFile(filepath.Join(upDir, "resume.bin"), payload, 0o644); err != nil {
			t.Fatalf("write resume.bin: %v", err)
		}

		upStorePath := filepath.Join(baseDir, "up-state.json")
		upStore1, err := state.NewStore(upStorePath)
		if err != nil {
			t.Fatalf("new upStore1: %v", err)
		}
		downStore, err := state.NewStore(filepath.Join(baseDir, "down-state.json"))
		if err != nil {
			t.Fatalf("new downStore: %v", err)
		}

		fakeS3 := newTestFakeS3()
		factory := func(config.Config) (r2.RawS3API, error) { return fakeS3, nil }

		opts := fastTestOptions()
		opts.PartSize = 1024
		opts.SegmentSize = 2500

		upCfg := makeTestConfig(config.RoleUploader, upDir, false, false)
		upCfg.UploadConcurrency = 4
		downCfg := makeTestConfig(config.RoleDownloader, downDir, false, false)

		seg1Key := "sync-relay/files/" + r2.FormatSegmentRelPath("resume.bin", 1, 3)
		seg2Key := "sync-relay/files/" + r2.FormatSegmentRelPath("resume.bin", 2, 3)
		seg3Key := "sync-relay/files/" + r2.FormatSegmentRelPath("resume.bin", 3, 3)

		uploader1 := NewEngineWithOptions(filepath.Join(baseDir, "up-cfg.json"), upCfg, upStore1, factory, nil, EngineCallbacks{}, opts)
		downloader := NewEngineWithOptions(filepath.Join(baseDir, "down-cfg.json"), downCfg, downStore, factory, nil, EngineCallbacks{}, opts)
		defer func() { _ = downloader.Close() }()

		if err := uploader1.EnqueueUploads([]string{"resume.bin"}); err != nil {
			t.Fatalf("EnqueueUploads(resume.bin): %v", err)
		}
		waitForCondition(t, 3*time.Second, "segment 1/3 uploaded and waiting_remote", func() bool {
			rec, ok := upStore1.GetFile(upDir, "resume.bin")
			return ok && rec.Status == state.StatusWaitingRemote && rec.SegmentIndex == 1 && rec.SegmentTotal == 3 && fakeS3.hasObject(seg1Key)
		})

		// Simulate crash/shutdown of uploader while segment 1/3 waits on R2.
		if err := uploader1.Close(); err != nil {
			t.Fatalf("close uploader1: %v", err)
		}

		// Downloader pulls and deletes segment 1/3 while uploader is offline.
		if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
			t.Fatalf("downloader pull segment 1: %v", err)
		}
		if fakeS3.hasObject(seg1Key) {
			t.Fatalf("expected segment 1 deleted from R2")
		}

		// Reload state store from disk and start a brand-new uploader Engine.
		upStore2, err := state.NewStore(upStorePath)
		if err != nil {
			t.Fatalf("reload upStore2: %v", err)
		}
		uploader2 := NewEngineWithOptions(filepath.Join(baseDir, "up-cfg.json"), upCfg, upStore2, factory, nil, EngineCallbacks{}, opts)
		defer func() { _ = uploader2.Close() }()

		// Uploader 2 must detect segment 1/3 disappeared, NOT mark synced, and upload segment 2/3.
		waitForCondition(t, 3*time.Second, "uploader2 resumed and uploaded segment 2/3", func() bool {
			rec, ok := upStore2.GetFile(upDir, "resume.bin")
			return ok && rec.Status == state.StatusWaitingRemote && rec.SegmentIndex == 2 && rec.SegmentTotal == 3 && fakeS3.hasObject(seg2Key)
		})
		if got := fakeS3.uploadCountForKey(seg1Key); got != 1 {
			t.Fatalf("segment 1 must not be re-uploaded on resume, got %d uploads", got)
		}

		// Downloader pulls segment 2/3.
		if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
			t.Fatalf("downloader pull segment 2: %v", err)
		}

		// Uploader 2 uploads segment 3/3.
		waitForCondition(t, 3*time.Second, "uploader2 uploaded segment 3/3", func() bool {
			rec, ok := upStore2.GetFile(upDir, "resume.bin")
			return ok && rec.Status == state.StatusWaitingRemote && rec.SegmentIndex == 3 && rec.SegmentTotal == 3 && fakeS3.hasObject(seg3Key)
		})

		// Downloader pulls segment 3/3 and finalizes file.
		if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
			t.Fatalf("downloader pull segment 3: %v", err)
		}

		waitForCondition(t, 3*time.Second, "resume.bin finalized and marked synced", func() bool {
			rec, ok := upStore2.GetFile(upDir, "resume.bin")
			return ok && rec.Status == state.StatusSynced && !uploader2.CurrentProgress().Active
		})

		gotBytes, err := os.ReadFile(filepath.Join(downDir, "resume.bin"))
		if err != nil || !bytes.Equal(gotBytes, payload) {
			t.Fatalf("resumed download payload mismatch: err=%v len=%d", err, len(gotBytes))
		}
		if history := downStore.ListDownloadHistory(10); len(history) != 1 || history[0].Size != 6000 {
			t.Fatalf("expected 1 DownloadRecord(size=6000), got %+v", history)
		}
	})

	t.Run("source_modified_mid_relay_aborts_before_segment_2", func(t *testing.T) {
		baseDir := t.TempDir()
		upDir := filepath.Join(baseDir, "up")
		if err := os.MkdirAll(upDir, 0o755); err != nil {
			t.Fatalf("mkdir upDir: %v", err)
		}

		origPath := filepath.Join(upDir, "mutating.bin")
		if err := os.WriteFile(origPath, makePatternBytes(6000), 0o644); err != nil {
			t.Fatalf("write mutating.bin: %v", err)
		}

		upStore, err := state.NewStore(filepath.Join(baseDir, "up-state.json"))
		if err != nil {
			t.Fatalf("new upStore: %v", err)
		}

		fakeS3 := newTestFakeS3()
		opts := fastTestOptions()
		opts.PartSize = 1024
		opts.SegmentSize = 2500

		seg1Key := "sync-relay/files/" + r2.FormatSegmentRelPath("mutating.bin", 1, 3)
		seg2Key := "sync-relay/files/" + r2.FormatSegmentRelPath("mutating.bin", 2, 3)

		uploader := NewEngineWithOptions(
			filepath.Join(baseDir, "up-cfg.json"),
			makeTestConfig(config.RoleUploader, upDir, false, false),
			upStore,
			func(config.Config) (r2.RawS3API, error) { return fakeS3, nil },
			nil,
			EngineCallbacks{},
			opts,
		)
		defer func() { _ = uploader.Close() }()

		if err := uploader.EnqueueUploads([]string{"mutating.bin"}); err != nil {
			t.Fatalf("EnqueueUploads(mutating.bin): %v", err)
		}

		waitForCondition(t, 3*time.Second, "segment 1/3 uploaded and waiting_remote", func() bool {
			return uploader.CurrentProgress().Phase == PhaseWaitingRemote && fakeS3.hasObject(seg1Key)
		})

		// Mutate local source file before segment 2/3 begins.
		if err := os.WriteFile(origPath, makePatternBytes(6010), 0o644); err != nil {
			t.Fatalf("modify mutating.bin: %v", err)
		}

		// Simulate downloader deleting segment 1/3 so uploader attempts to advance to segment 2/3.
		if err := fakeS3.DeleteObject(context.Background(), seg1Key); err != nil {
			t.Fatalf("delete seg1: %v", err)
		}

		waitForCondition(t, 3*time.Second, "uploader transitions to PhaseError on source modification", func() bool {
			prog := uploader.CurrentProgress()
			return !prog.Active && prog.Phase == PhaseError && prog.LastError != ""
		})

		if got := fakeS3.uploadCountForKey(seg2Key); got != 0 {
			t.Fatalf("expected 0 uploads for segment 2/3 after source modification, got %d", got)
		}
		rec, ok := upStore.GetFile(upDir, "mutating.bin")
		if !ok || rec.Status != state.StatusFailed {
			t.Fatalf("expected mutating.bin transitioned to StatusFailed after mid-relay modification, got ok=%v rec=%+v", ok, rec)
		}
		if rec.RemoteKey != "" || rec.SegmentIndex != 0 || rec.SegmentTotal != 0 || rec.SegmentBaseSize != 0 || rec.SessionID != "" {
			t.Fatalf("expected segment metadata cleared on StatusFailed, got %+v", rec)
		}

		// ListWaitingRemote must not include it, ScanLocalFiles must treat it as selectable pending,
		// watcher must NOT auto-loop re-upload, and manual EnqueueUploads must succeed from segment 1.
		if waiting := upStore.ListWaitingRemote(upDir); len(waiting) != 0 {
			t.Fatalf("expected 0 waiting_remote records after StatusFailed, got %+v", waiting)
		}
		items, err := uploader.ScanLocalFiles()
		if err != nil {
			t.Fatalf("ScanLocalFiles: %v", err)
		}
		if len(items) != 1 || items[0].RelPath != "mutating.bin" || items[0].Status != FileStatusPending {
			t.Fatalf("expected mutating.bin shown as selectable pending, got %+v", items)
		}

		uploader.onWatcherSettled([]string{"mutating.bin"})
		time.Sleep(50 * time.Millisecond)
		if got := fakeS3.uploadCountForKey(seg1Key); got != 1 {
			t.Fatalf("watcher must not auto-upload StatusFailed file, seg1 uploads=%d", got)
		}

		// Mutated file is 6010 B -> still 3 segments at SegmentSize=2500.
		if err := uploader.EnqueueUploads([]string{"mutating.bin"}); err != nil {
			t.Fatalf("manual EnqueueUploads after StatusFailed failed: %v", err)
		}
		waitForCondition(t, 3*time.Second, "manual re-enqueue uploaded fresh segment 1/3", func() bool {
			return fakeS3.uploadCountForKey(seg1Key) == 2 && fakeS3.hasObject(seg1Key)
		})
	})
}

func TestDownloaderIntermediateSegmentProgressReportsPartialBytes(t *testing.T) {
	baseDir := t.TempDir()
	downDir := filepath.Join(baseDir, "down")
	if err := os.MkdirAll(downDir, 0o755); err != nil {
		t.Fatalf("mkdir downDir: %v", err)
	}
	downStore, err := state.NewStore(filepath.Join(baseDir, "down-state.json"))
	if err != nil {
		t.Fatalf("new downStore: %v", err)
	}

	fullPayload := makePatternBytes(6000)
	fullSum := sha256.Sum256(fullPayload)
	seg1 := fullPayload[:2500]
	seg1Sum := sha256.Sum256(seg1)
	seg1Key := "sync-relay/files/" + r2.FormatSegmentRelPath("partial.bin", 1, 3)

	fakeS3 := newTestFakeS3()
	_ = fakeS3.PutSingle(context.Background(), seg1Key, bytes.NewReader(seg1), int64(len(seg1)), map[string]string{
		"sha256":       hex.EncodeToString(seg1Sum[:]),
		"size":         "2500",
		"mtime":        strconv.FormatInt(time.Now().Unix(), 10),
		"seg-id":       "sess-partial-1",
		"seg-index":    "1",
		"seg-total":    "3",
		"seg-offset":   "0",
		"total-size":   "6000",
		"total-sha256": hex.EncodeToString(fullSum[:]),
	})

	opts := fastTestOptions()
	opts.PartSize = 1024
	opts.SegmentSize = 2500

	var (
		mu       sync.Mutex
		lastProg TaskProgress
	)
	downloader := NewEngineWithOptions(
		filepath.Join(baseDir, "down-cfg.json"),
		makeTestConfig(config.RoleDownloader, downDir, false, false),
		downStore,
		func(config.Config) (r2.RawS3API, error) { return fakeS3, nil },
		nil,
		EngineCallbacks{
			OnProgress: func(p TaskProgress) {
				mu.Lock()
				lastProg = p
				mu.Unlock()
			},
		},
		opts,
	)
	defer func() { _ = downloader.Close() }()

	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("TriggerDownloadCheck: %v", err)
	}

	mu.Lock()
	got := lastProg
	mu.Unlock()
	if got.Active || got.Phase != PhaseCompleted {
		t.Fatalf("expected completed non-active progress, got %+v", got)
	}
	if got.BytesDone != 2500 || got.BytesTotal != 6000 {
		t.Fatalf("expected partial progress 2500/6000, got %d/%d", got.BytesDone, got.BytesTotal)
	}
	if got.SegmentIndex != 1 || got.SegmentTotal != 3 {
		t.Fatalf("expected SegmentIndex=1 SegmentTotal=3, got %d/%d", got.SegmentIndex, got.SegmentTotal)
	}
	if !strings.Contains(got.Message, "分段 1/3") || !strings.Contains(got.Message, "等待后续分段上传") {
		t.Fatalf("unexpected intermediate segment completion message: %q", got.Message)
	}
}

type recordedRangeCall struct {
	offset int64
	length int64
}

type customPartSpyS3 struct {
	*testFakeS3

	mu             sync.Mutex
	uploadPartLens map[string]map[int32]int64
	getRanges      map[string][]recordedRangeCall
	rangeHook      func(ctx context.Context, key string, offset, length int64) error
}

func newCustomPartSpyS3() *customPartSpyS3 {
	return &customPartSpyS3{
		testFakeS3:     newTestFakeS3(),
		uploadPartLens: make(map[string]map[int32]int64),
		getRanges:      make(map[string][]recordedRangeCall),
	}
}

func (s *customPartSpyS3) UploadPart(ctx context.Context, key, uploadID string, partNumber int32, body io.Reader, size int64) (string, error) {
	etag, err := s.testFakeS3.UploadPart(ctx, key, uploadID, partNumber, body, size)
	if err == nil {
		s.mu.Lock()
		if s.uploadPartLens[key] == nil {
			s.uploadPartLens[key] = make(map[int32]int64)
		}
		s.uploadPartLens[key][partNumber] = size
		s.mu.Unlock()
	}
	return etag, err
}

func (s *customPartSpyS3) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	if strings.HasPrefix(key, "sync-relay/files/") {
		s.getRanges[key] = append(s.getRanges[key], recordedRangeCall{offset: offset, length: length})
	}
	hook := s.rangeHook
	s.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, key, offset, length); err != nil {
			return nil, err
		}
	}
	return s.testFakeS3.GetRange(ctx, key, offset, length)
}

func (s *customPartSpyS3) partSizesForKey(key string) map[int32]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[int32]int64, len(s.uploadPartLens[key]))
	for k, v := range s.uploadPartLens[key] {
		out[k] = v
	}
	return out
}

func (s *customPartSpyS3) resetRecordedRanges(key string) {
	s.mu.Lock()
	delete(s.getRanges, key)
	s.mu.Unlock()
}

func (s *customPartSpyS3) recordedRangesForKey(key string) []recordedRangeCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedRangeCall(nil), s.getRanges[key]...)
}

func (s *customPartSpyS3) setRangeHook(fn func(ctx context.Context, key string, offset, length int64) error) {
	s.mu.Lock()
	s.rangeHook = fn
	s.mu.Unlock()
}

func TestEngineCustomPartSizeUploadDownloadAndResumeAfterChange(t *testing.T) {
	const miB = int64(1024 * 1024)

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

	spyS3 := newCustomPartSpyS3()
	factory := func(config.Config) (r2.RawS3API, error) { return spyS3, nil }

	payload12MiB := makePatternBytes(int(12 * miB))
	sum12MiB := sha256.Sum256(payload12MiB)
	wantSHA := hex.EncodeToString(sum12MiB[:])

	if err := os.WriteFile(filepath.Join(upDir, "custom12m.bin"), payload12MiB, 0o644); err != nil {
		t.Fatalf("write custom12m.bin: %v", err)
	}

	// Leave EngineOptions.PartSize == 0 so cfg.PartSizeMB drives chunking.
	opts := EngineOptions{
		SettleWindow:             80 * time.Millisecond,
		InitialHeadPollInterval:  30 * time.Millisecond,
		ExtendedHeadPollInterval: 90 * time.Millisecond,
		HeadPollBackoffAfter:     5 * time.Second,
	}

	upCfg := makeTestConfig(config.RoleUploader, upDir, false, false)
	upCfg.PartSizeMB = 5
	upCfg.UploadConcurrency = 2

	uploader := NewEngineWithOptions(
		filepath.Join(baseDir, "up-cfg.json"),
		upCfg,
		upStore,
		factory,
		nil,
		EngineCallbacks{},
		opts,
	)
	defer func() { _ = uploader.Close() }()

	remoteKey1 := "sync-relay/files/custom12m.bin"
	if err := uploader.EnqueueUploads([]string{"custom12m.bin"}); err != nil {
		t.Fatalf("EnqueueUploads(custom12m.bin): %v", err)
	}

	waitForCondition(t, 5*time.Second, "custom12m.bin uploaded and waiting_remote", func() bool {
		return spyS3.hasObject(remoteKey1) && uploader.CurrentProgress().Phase == PhaseWaitingRemote
	})

	spyS3.testFakeS3.mu.Lock()
	putSingleCount := spyS3.putByKey[remoteKey1]
	createMPCount := spyS3.createMultipartByKey[remoteKey1]
	spyS3.testFakeS3.mu.Unlock()

	if putSingleCount != 0 {
		t.Fatalf("expected 0 PutSingle calls for 12 MiB file with PartSizeMB=5, got %d", putSingleCount)
	}
	if createMPCount != 1 {
		t.Fatalf("expected 1 CreateMultipart call for 12 MiB file with PartSizeMB=5, got %d", createMPCount)
	}
	parts := spyS3.partSizesForKey(remoteKey1)
	if len(parts) != 3 || parts[1] != 5*miB || parts[2] != 5*miB || parts[3] != 2*miB {
		t.Fatalf("expected 3 UploadPart calls [5 MiB, 5 MiB, 2 MiB], got %+v", parts)
	}

	// Start downloader with PartSizeMB=5 and inject an error on the 2nd GetRange (offset == 5 MiB).
	downCfg := makeTestConfig(config.RoleDownloader, downDir, false, false)
	downCfg.PartSizeMB = 5

	downloader := NewEngineWithOptions(
		filepath.Join(baseDir, "down-cfg.json"),
		downCfg,
		downStore,
		factory,
		nil,
		EngineCallbacks{},
		opts,
	)
	defer func() { _ = downloader.Close() }()

	spyS3.setRangeHook(func(_ context.Context, key string, offset, _ int64) error {
		if key == remoteKey1 && offset == 5*miB {
			return fmt.Errorf("injected range failure at 5 MiB")
		}
		return nil
	})

	if err := downloader.TriggerDownloadCheck(context.Background()); err == nil {
		t.Fatalf("expected TriggerDownloadCheck to fail on injected 2nd GetRange error")
	}

	partFile1 := filepath.Join(downDir, "custom12m.bin.r2sync.part")
	partStat1, err := os.Stat(partFile1)
	if err != nil {
		t.Fatalf("expected .r2sync.part to remain after interrupted download: %v", err)
	}
	if partStat1.Size() != 5*miB {
		t.Fatalf("expected 5 MiB in .r2sync.part after 2nd chunk failure, got %d B", partStat1.Size())
	}
	if !spyS3.hasObject(remoteKey1) {
		t.Fatalf("expected R2 object %q to remain after failed download", remoteKey1)
	}

	// Change PartSizeMB from 5 -> 8 on downloader; (5 MiB / 8 MiB) * 8 MiB == 0 re-aligns to offset 0.
	spyS3.setRangeHook(nil)
	spyS3.resetRecordedRanges(remoteKey1)

	downCfg.PartSizeMB = 8
	if err := downloader.UpdateConfig(downCfg); err != nil {
		t.Fatalf("downloader.UpdateConfig(PartSizeMB=8): %v", err)
	}

	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("TriggerDownloadCheck after PartSizeMB=5->8 change: %v", err)
	}

	resumedRanges1 := spyS3.recordedRangesForKey(remoteKey1)
	if len(resumedRanges1) != 2 ||
		resumedRanges1[0] != (recordedRangeCall{offset: 0, length: 8 * miB}) ||
		resumedRanges1[1] != (recordedRangeCall{offset: 8 * miB, length: 4 * miB}) {
		t.Fatalf("expected re-aligned 8 MiB GetRange calls [{0, 8 MiB}, {8 MiB, 4 MiB}], got %+v", resumedRanges1)
	}

	gotBytes1, err := os.ReadFile(filepath.Join(downDir, "custom12m.bin"))
	if err != nil {
		t.Fatalf("read downloaded custom12m.bin: %v", err)
	}
	if !bytes.Equal(gotBytes1, payload12MiB) {
		t.Fatalf("downloaded custom12m.bin content mismatch (len=%d, want %d)", len(gotBytes1), len(payload12MiB))
	}
	if spyS3.hasObject(remoteKey1) {
		t.Fatalf("expected R2 object %q deleted after verified download", remoteKey1)
	}

	waitForCondition(t, 3*time.Second, "uploader marks custom12m.bin synced", func() bool {
		rec, ok := upStore.GetFile(upDir, "custom12m.bin")
		return ok && rec.Status == state.StatusSynced && !uploader.CurrentProgress().Active
	})

	// Also verify shrinking PartSizeMB (7 MiB -> 5 MiB) mid-download truncates tail cleanly to 5 MiB boundary.
	remoteKey2 := "sync-relay/files/shrink12m.bin"
	spyS3.seedRelayFile(remoteKey2, payload12MiB, time.Now().Unix())

	downCfg.PartSizeMB = 7
	if err := downloader.UpdateConfig(downCfg); err != nil {
		t.Fatalf("downloader.UpdateConfig(PartSizeMB=7): %v", err)
	}
	spyS3.setRangeHook(func(_ context.Context, key string, offset, _ int64) error {
		if key == remoteKey2 && offset == 7*miB {
			return fmt.Errorf("injected range failure at 7 MiB")
		}
		return nil
	})
	if err := downloader.TriggerDownloadCheck(context.Background()); err == nil {
		t.Fatalf("expected TriggerDownloadCheck to fail on injected 7 MiB GetRange error")
	}

	partFile2 := filepath.Join(downDir, "shrink12m.bin.r2sync.part")
	partStat2, err := os.Stat(partFile2)
	if err != nil || partStat2.Size() != 7*miB {
		t.Fatalf("expected 7 MiB in shrink12m.bin.r2sync.part, got stat=%v err=%v", partStat2, err)
	}

	spyS3.setRangeHook(nil)
	spyS3.resetRecordedRanges(remoteKey2)
	downCfg.PartSizeMB = 5
	if err := downloader.UpdateConfig(downCfg); err != nil {
		t.Fatalf("downloader.UpdateConfig(PartSizeMB=5): %v", err)
	}
	if err := downloader.TriggerDownloadCheck(context.Background()); err != nil {
		t.Fatalf("TriggerDownloadCheck after PartSizeMB=7->5 change: %v", err)
	}

	resumedRanges2 := spyS3.recordedRangesForKey(remoteKey2)
	if len(resumedRanges2) != 2 ||
		resumedRanges2[0] != (recordedRangeCall{offset: 5 * miB, length: 5 * miB}) ||
		resumedRanges2[1] != (recordedRangeCall{offset: 10 * miB, length: 2 * miB}) {
		t.Fatalf("expected re-aligned 5 MiB GetRange calls [{5 MiB, 5 MiB}, {10 MiB, 2 MiB}], got %+v", resumedRanges2)
	}

	gotBytes2, err := os.ReadFile(filepath.Join(downDir, "shrink12m.bin"))
	if err != nil || !bytes.Equal(gotBytes2, payload12MiB) {
		t.Fatalf("downloaded shrink12m.bin mismatch: err=%v len=%d", err, len(gotBytes2))
	}
	if spyS3.hasObject(remoteKey2) {
		t.Fatalf("expected R2 object %q deleted after verified download", remoteKey2)
	}

	history := downStore.ListDownloadHistory(10)
	if len(history) != 2 || history[0].SHA256 != wantSHA || history[1].SHA256 != wantSHA {
		t.Fatalf("expected 2 verified download history records with sha256=%s, got %+v", wantSHA, history)
	}
}

