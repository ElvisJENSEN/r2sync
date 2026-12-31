package r2

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
)

type fakeStoredObject struct {
	data         []byte
	metadata     map[string]string
	etag         string
	lastModified time.Time
}

type fakeMultipartState struct {
	key       string
	uploadID  string
	metadata  map[string]string
	initiated time.Time
	parts     map[int32][]byte
	partETags map[int32]string
}

type rangeCall struct {
	key    string
	offset int64
	length int64
}

type fakeRawS3 struct {
	mu sync.Mutex

	objects    map[string]*fakeStoredObject
	multiparts map[string]*fakeMultipartState
	nextSeq    int

	putSingleCalls         int
	createMultipartCalls   int
	uploadPartCalls        int
	completeMultipartCalls int
	abortMultipartCalls    int
	deleteObjectCalls      int
	headObjectCalls        int
	listObjectsPages       int64
	listMultipartPages     int64
	getRangeCalls          []rangeCall

	uploadPartHook     func(key, uploadID string, partNumber int32, attempt int) error
	getRangeHook       func(key string, offset, length int64, callIndex int) error
	getRangeStreamHook func(key string, offset, length int64, callIndex int, slice []byte) (io.ReadCloser, error)
	partAttempts       map[int32]int
}

func newFakeRawS3() *fakeRawS3 {
	return &fakeRawS3{
		objects:        make(map[string]*fakeStoredObject),
		multiparts:     make(map[string]*fakeMultipartState),
		listObjectsPages:   1,
		listMultipartPages: 1,
		partAttempts:   make(map[int32]int),
	}
}

func cloneMetaMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[strings.ToLower(k)] = v
	}
	return out
}

func (f *fakeRawS3) PutSingle(ctx context.Context, key string, body io.Reader, size int64, metadata map[string]string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	if int64(len(data)) != size {
		return fmt.Errorf("PutSingle size mismatch: header=%d actual=%d", size, len(data))
	}

	sum := sha256.Sum256(data)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.putSingleCalls++
	f.objects[key] = &fakeStoredObject{
		data:         data,
		metadata:     cloneMetaMap(metadata),
		etag:         hex.EncodeToString(sum[:8]),
		lastModified: time.Now().UTC(),
	}
	return nil
}

func (f *fakeRawS3) CreateMultipart(ctx context.Context, key string, metadata map[string]string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createMultipartCalls++
	f.nextSeq++
	uploadID := fmt.Sprintf("mpu-%d", f.nextSeq)
	f.multiparts[uploadID] = &fakeMultipartState{
		key:       key,
		uploadID:  uploadID,
		metadata:  cloneMetaMap(metadata),
		initiated: time.Now().UTC(),
		parts:     make(map[int32][]byte),
		partETags: make(map[int32]string),
	}
	return uploadID, nil
}

func (f *fakeRawS3) UploadPart(ctx context.Context, key, uploadID string, partNumber int32, body io.Reader, size int64) (string, error) {
	f.mu.Lock()
	f.uploadPartCalls++
	f.partAttempts[partNumber]++
	attempt := f.partAttempts[partNumber]
	hook := f.uploadPartHook
	f.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return "", err
	}

	// Read some bytes before checking hook to exercise partial-read rollback on retry.
	buf := make([]byte, 0, size)
	tmp := make([]byte, 256)
	hookChecked := false
	for {
		if !hookChecked && len(buf) > 0 && hook != nil {
			hookChecked = true
			if err := hook(key, uploadID, partNumber, attempt); err != nil {
				return "", err
			}
		}
		n, rerr := body.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return "", rerr
		}
	}
	if !hookChecked && hook != nil {
		if err := hook(key, uploadID, partNumber, attempt); err != nil {
			return "", err
		}
	}
	if int64(len(buf)) != size {
		return "", fmt.Errorf("UploadPart size mismatch: expected=%d got=%d", size, len(buf))
	}

	sum := sha256.Sum256(buf)
	etag := fmt.Sprintf("etag-part-%d-%s", partNumber, hex.EncodeToString(sum[:4]))

	f.mu.Lock()
	defer f.mu.Unlock()
	mpu, ok := f.multiparts[uploadID]
	if !ok || mpu.key != key {
		return "", errors.New("NoSuchUpload")
	}
	mpu.parts[partNumber] = buf
	mpu.partETags[partNumber] = etag
	return etag, nil
}

func (f *fakeRawS3) CompleteMultipart(ctx context.Context, key, uploadID string, parts []CompletedPart) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completeMultipartCalls++

	mpu, ok := f.multiparts[uploadID]
	if !ok || mpu.key != key {
		return errors.New("NoSuchUpload")
	}
	if len(parts) == 0 {
		return errors.New("CompleteMultipart called with zero parts")
	}

	var combined bytes.Buffer
	var prev int32
	for _, p := range parts {
		if p.PartNumber <= prev {
			return fmt.Errorf("parts not strictly ascending: %d after %d", p.PartNumber, prev)
		}
		prev = p.PartNumber
		data, exists := mpu.parts[p.PartNumber]
		if !exists || mpu.partETags[p.PartNumber] != p.ETag {
			return fmt.Errorf("invalid part %d or etag %q", p.PartNumber, p.ETag)
		}
		combined.Write(data)
	}

	raw := combined.Bytes()
	sum := sha256.Sum256(raw)
	f.objects[key] = &fakeStoredObject{
		data:         append([]byte(nil), raw...),
		metadata:     cloneMetaMap(mpu.metadata),
		etag:         fmt.Sprintf("%s-%d", hex.EncodeToString(sum[:8]), len(parts)),
		lastModified: time.Now().UTC(),
	}
	delete(f.multiparts, uploadID)
	return nil
}

func (f *fakeRawS3) AbortMultipart(ctx context.Context, key, uploadID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.abortMultipartCalls++
	delete(f.multiparts, uploadID)
	return nil
}

func (f *fakeRawS3) ListMultipartOlderThan(ctx context.Context, prefix string, cutoff time.Time) ([]MultipartUploadInfo, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []MultipartUploadInfo
	for _, mpu := range f.multiparts {
		if prefix != "" && !strings.HasPrefix(mpu.key, prefix) {
			continue
		}
		if !mpu.initiated.After(cutoff) {
			out = append(out, MultipartUploadInfo{
				Key:       mpu.key,
				UploadID:  mpu.uploadID,
				Initiated: mpu.initiated,
			})
		}
	}
	return out, f.listMultipartPages, nil
}

func (f *fakeRawS3) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.getRangeCalls = append(f.getRangeCalls, rangeCall{key: key, offset: offset, length: length})
	callIdx := len(f.getRangeCalls)
	hook := f.getRangeHook
	streamHook := f.getRangeStreamHook
	obj, exists := f.objects[key]
	f.mu.Unlock()

	if hook != nil {
		if err := hook(key, offset, length, callIdx); err != nil {
			return nil, err
		}
	}
	if !exists {
		return nil, fmt.Errorf("%s: %w", key, ErrObjectNotFound)
	}
	if offset < 0 {
		return nil, fmt.Errorf("negative offset %d", offset)
	}
	if length <= 0 {
		// Full object GET without Range header (critical for 0 B objects and ledger files).
		if offset != 0 {
			return nil, fmt.Errorf("full GET expects offset 0, got %d", offset)
		}
		slice := append([]byte(nil), obj.data...)
		if streamHook != nil {
			return streamHook(key, offset, length, callIdx, slice)
		}
		return io.NopCloser(bytes.NewReader(slice)), nil
	}
	if offset >= int64(len(obj.data)) {
		return nil, fmt.Errorf("InvalidRange: offset=%d len=%d", offset, len(obj.data))
	}
	end := offset + length
	if end > int64(len(obj.data)) {
		end = int64(len(obj.data))
	}
	slice := append([]byte(nil), obj.data[offset:end]...)
	if streamHook != nil {
		return streamHook(key, offset, length, callIdx, slice)
	}
	return io.NopCloser(bytes.NewReader(slice)), nil
}

func (f *fakeRawS3) HeadObject(ctx context.Context, key string) (ObjectMeta, bool, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.headObjectCalls++
	obj, exists := f.objects[key]
	if !exists {
		return ObjectMeta{}, false, nil
	}
	mtime, _ := strconv.ParseInt(obj.metadata["mtime"], 10, 64)
	meta := ObjectMeta{
		Key:          key,
		RelPath:      strings.TrimPrefix(key, "sync-relay/files/"),
		Size:         int64(len(obj.data)),
		SHA256:       strings.ToLower(strings.TrimSpace(obj.metadata["sha256"])),
		OrigMtime:    mtime,
		LastModified: obj.lastModified,
		ETag:         obj.etag,
	}
	if logicalRel, segIdx, segTot, ok := ParseSegmentRelPath(meta.RelPath); ok {
		meta.RelPath = logicalRel
		meta.SegmentIndex = segIdx
		meta.SegmentTotal = segTot
	}
	if v := strings.TrimSpace(obj.metadata["seg-id"]); v != "" {
		meta.SegmentID = v
	}
	if v, err := strconv.Atoi(strings.TrimSpace(obj.metadata["seg-index"])); err == nil && v > 0 {
		meta.SegmentIndex = v
	}
	if v, err := strconv.Atoi(strings.TrimSpace(obj.metadata["seg-total"])); err == nil && v > 0 {
		meta.SegmentTotal = v
	}
	if v, err := strconv.ParseInt(strings.TrimSpace(obj.metadata["seg-offset"]), 10, 64); err == nil && v >= 0 {
		meta.SegmentOffset = v
	}
	if v, err := strconv.ParseInt(strings.TrimSpace(obj.metadata["total-size"]), 10, 64); err == nil && v >= 0 {
		meta.TotalSize = v
	}
	if v := strings.ToLower(strings.TrimSpace(obj.metadata["total-sha256"])); v != "" {
		meta.TotalSHA256 = v
	}
	return meta, true, nil
}

func (f *fakeRawS3) ListObjects(ctx context.Context, prefix string) ([]ObjectMeta, int64, error) {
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
	out := make([]ObjectMeta, 0, len(keys))
	for _, k := range keys {
		obj := f.objects[k]
		rel := k
		if strings.HasPrefix(k, "sync-relay/files/") {
			rel = strings.TrimPrefix(k, "sync-relay/files/")
		} else if prefix != "" {
			rel = strings.TrimPrefix(k, prefix)
		}
		meta := ObjectMeta{
			Key:          k,
			RelPath:      rel,
			Size:         int64(len(obj.data)),
			LastModified: obj.lastModified,
			ETag:         obj.etag,
		}
		if logicalRel, segIdx, segTot, ok := ParseSegmentRelPath(meta.RelPath); ok {
			meta.RelPath = logicalRel
			meta.SegmentIndex = segIdx
			meta.SegmentTotal = segTot
		}
		out = append(out, meta)
	}
	return out, f.listObjectsPages, nil
}

func (f *fakeRawS3) DeleteObject(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteObjectCalls++
	delete(f.objects, key)
	return nil
}

func deterministicBytes(n int, seed byte) ([]byte, string) {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((i*31 + int(seed)) & 0xff)
	}
	sum := sha256.Sum256(b)
	return b, hex.EncodeToString(sum[:])
}

func TestComputeFileSHA256StreamingAndCancel(t *testing.T) {
	dir := t.TempDir()

	// 1. 0 B empty file
	emptyPath := filepath.Join(dir, "empty.bin")
	if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
		t.Fatalf("write empty file: %v", err)
	}
	var lastDone, lastTotal int64 = -1, -1
	gotHex, gotSize, err := ComputeFileSHA256(context.Background(), emptyPath, func(done, total int64) {
		lastDone, lastTotal = done, total
	})
	if err != nil {
		t.Fatalf("ComputeFileSHA256(0B) error: %v", err)
	}
	_, wantEmptyHex := deterministicBytes(0, 0)
	if gotHex != wantEmptyHex || gotSize != 0 {
		t.Fatalf("0B hash=(%s, %d), want (%s, 0)", gotHex, gotSize, wantEmptyHex)
	}
	if lastDone != 0 || lastTotal != 0 {
		t.Fatalf("0B progress=(%d, %d), want (0, 0)", lastDone, lastTotal)
	}

	// 2. Multi-chunk 2.5 MiB file
	payload, wantHex := deterministicBytes(2*1024*1024+512*1024, 7)
	bigPath := filepath.Join(dir, "big.bin")
	if err := os.WriteFile(bigPath, payload, 0o600); err != nil {
		t.Fatalf("write big file: %v", err)
	}
	var events int
	var prevDone int64
	gotHex, gotSize, err = ComputeFileSHA256(context.Background(), bigPath, func(done, total int64) {
		events++
		if done < prevDone || total != int64(len(payload)) {
			t.Errorf("non-monotonic progress: done=%d prev=%d total=%d", done, prevDone, total)
		}
		prevDone = done
	})
	if err != nil {
		t.Fatalf("ComputeFileSHA256(2.5MiB) error: %v", err)
	}
	if gotHex != wantHex || gotSize != int64(len(payload)) {
		t.Fatalf("hash=(%s, %d), want (%s, %d)", gotHex, gotSize, wantHex, len(payload))
	}
	if events < 2 || prevDone != int64(len(payload)) {
		t.Fatalf("expected multi-step progress ending at %d, got events=%d last=%d", len(payload), events, prevDone)
	}

	// 3. Context cancellation mid-stream
	ctx, cancel := context.WithCancel(context.Background())
	_, _, err = ComputeFileSHA256(ctx, bigPath, func(done, total int64) {
		cancel()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestUploadBoundarySizes(t *testing.T) {
	const testPartSize = 1024

	cases := []struct {
		name               string
		size               int
		wantPutSingle      int
		wantCreateMPU      int
		wantUploadParts    int
		wantCompleteMPU    int
		wantClassAOps      int64
	}{
		{
			name:          "0B_single_put",
			size:          0,
			wantPutSingle: 1,
			wantClassAOps: 1,
		},
		{
			name:          "1024B_exact_part_threshold_single_put",
			size:          1024,
			wantPutSingle: 1,
			wantClassAOps: 1,
		},
		{
			name:            "1025B_multipart_two_parts",
			size:            1025,
			wantCreateMPU:   1,
			wantUploadParts: 2,
			wantCompleteMPU: 1,
			wantClassAOps:   4,
		},
		{
			name:            "2048B_exact_multiple_no_extra_empty_part",
			size:            2048,
			wantCreateMPU:   1,
			wantUploadParts: 2,
			wantCompleteMPU: 1,
			wantClassAOps:   4,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			data, shaHex := deterministicBytes(tc.size, 19)
			localPath := filepath.Join(dir, "sample.bin")
			if err := os.WriteFile(localPath, data, 0o600); err != nil {
				t.Fatalf("write file: %v", err)
			}

			fake := newFakeRawS3()
			var classA, classB atomic.Int64
			tm := NewTransferManager(fake, testPartSize, func(a, b int64) {
				classA.Add(a)
				classB.Add(b)
			})

			const mtimeUnix int64 = 1766912000
			key := "sync-relay/files/sub/sample.bin"
			var maxProgress int64 = -1
			err := tm.UploadFile(context.Background(), localPath, key, shaHex, mtimeUnix, func(ev ProgressEvent) {
				if ev.BytesDone > maxProgress {
					maxProgress = ev.BytesDone
				}
			})
			if err != nil {
				t.Fatalf("UploadFile(%d B) failed: %v", tc.size, err)
			}

			if fake.putSingleCalls != tc.wantPutSingle {
				t.Fatalf("PutSingle calls=%d, want %d", fake.putSingleCalls, tc.wantPutSingle)
			}
			if fake.createMultipartCalls != tc.wantCreateMPU {
				t.Fatalf("CreateMultipart calls=%d, want %d", fake.createMultipartCalls, tc.wantCreateMPU)
			}
			if fake.uploadPartCalls != tc.wantUploadParts {
				t.Fatalf("UploadPart calls=%d, want %d", fake.uploadPartCalls, tc.wantUploadParts)
			}
			if fake.completeMultipartCalls != tc.wantCompleteMPU {
				t.Fatalf("CompleteMultipart calls=%d, want %d", fake.completeMultipartCalls, tc.wantCompleteMPU)
			}
			if fake.abortMultipartCalls != 0 {
				t.Fatalf("AbortMultipart calls=%d, want 0", fake.abortMultipartCalls)
			}
			if classA.Load() != tc.wantClassAOps || classB.Load() != 0 {
				t.Fatalf("ops=(A:%d, B:%d), want (A:%d, B:0)", classA.Load(), classB.Load(), tc.wantClassAOps)
			}
			if maxProgress != int64(tc.size) {
				t.Fatalf("maxProgress=%d, want %d", maxProgress, tc.size)
			}

			stored, ok := fake.objects[key]
			if !ok {
				t.Fatalf("expected object %q in fake R2", key)
			}
			if !bytes.Equal(stored.data, data) {
				t.Fatalf("stored payload mismatch: got %d B, want %d B", len(stored.data), len(data))
			}
			if stored.metadata["sha256"] != shaHex {
				t.Fatalf("metadata sha256=%q, want %q", stored.metadata["sha256"], shaHex)
			}
			if stored.metadata["size"] != strconv.Itoa(tc.size) {
				t.Fatalf("metadata size=%q, want %q", stored.metadata["size"], strconv.Itoa(tc.size))
			}
			if stored.metadata["mtime"] != strconv.FormatInt(mtimeUnix, 10) {
				t.Fatalf("metadata mtime=%q, want %q", stored.metadata["mtime"], strconv.FormatInt(mtimeUnix, 10))
			}
		})
	}
}

func TestUploadFailureAbortsMultipart(t *testing.T) {
	const testPartSize = 1024
	data, shaHex := deterministicBytes(2500, 33) // 3 parts: 1024, 1024, 452

	t.Run("transient_failure_retries_and_counts_retry_ops", func(t *testing.T) {
		dir := t.TempDir()
		localPath := filepath.Join(dir, "transient.bin")
		if err := os.WriteFile(localPath, data, 0o600); err != nil {
			t.Fatalf("write file: %v", err)
		}

		fake := newFakeRawS3()
		fake.uploadPartHook = func(key, uploadID string, partNumber int32, attempt int) error {
			if partNumber == 2 && attempt <= 2 {
				return errors.New("simulated transient network reset")
			}
			return nil
		}

		var classA, classB atomic.Int64
		tm := NewTransferManager(fake, testPartSize, func(a, b int64) {
			classA.Add(a)
			classB.Add(b)
		})
		tm.retryBackoff = 2 * time.Millisecond
		tm.retryBackoff = 2 * time.Millisecond

		var finalDone int64
		err := tm.UploadFile(context.Background(), localPath, "sync-relay/files/transient.bin", shaHex, 1700000000, func(ev ProgressEvent) {
			finalDone = ev.BytesDone
		})
		if err != nil {
			t.Fatalf("expected transient failure to recover, got: %v", err)
		}
		if fake.abortMultipartCalls != 0 {
			t.Fatalf("AbortMultipart calls=%d, want 0", fake.abortMultipartCalls)
		}
		if len(fake.multiparts) != 0 {
			t.Fatalf("orphan multiparts=%d, want 0", len(fake.multiparts))
		}
		// 1 Create + (1 + 3 + 1) UploadPart attempts + 1 Complete = 7 Class A ops
		if classA.Load() != 7 || classB.Load() != 0 {
			t.Fatalf("ops=(A:%d, B:%d), want (A:7, B:0)", classA.Load(), classB.Load())
		}
		if finalDone != int64(len(data)) {
			t.Fatalf("final progress=%d, want exact %d (rollback on retry)", finalDone, len(data))
		}
	})

	t.Run("permanent_failure_aborts_multipart_with_zero_orphans", func(t *testing.T) {
		dir := t.TempDir()
		localPath := filepath.Join(dir, "permfail.bin")
		if err := os.WriteFile(localPath, data, 0o600); err != nil {
			t.Fatalf("write file: %v", err)
		}

		fake := newFakeRawS3()
		fake.uploadPartHook = func(key, uploadID string, partNumber int32, attempt int) error {
			if partNumber == 2 {
				return errors.New("permanent upstream 500")
			}
			return nil
		}

		var classA atomic.Int64
		tm := NewTransferManager(fake, testPartSize, func(a, _ int64) {
			classA.Add(a)
		})
		tm.retryBackoff = 2 * time.Millisecond

		err := tm.UploadFile(context.Background(), localPath, "sync-relay/files/permfail.bin", shaHex, 1700000000, nil)
		if err == nil {
			t.Fatal("expected permanent failure error, got nil")
		}
		if fake.abortMultipartCalls != 1 {
			t.Fatalf("AbortMultipart calls=%d, want 1", fake.abortMultipartCalls)
		}
		if len(fake.multiparts) != 0 {
			t.Fatalf("orphan multiparts=%d, want 0", len(fake.multiparts))
		}
		if _, exists := fake.objects["sync-relay/files/permfail.bin"]; exists {
			t.Fatal("failed multipart object must not be committed")
		}
		// Part 2 attempted 1 + MaxPartRetries = 4 times + CreateMultipart (1) + other parts >= 6 Class A ops
		if classA.Load() < int64(1+1+MaxPartRetries) {
			t.Fatalf("expected all retry Class A ops counted, got %d", classA.Load())
		}
	})

	t.Run("context_cancel_still_aborts_multipart", func(t *testing.T) {
		dir := t.TempDir()
		localPath := filepath.Join(dir, "cancel.bin")
		if err := os.WriteFile(localPath, data, 0o600); err != nil {
			t.Fatalf("write file: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		fake := newFakeRawS3()
		fake.uploadPartHook = func(key, uploadID string, partNumber int32, attempt int) error {
			if partNumber == 2 {
				cancel()
				return ctx.Err()
			}
			return nil
		}

		tm := NewTransferManager(fake, testPartSize, nil)
		tm.retryBackoff = 2 * time.Millisecond

		err := tm.UploadFile(ctx, localPath, "sync-relay/files/cancel.bin", shaHex, 1700000000, nil)
		if err == nil {
			t.Fatal("expected cancellation error, got nil")
		}
		if fake.abortMultipartCalls != 1 {
			t.Fatalf("AbortMultipart must succeed even after ctx cancel; calls=%d, want 1", fake.abortMultipartCalls)
		}
		if len(fake.multiparts) != 0 {
			t.Fatalf("orphan multiparts=%d, want 0", len(fake.multiparts))
		}
	})
}

func TestDownloadResumeAndStalePartInvalidation(t *testing.T) {
	const testPartSize = 1024

	t.Run("resume_interrupted_download_and_0B_without_range", func(t *testing.T) {
		syncRoot := t.TempDir()
		fake := newFakeRawS3()

		payload, shaHex := deterministicBytes(2500, 42) // 3 chunks: 0..1023, 1024..2047, 2048..2499
		key := "sync-relay/files/nested/video.mp4"
		const origMtime int64 = 1760000123
		fake.objects[key] = &fakeStoredObject{
			data: payload,
			metadata: map[string]string{
				"sha256": shaHex,
				"size":   strconv.Itoa(len(payload)),
				"mtime":  strconv.FormatInt(origMtime, 10),
			},
		}

		// Fail on the 2nd GetRange call (offset=1024) so chunk 1 (1024 B) is persisted to .r2sync.part
		failSecondChunk := true
		fake.getRangeHook = func(_ string, offset, _ int64, _ int) error {
			if failSecondChunk && offset == 1024 {
				return errors.New("simulated connection drop mid-download")
			}
			return nil
		}

		var classA, classB atomic.Int64
		tm := NewTransferManager(fake, testPartSize, func(a, b int64) {
			classA.Add(a)
			classB.Add(b)
		})
		tm.retryBackoff = 2 * time.Millisecond

		obj := ObjectMeta{
			Key:       key,
			RelPath:   "nested/video.mp4",
			Size:      int64(len(payload)),
			SHA256:    shaHex,
			OrigMtime: origMtime,
		}

		// 1st attempt: interrupted after chunk 1
		if _, err := tm.DownloadAndCleanup(context.Background(), obj, syncRoot, nil); err == nil {
			t.Fatal("expected first download attempt to fail mid-download")
		}
		dstPath := filepath.Join(syncRoot, "nested", "video.mp4")
		partPath := dstPath + ".r2sync.part"
		metaPath := dstPath + ".r2sync.part.meta"

		partInfo, err := os.Stat(partPath)
		if err != nil || partInfo.Size() != 1024 {
			t.Fatalf("expected 1024-byte .r2sync.part on disk, stat=(%v, err=%v)", partInfo, err)
		}
		if _, err := os.Stat(metaPath); err != nil {
			t.Fatalf("expected .r2sync.part.meta on disk: %v", err)
		}
		if fake.deleteObjectCalls != 0 {
			t.Fatalf("DeleteObject must not run on interrupted download, calls=%d", fake.deleteObjectCalls)
		}

		// 2nd attempt: clear failure and resume strictly from byte 1024
		failSecondChunk = false
		beforeCalls := len(fake.getRangeCalls)
		gotPath, err := tm.DownloadAndCleanup(context.Background(), obj, syncRoot, nil)
		if err != nil {
			t.Fatalf("resumed DownloadAndCleanup failed: %v", err)
		}
		if gotPath != dstPath {
			t.Fatalf("returned dstPath=%q, want %q", gotPath, dstPath)
		}

		resumedCalls := fake.getRangeCalls[beforeCalls:]
		if len(resumedCalls) != 2 || resumedCalls[0].offset != 1024 || resumedCalls[1].offset != 2048 {
			t.Fatalf("expected resumed GetRange strictly at offsets [1024, 2048], got %+v", resumedCalls)
		}

		gotBytes, err := os.ReadFile(dstPath)
		if err != nil || !bytes.Equal(gotBytes, payload) {
			t.Fatalf("downloaded file mismatch (err=%v, len=%d)", err, len(gotBytes))
		}
		st, err := os.Stat(dstPath)
		if err != nil || st.ModTime().Unix() != origMtime {
			t.Fatalf("expected mtime=%d, got %v (err=%v)", origMtime, st, err)
		}
		if _, err := os.Stat(partPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf(".r2sync.part should be renamed away, err=%v", err)
		}
		if _, err := os.Stat(metaPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf(".r2sync.part.meta should be removed, err=%v", err)
		}
		if fake.deleteObjectCalls != 1 {
			t.Fatalf("DeleteObject calls=%d, want 1", fake.deleteObjectCalls)
		}
		if _, stillThere := fake.objects[key]; stillThere {
			t.Fatal("remote object should be deleted after verified download")
		}

		// Verify 0 B download sends full GET (length <= 0, no invalid Range: bytes=0--1)
		emptyBytes, emptySHA := deterministicBytes(0, 0)
		emptyKey := "sync-relay/files/zero.txt"
		fake.objects[emptyKey] = &fakeStoredObject{
			data: emptyBytes,
			metadata: map[string]string{
				"sha256": emptySHA,
				"size":   "0",
			},
		}
		beforeZero := len(fake.getRangeCalls)
		zeroDst, err := tm.DownloadAndCleanup(context.Background(), ObjectMeta{
			Key:     emptyKey,
			RelPath: "zero.txt",
			Size:    0,
			SHA256:  emptySHA,
		}, syncRoot, nil)
		if err != nil {
			t.Fatalf("0B DownloadAndCleanup failed: %v", err)
		}
		zeroCalls := fake.getRangeCalls[beforeZero:]
		if len(zeroCalls) != 1 || zeroCalls[0].offset != 0 || zeroCalls[0].length > 0 {
			t.Fatalf("0B download must call GetRange without positive Range length, got %+v", zeroCalls)
		}
		zeroInfo, err := os.Stat(zeroDst)
		if err != nil || zeroInfo.Size() != 0 {
			t.Fatalf("expected 0B destination file, got (%v, %v)", zeroInfo, err)
		}
	})

	t.Run("stale_part_discarded_when_resyncing_new_version_over_existing_file", func(t *testing.T) {
		syncRoot := t.TempDir()
		fake := newFakeRawS3()
		tm := NewTransferManager(fake, testPartSize, nil)

		dstPath := filepath.Join(syncRoot, "docs", "report.bin")
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		// Existing local destination file from an earlier sync
		if err := os.WriteFile(dstPath, []byte("existing-version-1"), 0o644); err != nil {
			t.Fatalf("write existing dst: %v", err)
		}

		// Stale .r2sync.part + .r2sync.part.meta left behind from an aborted old version (same size 2500, different SHA!)
		oldPayload, oldSHA := deterministicBytes(2500, 11)
		newPayload, newSHA := deterministicBytes(2500, 99)
		if err := os.WriteFile(dstPath+".r2sync.part", oldPayload[:1024], 0o644); err != nil {
			t.Fatalf("write stale part: %v", err)
		}
		staleMeta, _ := json.Marshal(map[string]any{
			"sha256": oldSHA,
			"size":   len(oldPayload),
		})
		if err := os.WriteFile(dstPath+".r2sync.part.meta", staleMeta, 0o644); err != nil {
			t.Fatalf("write stale meta: %v", err)
		}

		key := "sync-relay/files/docs/report.bin"
		fake.objects[key] = &fakeStoredObject{
			data: newPayload,
			metadata: map[string]string{
				"sha256": newSHA,
				"size":   strconv.Itoa(len(newPayload)),
			},
		}

		gotPath, err := tm.DownloadAndCleanup(context.Background(), ObjectMeta{
			Key:     key,
			RelPath: "docs/report.bin",
			Size:    int64(len(newPayload)),
			SHA256:  newSHA,
		}, syncRoot, nil)
		if err != nil {
			t.Fatalf("DownloadAndCleanup over existing file failed: %v", err)
		}
		if gotPath != dstPath {
			t.Fatalf("dstPath=%q, want %q", gotPath, dstPath)
		}
		if len(fake.getRangeCalls) != 3 || fake.getRangeCalls[0].offset != 0 {
			t.Fatalf("stale .part must be discarded and re-downloaded from byte 0; calls=%+v", fake.getRangeCalls)
		}
		gotBytes, err := os.ReadFile(dstPath)
		if err != nil || !bytes.Equal(gotBytes, newPayload) {
			t.Fatalf("destination file was not replaced with new payload (err=%v)", err)
		}
		if fake.deleteObjectCalls != 1 {
			t.Fatalf("DeleteObject calls=%d, want 1", fake.deleteObjectCalls)
		}
	})
}

func TestDownloadChecksumMismatchPreservesExistingAndRemote(t *testing.T) {
	syncRoot := t.TempDir()
	fake := newFakeRawS3()
	tm := NewTransferManager(fake, 1024, nil)

	dstPath := filepath.Join(syncRoot, "important.dat")
	originalLocal := []byte("intact-existing-local-file-contents")
	if err := os.WriteFile(dstPath, originalLocal, 0o644); err != nil {
		t.Fatalf("write existing local file: %v", err)
	}

	goodPayload, expectedSHA := deterministicBytes(1800, 55)
	corruptedRemote := append([]byte(nil), goodPayload...)
	corruptedRemote[900] ^= 0xff

	key := "sync-relay/files/important.dat"
	fake.objects[key] = &fakeStoredObject{
		data: corruptedRemote,
		metadata: map[string]string{
			"sha256": expectedSHA,
			"size":   strconv.Itoa(len(corruptedRemote)),
		},
	}

	_, err := tm.DownloadAndCleanup(context.Background(), ObjectMeta{
		Key:     key,
		RelPath: "important.dat",
		Size:    int64(len(corruptedRemote)),
		SHA256:  expectedSHA,
	}, syncRoot, nil)
	if err == nil {
		t.Fatal("expected SHA-256 checksum mismatch error, got nil")
	}
	if len(fake.getRangeCalls) == 0 {
		t.Fatalf("expected download range fetch before checksum verification, got 0 calls (err=%v)", err)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "sha256") && !strings.Contains(strings.ToLower(err.Error()), "checksum") {
		t.Fatalf("expected checksum mismatch error message, got: %v", err)
	}

	afterLocal, err := os.ReadFile(dstPath)
	if err != nil || !bytes.Equal(afterLocal, originalLocal) {
		t.Fatalf("existing local file must remain untouched; got %q (err=%v)", string(afterLocal), err)
	}
	if _, err := os.Stat(dstPath + ".r2sync.part"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupted .r2sync.part must be removed, stat err=%v", err)
	}
	if _, err := os.Stat(dstPath + ".r2sync.part.meta"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupted .r2sync.part.meta must be removed, stat err=%v", err)
	}
	if fake.deleteObjectCalls != 0 {
		t.Fatalf("DeleteObject must NOT be called on checksum mismatch, calls=%d", fake.deleteObjectCalls)
	}
	if _, stillOnR2 := fake.objects[key]; !stillOnR2 {
		t.Fatal("remote object on R2 must be preserved when checksum fails")
	}
}

func TestDownloadRejectsPathTraversal(t *testing.T) {
	parentDir := t.TempDir()
	syncRoot := filepath.Join(parentDir, "syncroot")
	if err := os.MkdirAll(syncRoot, 0o755); err != nil {
		t.Fatalf("mkdir syncRoot: %v", err)
	}

	fake := newFakeRawS3()
	data, shaHex := deterministicBytes(64, 1)
	fake.objects["sync-relay/files/escape.bin"] = &fakeStoredObject{
		data:     data,
		metadata: map[string]string{"sha256": shaHex, "size": "64"},
	}

	var opsCount atomic.Int64
	tm := NewTransferManager(fake, 1024, func(a, b int64) {
		opsCount.Add(a + b)
	})

	maliciousPaths := []string{
		"../escape.bin",
		"..\\escape.bin",
		"sub/../../escape.bin",
		"sub\\..\\..\\escape.bin",
		"/etc/passwd",
		"\\Windows\\System32\\drivers\\etc\\hosts",
		"",
		".",
		"..",
	}

	for _, badRel := range maliciousPaths {
		_, err := tm.DownloadAndCleanup(context.Background(), ObjectMeta{
			Key:     "sync-relay/files/escape.bin",
			RelPath: badRel,
			Size:    64,
			SHA256:  shaHex,
		}, syncRoot, nil)
		if err == nil {
			t.Fatalf("expected RelPath %q to be rejected, got nil error", badRel)
		}
		if strings.Contains(err.Error(), "not implemented") {
			t.Fatalf("path traversal validation not implemented yet for %q: %v", badRel, err)
		}
	}

	if len(fake.getRangeCalls) != 0 || fake.headObjectCalls != 0 || fake.deleteObjectCalls != 0 || opsCount.Load() != 0 {
		t.Fatalf("path traversal must fail before touching R2: ranges=%d heads=%d deletes=%d ops=%d",
			len(fake.getRangeCalls), fake.headObjectCalls, fake.deleteObjectCalls, opsCount.Load())
	}
	if _, err := os.Stat(filepath.Join(parentDir, "escape.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("escaped file must not exist outside syncRoot: %v", err)
	}
}

func TestCleanupStaleMultipartAndRemoteLedger(t *testing.T) {
	fake := newFakeRawS3()
	fake.listMultipartPages = 2

	now := time.Now().UTC()
	fake.multiparts["old-1"] = &fakeMultipartState{
		key:       "sync-relay/files/old.bin",
		uploadID:  "old-1",
		initiated: now.Add(-3 * time.Hour),
	}
	fake.multiparts["fresh-1"] = &fakeMultipartState{
		key:       "sync-relay/files/fresh.bin",
		uploadID:  "fresh-1",
		initiated: now.Add(-10 * time.Minute),
	}

	var classA, classB int64
	tm := NewTransferManager(fake, 1024, func(a, b int64) {
		classA += a
		classB += b
	})

	aborted, err := tm.CleanupStaleMultipart(context.Background(), "sync-relay/", 2*time.Hour)
	if err != nil {
		t.Fatalf("CleanupStaleMultipart failed: %v", err)
	}
	if aborted != 1 {
		t.Fatalf("aborted=%d, want 1", aborted)
	}
	if _, exists := fake.multiparts["old-1"]; exists {
		t.Fatal("stale upload old-1 should have been aborted")
	}
	if _, exists := fake.multiparts["fresh-1"]; !exists {
		t.Fatal("fresh upload fresh-1 should remain untouched")
	}
	if classA != 2 || classB != 0 {
		t.Fatalf("expected 2 Class A ops (2 list pages, 0 for free AbortMultipart), got A=%d B=%d", classA, classB)
	}

	// Remote ledger: missing -> zero-value ledger with Month populated (1 Class B op)
	classA, classB = 0, 0
	ledger, err := tm.ReadRemoteLedger(context.Background(), "sync-relay", "2026-12")
	if err != nil {
		t.Fatalf("ReadRemoteLedger(missing) error: %v", err)
	}
	if ledger.Month != "2026-12" || ledger.ClassAOps != 0 || ledger.ClassBOps != 0 {
		t.Fatalf("unexpected missing ledger: %+v", ledger)
	}
	if classA != 0 || classB != 1 {
		t.Fatalf("missing ReadRemoteLedger ops=(A:%d, B:%d), want (0, 1)", classA, classB)
	}

	// WriteRemoteLedger -> PutSingle at sync-relay/.usage-2026-12.json (1 Class A op)
	if err := tm.WriteRemoteLedger(context.Background(), "sync-relay/", RemoteLedger{
		Month:     "2026-12",
		ClassAOps: 145,
		ClassBOps: 890,
		UpdatedAt: 1766912345,
	}); err != nil {
		t.Fatalf("WriteRemoteLedger error: %v", err)
	}
	if _, ok := fake.objects["sync-relay/.usage-2026-12.json"]; !ok {
		t.Fatal("expected ledger stored at sync-relay/.usage-2026-12.json")
	}
	if classA != 1 || classB != 1 {
		t.Fatalf("after WriteRemoteLedger ops=(A:%d, B:%d), want (1, 1)", classA, classB)
	}

	// ReadRemoteLedger(existing) -> returns stored counts (1 Class B op)
	gotLedger, err := tm.ReadRemoteLedger(context.Background(), "sync-relay/", "2026-12")
	if err != nil {
		t.Fatalf("ReadRemoteLedger(existing) error: %v", err)
	}
	if gotLedger.ClassAOps != 145 || gotLedger.ClassBOps != 890 || gotLedger.Month != "2026-12" {
		t.Fatalf("gotLedger=%+v, want A=145 B=890", gotLedger)
	}
	if classA != 1 || classB != 2 {
		t.Fatalf("after second ReadRemoteLedger ops=(A:%d, B:%d), want (1, 2)", classA, classB)
	}

	// Verify TransferManager HeadObject (1B), ListObjects (pages*1A), DeleteObject (0),
	// and DownloadAndCleanup hydration when ListObjectsV2 omits SHA256 user metadata.
	fake.listObjectsPages = 3
	hydPayload, hydSHA := deterministicBytes(512, 77)
	hydKey := "sync-relay/files/hydrated.bin"
	fake.objects[hydKey] = &fakeStoredObject{
		data: hydPayload,
		metadata: map[string]string{
			"sha256": hydSHA,
			"size":   "512",
			"mtime":  "1766999999",
		},
	}

	classA, classB = 0, 0
	listed, pages, err := tm.ListObjects(context.Background(), "sync-relay/files/")
	if err != nil || pages != 3 || len(listed) != 1 || listed[0].SHA256 != "" {
		t.Fatalf("ListObjects=(%+v, pages=%d, err=%v)", listed, pages, err)
	}
	if classA != 3 || classB != 0 {
		t.Fatalf("ListObjects ops=(A:%d, B:%d), want (3, 0)", classA, classB)
	}

	// DownloadAndCleanup with listed[0] (SHA256=="") hydrates via HeadObject (1B) + GetRange (1B) + DeleteObject (0)
	syncRoot := t.TempDir()
	dst, err := tm.DownloadAndCleanup(context.Background(), listed[0], syncRoot, nil)
	if err != nil {
		t.Fatalf("DownloadAndCleanup(hydrated from HeadObject) failed: %v", err)
	}
	gotHyd, err := os.ReadFile(dst)
	if err != nil || !bytes.Equal(gotHyd, hydPayload) {
		t.Fatalf("hydrated file mismatch (err=%v)", err)
	}
	if classA != 3 || classB != 2 {
		t.Fatalf("after hydrated DownloadAndCleanup ops=(A:%d, B:%d), want (3, 2)", classA, classB)
	}

	_, exists, err := tm.HeadObject(context.Background(), hydKey)
	if err != nil || exists {
		t.Fatalf("expected deleted object HeadObject exists=false, got (%v, %v)", exists, err)
	}
	if classA != 3 || classB != 3 {
		t.Fatalf("after HeadObject(404) ops=(A:%d, B:%d), want (3, 3)", classA, classB)
	}
}

type inMemoryHTTPClient struct {
	handler http.Handler
}

func (c inMemoryHTTPClient) Do(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	c.handler.ServeHTTP(rec, req)
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

func TestS3ClientHTTPProtocolCompliance(t *testing.T) {
	var (
		mu             sync.Mutex
		sawPutStdClass bool
		sawMPUStdClass bool
		lastGetRange   string
		listCalls      int
	)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		q := r.URL.Query()
		switch {
		// ListObjectsV2 (2 pages)
		case r.Method == http.MethodGet && q.Get("list-type") == "2":
			listCalls++
			w.Header().Set("Content-Type", "application/xml")
			if q.Get("continuation-token") == "" {
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>relay-bucket</Name>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok-2</NextContinuationToken>
  <Contents>
    <Key>sync-relay/files/a.bin</Key>
    <LastModified>2026-12-28T08:00:00.000Z</LastModified>
    <ETag>"etag-a"</ETag>
    <Size>128</Size>
  </Contents>
</ListBucketResult>`)
			} else {
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>relay-bucket</Name>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>sync-relay/files/sub/b.bin</Key>
    <LastModified>2026-12-28T08:01:00.000Z</LastModified>
    <ETag>"etag-b"</ETag>
    <Size>256</Size>
  </Contents>
</ListBucketResult>`)
			}

		// ListMultipartUploads
		case r.Method == http.MethodGet && q.Has("uploads"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>relay-bucket</Bucket>
  <IsTruncated>false</IsTruncated>
  <Upload>
    <Key>sync-relay/files/stale.bin</Key>
    <UploadId>stale-u1</UploadId>
    <Initiated>2026-12-28T01:00:00.000Z</Initiated>
  </Upload>
  <Upload>
    <Key>sync-relay/files/recent.bin</Key>
    <UploadId>recent-u2</UploadId>
    <Initiated>2099-12-28T01:00:00.000Z</Initiated>
  </Upload>
</ListMultipartUploadsResult>`)

		// CreateMultipartUpload
		case r.Method == http.MethodPost && q.Has("uploads"):
			if r.Header.Get("x-amz-storage-class") == "STANDARD" {
				sawMPUStdClass = true
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>relay-bucket</Bucket>
  <Key>sync-relay/files/mpu.bin</Key>
  <UploadId>u-123</UploadId>
</InitiateMultipartUploadResult>`)

		// UploadPart
		case r.Method == http.MethodPut && q.Get("uploadId") != "":
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"part-etag-1"`)
			w.WriteHeader(http.StatusOK)

		// CompleteMultipartUpload
		case r.Method == http.MethodPost && q.Get("uploadId") != "":
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>relay-bucket</Bucket>
  <Key>sync-relay/files/mpu.bin</Key>
  <ETag>"final-etag"</ETag>
</CompleteMultipartUploadResult>`)

		// AbortMultipartUpload
		case r.Method == http.MethodDelete && q.Get("uploadId") != "":
			w.WriteHeader(http.StatusNoContent)

		// PutSingle
		case r.Method == http.MethodPut:
			if r.Header.Get("x-amz-storage-class") == "STANDARD" {
				sawPutStdClass = true
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"single-etag"`)
			w.WriteHeader(http.StatusOK)

		// HeadObject
		case r.Method == http.MethodHead:
			if strings.HasSuffix(r.URL.Path, "/missing.bin") {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", "42")
			w.Header().Set("ETag", `"head-etag"`)
			w.Header().Set("x-amz-meta-sha256", "abcdef0123456789")
			w.Header().Set("x-amz-meta-mtime", "1766900000")
			w.WriteHeader(http.StatusOK)

		// GetRange
		case r.Method == http.MethodGet:
			lastGetRange = r.Header.Get("Range")
			if strings.HasSuffix(r.URL.Path, "missing.json") {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code></Error>`)
				return
			}
			_, _ = w.Write([]byte("chunk-bytes"))

		// DeleteObject
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		}
	})

	client, err := newS3ClientWithEndpoint(config.Config{
		AccountID:       "acc123",
		AccessKeyID:     "ak123",
		SecretAccessKey: "sk123",
		BucketName:      "relay-bucket",
		Prefix:          "sync-relay/",
	}, "https://acc123.r2.cloudflarestorage.com", inMemoryHTTPClient{handler: handler})
	if err != nil {
		t.Fatalf("newS3ClientWithEndpoint failed: %v", err)
	}

	ctx := context.Background()
	if err := client.PutSingle(ctx, "sync-relay/files/one.bin", bytes.NewReader([]byte("hello")), 5, map[string]string{"sha256": "abc"}); err != nil {
		t.Fatalf("PutSingle error: %v", err)
	}
	if !sawPutStdClass {
		t.Fatal("PutSingle must send x-amz-storage-class: STANDARD")
	}

	uid, err := client.CreateMultipart(ctx, "sync-relay/files/mpu.bin", map[string]string{"sha256": "def"})
	if err != nil || uid != "u-123" {
		t.Fatalf("CreateMultipart=(%q, %v), want u-123", uid, err)
	}
	if !sawMPUStdClass {
		t.Fatal("CreateMultipart must send x-amz-storage-class: STANDARD")
	}
	etag, err := client.UploadPart(ctx, "sync-relay/files/mpu.bin", uid, 1, bytes.NewReader([]byte("part1")), 5)
	if err != nil || etag == "" {
		t.Fatalf("UploadPart=(%q, %v)", etag, err)
	}
	if err := client.CompleteMultipart(ctx, "sync-relay/files/mpu.bin", uid, []CompletedPart{{PartNumber: 1, ETag: etag}}); err != nil {
		t.Fatalf("CompleteMultipart error: %v", err)
	}
	if err := client.AbortMultipart(ctx, "sync-relay/files/mpu.bin", uid); err != nil {
		t.Fatalf("AbortMultipart error: %v", err)
	}

	// HeadObject present vs 404
	meta, ok, err := client.HeadObject(ctx, "sync-relay/files/present.bin")
	if err != nil || !ok || meta.Size != 42 || meta.SHA256 != "abcdef0123456789" || meta.OrigMtime != 1766900000 || meta.RelPath != "present.bin" {
		t.Fatalf("HeadObject(present)=(%+v, %v, %v)", meta, ok, err)
	}
	_, ok, err = client.HeadObject(ctx, "sync-relay/files/missing.bin")
	if err != nil || ok {
		t.Fatalf("HeadObject(404) must return (meta, false, nil), got ok=%v err=%v", ok, err)
	}

	// GetRange: 0 length omits Range header; positive length formats bytes=offset-end; 404 wraps ErrObjectNotFound
	rc, err := client.GetRange(ctx, "sync-relay/files/zero.bin", 0, 0)
	if err != nil {
		t.Fatalf("GetRange(0,0) error: %v", err)
	}
	_ = rc.Close()
	if lastGetRange != "" {
		t.Fatalf("0-byte GetRange must omit Range header, got %q", lastGetRange)
	}

	rc, err = client.GetRange(ctx, "sync-relay/files/range.bin", 64, 100)
	if err != nil {
		t.Fatalf("GetRange(64,100) error: %v", err)
	}
	_ = rc.Close()
	if lastGetRange != "bytes=64-163" {
		t.Fatalf("GetRange(64,100) header=%q, want bytes=64-163", lastGetRange)
	}

	_, err = client.GetRange(ctx, "sync-relay/.usage-missing.json", 0, -1)
	if !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("GetRange(404) must wrap ErrObjectNotFound, got %v", err)
	}

	// ListObjects pagination
	objs, pages, err := client.ListObjects(ctx, "sync-relay/files/")
	if err != nil || pages != 2 || len(objs) != 2 || objs[0].RelPath != "a.bin" || objs[1].RelPath != "sub/b.bin" {
		t.Fatalf("ListObjects=(%+v, pages=%d, err=%v)", objs, pages, err)
	}

	// ListMultipartOlderThan cutoff filter
	staleMPUs, mpuPages, err := client.ListMultipartOlderThan(ctx, "sync-relay/", time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil || mpuPages != 1 || len(staleMPUs) != 1 || staleMPUs[0].UploadID != "stale-u1" {
		t.Fatalf("ListMultipartOlderThan=(%+v, pages=%d, err=%v)", staleMPUs, mpuPages, err)
	}

	if err := client.DeleteObject(ctx, "sync-relay/files/one.bin"); err != nil {
		t.Fatalf("DeleteObject error: %v", err)
	}
}

type failingMidStreamReadCloser struct {
	data []byte
	pos  int
	err  error
}

func (r *failingMidStreamReadCloser) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, r.err
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	if r.pos >= len(r.data) {
		return n, r.err
	}
	return n, nil
}

func (r *failingMidStreamReadCloser) Close() error {
	return nil
}

func TestDownloadChunkRetryMidStreamRollbackAndHeadHydration(t *testing.T) {
	const testPartSize = 1024

	t.Run("transient_getrange_and_midstream_read_errors_on_chunk_2_retry_monotonically_and_cleanup", func(t *testing.T) {
		syncRoot := t.TempDir()
		fake := newFakeRawS3()

		// 3 chunks at partSize=1024: [0..1024), [1024..2048), [2048..2500)
		payload, shaHex := deterministicBytes(2500, 77)
		key := "sync-relay/files/cross-border/archive.tar"
		const origMtime int64 = 1768000456
		fake.objects[key] = &fakeStoredObject{
			data: payload,
			metadata: map[string]string{
				"sha256": shaHex,
				"size":   strconv.Itoa(len(payload)),
				"mtime":  strconv.FormatInt(origMtime, 10),
			},
		}

		var chunk2Attempts atomic.Int32
		fake.getRangeStreamHook = func(_ string, offset, _ int64, _ int, slice []byte) (io.ReadCloser, error) {
			if offset == 1024 {
				attempt := chunk2Attempts.Add(1)
				switch attempt {
				case 1:
					return nil, errors.New("simulated transient cross-border GetRange reset")
				case 2:
					// Stream 600 bytes (so partFile writes partial bytes & reports progress 1624), then fail mid-stream!
					return &failingMidStreamReadCloser{
						data: slice[:600],
						err:  io.ErrUnexpectedEOF,
					}, nil
				}
			}
			return io.NopCloser(bytes.NewReader(slice)), nil
		}

		var classA, classB atomic.Int64
		tm := NewTransferManager(fake, testPartSize, func(a, b int64) {
			classA.Add(a)
			classB.Add(b)
		})
		tm.retryBackoff = 2 * time.Millisecond

		var (
			downloadEvents int
			prevDownload   int64 = -1
			lastDownload   int64 = -1
		)
		dstPath, err := tm.DownloadAndCleanup(context.Background(), ObjectMeta{
			Key:       key,
			RelPath:   "cross-border/archive.tar",
			Size:      int64(len(payload)),
			SHA256:    shaHex,
			OrigMtime: origMtime,
		}, syncRoot, func(ev ProgressEvent) {
			if ev.Stage != "downloading" {
				return
			}
			downloadEvents++
			if ev.BytesTotal != int64(len(payload)) {
				t.Errorf("unexpected BytesTotal=%d, want %d", ev.BytesTotal, len(payload))
			}
			if ev.BytesDone < prevDownload {
				t.Errorf("non-monotonic download progress: got %d after %d", ev.BytesDone, prevDownload)
			}
			if ev.BytesDone > int64(len(payload)) {
				t.Errorf("download progress exceeded total size: got %d > %d", ev.BytesDone, len(payload))
			}
			prevDownload = ev.BytesDone
			lastDownload = ev.BytesDone
		})
		if err != nil {
			t.Fatalf("expected chunk 2 transient failures to recover via retry, got: %v", err)
		}

		if chunk2Attempts.Load() != 3 {
			t.Fatalf("chunk 2 attempts=%d, want 3 (2 failures + 1 success)", chunk2Attempts.Load())
		}
		// Class B ops: chunk 1 (1) + chunk 2 (3 attempts) + chunk 3 (1) = 5; Class A ops = 0.
		if classA.Load() != 0 || classB.Load() != 5 {
			t.Fatalf("ops=(A:%d, B:%d), want (A:0, B:5)", classA.Load(), classB.Load())
		}
		if downloadEvents < 3 || lastDownload != int64(len(payload)) {
			t.Fatalf("expected monotonic progress ending at %d, got events=%d last=%d", len(payload), downloadEvents, lastDownload)
		}

		gotBytes, err := os.ReadFile(dstPath)
		if err != nil {
			t.Fatalf("read downloaded file: %v", err)
		}
		if !bytes.Equal(gotBytes, payload) {
			t.Fatalf("downloaded payload mismatch: got %d B, want %d B", len(gotBytes), len(payload))
		}
		gotSum := sha256.Sum256(gotBytes)
		if hex.EncodeToString(gotSum[:]) != shaHex {
			t.Fatalf("downloaded SHA-256=%s, want %s", hex.EncodeToString(gotSum[:]), shaHex)
		}
		if fake.deleteObjectCalls != 1 {
			t.Fatalf("DeleteObject calls=%d, want 1", fake.deleteObjectCalls)
		}
		if _, exists := fake.objects[key]; exists {
			t.Fatal("expected remote object to be deleted after verified download")
		}
	})

	t.Run("zero_byte_retry_and_head_hydration_unconditionally_refreshes_stale_size_and_mtime", func(t *testing.T) {
		syncRoot := t.TempDir()
		fake := newFakeRawS3()

		// 1) Test 0-byte transient GetRange + stream read retry
		emptyBytes, emptySHA := deterministicBytes(0, 0)
		zeroKey := "sync-relay/files/zero-retry.txt"
		fake.objects[zeroKey] = &fakeStoredObject{
			data: emptyBytes,
			metadata: map[string]string{
				"sha256": emptySHA,
				"size":   "0",
			},
		}

		var zeroAttempts atomic.Int32
		fake.getRangeStreamHook = func(k string, _, _ int64, _ int, slice []byte) (io.ReadCloser, error) {
			if k == zeroKey {
				switch zeroAttempts.Add(1) {
				case 1:
					return nil, errors.New("transient 0B GetRange error")
				case 2:
					return &failingMidStreamReadCloser{err: io.ErrUnexpectedEOF}, nil
				}
			}
			return io.NopCloser(bytes.NewReader(slice)), nil
		}

		var classB atomic.Int64
		tm := NewTransferManager(fake, testPartSize, func(_, b int64) {
			classB.Add(b)
		})
		tm.retryBackoff = 2 * time.Millisecond

		zeroDst, err := tm.DownloadAndCleanup(context.Background(), ObjectMeta{
			Key:     zeroKey,
			RelPath: "zero-retry.txt",
			Size:    0,
			SHA256:  emptySHA,
		}, syncRoot, nil)
		if err != nil {
			t.Fatalf("0B retry DownloadAndCleanup failed: %v", err)
		}
		if classB.Load() != 3 {
			t.Fatalf("0B ClassBOps=%d, want 3 (2 failed attempts + 1 success)", classB.Load())
		}
		st, err := os.Stat(zeroDst)
		if err != nil || st.Size() != 0 {
			t.Fatalf("expected 0B file at %q, stat=(%v, %v)", zeroDst, st, err)
		}

		// 2) Test HeadObject hydration overwriting stale non-zero Size and OrigMtime when object was replaced
		freshPayload, freshSHA := deterministicBytes(600, 91)
		const freshMtime int64 = 1769999000
		hydratedKey := "sync-relay/files/replaced.bin"
		fake.objects[hydratedKey] = &fakeStoredObject{
			data: freshPayload,
			metadata: map[string]string{
				"sha256": freshSHA,
				"size":   strconv.Itoa(len(freshPayload)),
				"mtime":  strconv.FormatInt(freshMtime, 10),
			},
		}

		// Caller passes stale Size (9999) and stale OrigMtime (1700000001) from an earlier ListObjects scan, with empty SHA256.
		hydratedDst, err := tm.DownloadAndCleanup(context.Background(), ObjectMeta{
			Key:       hydratedKey,
			RelPath:   "replaced.bin",
			Size:      9999,
			OrigMtime: 1700000001,
			SHA256:    "",
		}, syncRoot, nil)
		if err != nil {
			t.Fatalf("hydrated DownloadAndCleanup failed: %v", err)
		}
		gotHydrated, err := os.ReadFile(hydratedDst)
		if err != nil || !bytes.Equal(gotHydrated, freshPayload) {
			t.Fatalf("hydrated payload mismatch (len=%d, err=%v)", len(gotHydrated), err)
		}
		hst, err := os.Stat(hydratedDst)
		if err != nil || hst.ModTime().Unix() != freshMtime {
			t.Fatalf("expected refreshed mtime %d from HeadObject, got %v (err=%v)", freshMtime, hst, err)
		}
	})

	t.Run("context_cancel_aborts_chunk_retry_immediately", func(t *testing.T) {
		syncRoot := t.TempDir()
		fake := newFakeRawS3()
		payload, shaHex := deterministicBytes(2500, 21)
		key := "sync-relay/files/cancel-dl.bin"
		fake.objects[key] = &fakeStoredObject{
			data:     payload,
			metadata: map[string]string{"sha256": shaHex, "size": "2500"},
		}

		ctx, cancel := context.WithCancel(context.Background())
		var chunk2Calls atomic.Int32
		fake.getRangeHook = func(_ string, offset, _ int64, _ int) error {
			if offset == 1024 {
				chunk2Calls.Add(1)
				cancel()
				return ctx.Err()
			}
			return nil
		}

		tm := NewTransferManager(fake, testPartSize, nil)
		tm.retryBackoff = 500 * time.Millisecond

		_, err := tm.DownloadAndCleanup(ctx, ObjectMeta{
			Key:     key,
			RelPath: "cancel-dl.bin",
			Size:    int64(len(payload)),
			SHA256:  shaHex,
		}, syncRoot, nil)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if chunk2Calls.Load() != 1 {
			t.Fatalf("expected immediate abort on ctx.Err() without retries, chunk2Calls=%d", chunk2Calls.Load())
		}
	})
}

func TestNewR2HTTPTransportDisablesHTTP2AndScalesPool(t *testing.T) {
	tr := newR2HTTPTransport(12)
	if tr == nil {
		t.Fatal("newR2HTTPTransport(12) returned nil")
	}
	if tr.ForceAttemptHTTP2 {
		t.Fatal("ForceAttemptHTTP2 must be false to enable independent TCP connections")
	}
	if tr.TLSNextProto == nil || len(tr.TLSNextProto) != 0 {
		t.Fatalf("TLSNextProto must be non-nil empty map to disable HTTP/2 ALPN, got %#v", tr.TLSNextProto)
	}
	if tr.MaxConnsPerHost < 24 {
		t.Fatalf("MaxConnsPerHost=%d, want >= 24", tr.MaxConnsPerHost)
	}
	if tr.MaxIdleConnsPerHost < 24 {
		t.Fatalf("MaxIdleConnsPerHost=%d, want >= 24", tr.MaxIdleConnsPerHost)
	}
	if tr.MaxIdleConns < tr.MaxIdleConnsPerHost {
		t.Fatalf("MaxIdleConns=%d must be >= MaxIdleConnsPerHost=%d", tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
	}
}

func TestEffectiveUploadPartSize(t *testing.T) {
	// Custom test part size stays untouched.
	if got := EffectiveUploadPartSize(16*1024, 1024, 8); got != 1024 {
		t.Fatalf("custom basePartSize=1024 got %d, want 1024", got)
	}
	// Non-positive basePartSize normalizes to PartSizeBytes.
	if got := EffectiveUploadPartSize(10_000_000, 0, 8); got != PartSizeBytes {
		t.Fatalf("basePartSize=0 small payload got %d, want %d", got, PartSizeBytes)
	}

	// At PartSizeBytes (64 MiB):
	if got := EffectiveUploadPartSize(500_000_000, PartSizeBytes, 16); got < 30*1024*1024 || got > 32*1024*1024 {
		t.Fatalf("500MB with 16 workers got %d, want in [30 MiB, 32 MiB]", got)
	} else {
		parts := (500_000_000 + got - 1) / got
		if parts != 16 {
			t.Fatalf("500MB with partSize=%d produces %d parts, want 16", got, parts)
		}
	}
	if got := EffectiveUploadPartSize(8_000_000_000, PartSizeBytes, 16); got != PartSizeBytes {
		t.Fatalf("8GB with 16 workers got %d, want %d", got, PartSizeBytes)
	}
	if got := EffectiveUploadPartSize(10_000_000, PartSizeBytes, 16); got != PartSizeBytes {
		t.Fatalf("10MB (<16MiB) got %d, want %d", got, PartSizeBytes)
	}
	if got := EffectiveUploadPartSize(500_000_000, PartSizeBytes, 1); got != PartSizeBytes {
		t.Fatalf("concurrency=1 got %d, want %d", got, PartSizeBytes)
	}
	// Floor clamp at MinAdaptivePartSizeBytes (16 MiB).
	if got := EffectiveUploadPartSize(100_000_000, PartSizeBytes, 16); got != MinAdaptivePartSizeBytes {
		t.Fatalf("100MB with 16 workers got %d, want %d", got, MinAdaptivePartSizeBytes)
	}
}

func TestUploadConcurrencyScaling(t *testing.T) {
	dir := t.TempDir()
	const partSize = 1024
	const totalSize = 16 * partSize
	data, shaHex := deterministicBytes(totalSize, 13)
	localPath := filepath.Join(dir, "concurrent.bin")
	if err := os.WriteFile(localPath, data, 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	fake := newFakeRawS3()
	var (
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
		arrived     atomic.Int32
	)
	allEight := make(chan struct{})
	var closeOnce sync.Once

	fake.uploadPartHook = func(key, uploadID string, partNumber int32, attempt int) error {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if arrived.Add(1) == 8 {
			closeOnce.Do(func() { close(allEight) })
		}
		select {
		case <-allEight:
		case <-time.After(2 * time.Second):
			return errors.New("timed out waiting for 8 concurrent UploadPart calls")
		}
		return nil
	}

	tm := NewTransferManagerWithConcurrency(fake, partSize, 8, nil)
	if tm.Concurrency() != 8 {
		t.Fatalf("tm.Concurrency()=%d, want 8", tm.Concurrency())
	}

	if err := tm.UploadFile(context.Background(), localPath, "sync-relay/files/concurrent.bin", shaHex, 1769000000, nil); err != nil {
		t.Fatalf("UploadFile failed: %v", err)
	}
	if maxInFlight.Load() != 8 {
		t.Fatalf("max concurrent UploadPart calls=%d, want 8", maxInFlight.Load())
	}
}

func TestFormatAndParseSegmentRelPath(t *testing.T) {
	rel := "movies/demo.mkv"
	formatted := FormatSegmentRelPath(rel, 2, 5)
	want := "movies/demo.mkv.r2seg.000002_of_000005"
	if formatted != want {
		t.Fatalf("FormatSegmentRelPath=%q, want %q", formatted, want)
	}
	logical, idx, total, ok := ParseSegmentRelPath(formatted)
	if !ok || logical != rel || idx != 2 || total != 5 {
		t.Fatalf("ParseSegmentRelPath(%q)=(%q, %d, %d, %v), want (%q, 2, 5, true)", formatted, logical, idx, total, ok, rel)
	}
	for _, nonSeg := range []string{
		"movies/demo.mkv",
		"movies/demo.mkv.r2seg.000000_of_000003",
		"movies/demo.mkv.r2seg.000004_of_000003",
		".r2seg.000001_of_000003",
		"movies/demo.mkv.r2seg.1_of_3",
		"movies/demo.mkv.r2seg.abcdef_of_000003",
		"dir/.r2seg.000001_of_000002",
		`dir\.r2seg.000001_of_000002`,
	} {
		if _, _, _, ok := ParseSegmentRelPath(nonSeg); ok {
			t.Fatalf("expected ParseSegmentRelPath(%q) ok=false", nonSeg)
		}
	}
}

func TestSegmentedUploadAndDirectToPartAssembly(t *testing.T) {
	srcDir := t.TempDir()
	syncRoot := t.TempDir()
	fake := newFakeRawS3()
	tm := NewTransferManagerWithConcurrency(fake, 1024, 4, nil)

	payload, totalSHA := deterministicBytes(3200, 61)
	srcPath := filepath.Join(srcDir, "huge.bin")
	if err := os.WriteFile(srcPath, payload, 0o600); err != nil {
		t.Fatalf("write source file: %v", err)
	}

	const origMtime int64 = 1769123456
	const logicalRel = "archive/huge.bin"
	const sessionID = "sess-3200-abc"
	segments := []struct {
		index  int
		offset int64
		length int64
	}{
		{index: 1, offset: 0, length: 1200},
		{index: 2, offset: 1200, length: 1200},
		{index: 3, offset: 2400, length: 800},
	}

	dstPath := filepath.Join(syncRoot, "archive", "huge.bin")
	partPath := dstPath + ".r2sync.part"
	metaPath := dstPath + ".r2sync.part.meta"

	for _, seg := range segments {
		segSHA, err := ComputeSectionSHA256(context.Background(), srcPath, seg.offset, seg.length, nil)
		if err != nil {
			t.Fatalf("ComputeSectionSHA256(seg %d): %v", seg.index, err)
		}
		segRel := FormatSegmentRelPath(logicalRel, seg.index, len(segments))
		segKey := "sync-relay/files/" + segRel

		if err := tm.UploadSection(context.Background(), srcPath, segKey, SegmentUploadSpec{
			SessionID:    sessionID,
			SegmentIndex: seg.index,
			SegmentTotal: len(segments),
			Offset:       seg.offset,
			Length:       seg.length,
			SegmentSHA:   segSHA,
			TotalSize:    int64(len(payload)),
			TotalSHA:     totalSHA,
			MtimeUnix:    origMtime,
		}, nil); err != nil {
			t.Fatalf("UploadSection(seg %d): %v", seg.index, err)
		}

		// Ensure no local slice temporary files were created in srcDir.
		entries, err := os.ReadDir(srcDir)
		if err != nil || len(entries) != 1 || entries[0].Name() != "huge.bin" {
			t.Fatalf("expected zero local slice files in srcDir, got %+v (err=%v)", entries, err)
		}

		// Verify R2 holds only this one segment.
		if len(fake.objects) != 1 {
			t.Fatalf("expected exactly 1 object in R2 during seg %d relay, got %d", seg.index, len(fake.objects))
		}

		listed, _, err := tm.ListObjects(context.Background(), "sync-relay/files/")
		if err != nil || len(listed) != 1 {
			t.Fatalf("ListObjects(seg %d)=(%+v, err=%v)", seg.index, listed, err)
		}
		if listed[0].RelPath != logicalRel || listed[0].SegmentIndex != seg.index || listed[0].SegmentTotal != len(segments) {
			t.Fatalf("unexpected listed segment meta: %+v", listed[0])
		}

		res, err := tm.DownloadObjectAndCleanup(context.Background(), listed[0], syncRoot, nil)
		if err != nil {
			t.Fatalf("DownloadObjectAndCleanup(seg %d): %v", seg.index, err)
		}
		if !res.Segmented || res.LogicalRelPath != logicalRel || res.SegmentIndex != seg.index || res.SegmentTotal != len(segments) {
			t.Fatalf("unexpected DownloadResult for seg %d: %+v", seg.index, res)
		}
		if len(fake.objects) != 0 {
			t.Fatalf("expected R2 segment %d deleted after download, remaining=%d", seg.index, len(fake.objects))
		}

		if seg.index < len(segments) {
			if res.Finalized {
				t.Fatalf("seg %d must not finalize destination file yet", seg.index)
			}
			if _, err := os.Stat(dstPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("final dstPath must not exist after seg %d, err=%v", seg.index, err)
			}
			partInfo, err := os.Stat(partPath)
			wantPartSize := seg.offset + seg.length
			if err != nil || partInfo.Size() != wantPartSize {
				t.Fatalf("after seg %d, .r2sync.part size=%v (err=%v), want %d", seg.index, partInfo, err, wantPartSize)
			}
		} else {
			if !res.Finalized || res.DestPath != dstPath || res.FinalSize != int64(len(payload)) || res.FinalSHA256 != totalSHA {
				t.Fatalf("final DownloadResult mismatch: %+v", res)
			}
			gotBytes, err := os.ReadFile(dstPath)
			if err != nil || !bytes.Equal(gotBytes, payload) {
				t.Fatalf("assembled file mismatch (len=%d, err=%v)", len(gotBytes), err)
			}
			st, err := os.Stat(dstPath)
			if err != nil || st.ModTime().Unix() != origMtime {
				t.Fatalf("expected assembled mtime=%d, got %v (err=%v)", origMtime, st, err)
			}
			if _, err := os.Stat(partPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf(".r2sync.part must be removed after finalization, err=%v", err)
			}
			if _, err := os.Stat(metaPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf(".r2sync.part.meta must be removed after finalization, err=%v", err)
			}
		}
	}
}

func TestDownloadSegmentRollbackAndIdempotentCleanup(t *testing.T) {
	srcDir := t.TempDir()
	syncRoot := t.TempDir()
	fake := newFakeRawS3()
	tm := NewTransferManagerWithConcurrency(fake, 1024, 4, nil)

	payload, totalSHA := deterministicBytes(3200, 88)
	srcPath := filepath.Join(srcDir, "video.bin")
	if err := os.WriteFile(srcPath, payload, 0o600); err != nil {
		t.Fatalf("write source file: %v", err)
	}

	const (
		logicalRel = "video.bin"
		sessionID  = "sess-rollback-1"
		origMtime  = int64(1769222333)
	)
	seg1SHA, err := ComputeSectionSHA256(context.Background(), srcPath, 0, 1200, nil)
	if err != nil {
		t.Fatalf("ComputeSectionSHA256 seg1: %v", err)
	}
	seg2SHA, err := ComputeSectionSHA256(context.Background(), srcPath, 1200, 1200, nil)
	if err != nil {
		t.Fatalf("ComputeSectionSHA256 seg2: %v", err)
	}

	seg1Key := "sync-relay/files/" + FormatSegmentRelPath(logicalRel, 1, 3)
	seg2Key := "sync-relay/files/" + FormatSegmentRelPath(logicalRel, 2, 3)

	// Upload and download segment 1 normally.
	if err := tm.UploadSection(context.Background(), srcPath, seg1Key, SegmentUploadSpec{
		SessionID:    sessionID,
		SegmentIndex: 1,
		SegmentTotal: 3,
		Offset:       0,
		Length:       1200,
		SegmentSHA:   seg1SHA,
		TotalSize:    3200,
		TotalSHA:     totalSHA,
		MtimeUnix:    origMtime,
	}, nil); err != nil {
		t.Fatalf("UploadSection seg1: %v", err)
	}
	seg1Meta, ok, err := tm.HeadObject(context.Background(), seg1Key)
	if err != nil || !ok {
		t.Fatalf("HeadObject seg1=(%v, %v)", ok, err)
	}
	if _, err := tm.DownloadObjectAndCleanup(context.Background(), seg1Meta, syncRoot, nil); err != nil {
		t.Fatalf("DownloadObjectAndCleanup seg1: %v", err)
	}

	// Simulate crash right before DeleteObject on segment 1: put segment 1 back on R2
	// while .r2sync.part (1200 B valid) and .meta (CompletedSegments: 1) remain on disk.
	fake.objects[seg1Key] = &fakeStoredObject{
		data: append([]byte(nil), payload[:1200]...),
		metadata: map[string]string{
			"sha256":       seg1SHA,
			"size":         "1200",
			"mtime":        strconv.FormatInt(origMtime, 10),
			"seg-id":       sessionID,
			"seg-index":    "1",
			"seg-total":    "3",
			"seg-offset":   "0",
			"total-size":   "3200",
			"total-sha256": totalSHA,
		},
	}
	beforeRanges := len(fake.getRangeCalls)
	beforeDeletes := fake.deleteObjectCalls
	res, err := tm.DownloadObjectAndCleanup(context.Background(), seg1Meta, syncRoot, nil)
	if err != nil {
		t.Fatalf("idempotent cleanup of seg1 failed: %v", err)
	}
	if res.Finalized {
		t.Fatal("seg1 idempotent cleanup must not finalize")
	}
	if len(fake.getRangeCalls) != beforeRanges {
		t.Fatalf("idempotent cleanup must verify local .r2sync.part without re-downloading ranges; extra calls=%d", len(fake.getRangeCalls)-beforeRanges)
	}
	if fake.deleteObjectCalls != beforeDeletes+1 {
		t.Fatalf("expected DeleteObject called for seg1 idempotent cleanup")
	}
	if _, stillOnR2 := fake.objects[seg1Key]; stillOnR2 {
		t.Fatal("seg1 must be removed from R2 after idempotent cleanup")
	}

	// Upload segment 2, then corrupt its bytes on R2.
	if err := tm.UploadSection(context.Background(), srcPath, seg2Key, SegmentUploadSpec{
		SessionID:    sessionID,
		SegmentIndex: 2,
		SegmentTotal: 3,
		Offset:       1200,
		Length:       1200,
		SegmentSHA:   seg2SHA,
		TotalSize:    3200,
		TotalSHA:     totalSHA,
		MtimeUnix:    origMtime,
	}, nil); err != nil {
		t.Fatalf("UploadSection seg2: %v", err)
	}
	fake.objects[seg2Key].data[500] ^= 0xff

	seg2Meta, ok, err := tm.HeadObject(context.Background(), seg2Key)
	if err != nil || !ok {
		t.Fatalf("HeadObject seg2=(%v, %v)", ok, err)
	}
	beforeSeg2Deletes := fake.deleteObjectCalls
	if _, err := tm.DownloadObjectAndCleanup(context.Background(), seg2Meta, syncRoot, nil); err == nil {
		t.Fatal("expected corrupted seg2 download to fail checksum")
	}

	partPath := filepath.Join(syncRoot, logicalRel+".r2sync.part")
	partBytes, err := os.ReadFile(partPath)
	if err != nil {
		t.Fatalf("read .r2sync.part after seg2 rollback: %v", err)
	}
	if len(partBytes) != 1200 || !bytes.Equal(partBytes, payload[:1200]) {
		t.Fatalf("expected .r2sync.part truncated back to exact seg1 1200 B intact, got %d B", len(partBytes))
	}
	if fake.deleteObjectCalls != beforeSeg2Deletes {
		t.Fatal("corrupted seg2 must NOT be deleted from R2")
	}
	if _, stillOnR2 := fake.objects[seg2Key]; !stillOnR2 {
		t.Fatal("corrupted seg2 must remain on R2")
	}
}

type deleteFailRawS3 struct {
	*fakeRawS3
	failDelete atomic.Bool
}

func (d *deleteFailRawS3) DeleteObject(ctx context.Context, key string) error {
	if d.failDelete.Load() {
		return errors.New("simulated transient DeleteObject error")
	}
	return d.fakeRawS3.DeleteObject(ctx, key)
}

func TestFinalSegmentPostRenameDeleteFailureAndContiguity(t *testing.T) {
	t.Run("final_segment_delete_failure_recovers_with_finalized_meta_and_without_meta", func(t *testing.T) {
		srcDir := t.TempDir()
		syncRoot := t.TempDir()
		baseFake := newFakeRawS3()
		fake := &deleteFailRawS3{fakeRawS3: baseFake}
		tm := NewTransferManagerWithConcurrency(fake, 1024, 4, nil)

		payload, totalSHA := deterministicBytes(2400, 55)
		srcPath := filepath.Join(srcDir, "movie.bin")
		if err := os.WriteFile(srcPath, payload, 0o600); err != nil {
			t.Fatalf("write source: %v", err)
		}

		const (
			logicalRel = "sub/movie.bin"
			sessionID  = "sess-final-retry-1"
			origMtime  = int64(1769333444)
		)
		seg1SHA, err := ComputeSectionSHA256(context.Background(), srcPath, 0, 1200, nil)
		if err != nil {
			t.Fatalf("seg1 sha: %v", err)
		}
		seg2SHA, err := ComputeSectionSHA256(context.Background(), srcPath, 1200, 1200, nil)
		if err != nil {
			t.Fatalf("seg2 sha: %v", err)
		}
		seg1Key := "sync-relay/files/" + FormatSegmentRelPath(logicalRel, 1, 2)
		seg2Key := "sync-relay/files/" + FormatSegmentRelPath(logicalRel, 2, 2)

		// Upload and download segment 1/2 normally.
		if err := tm.UploadSection(context.Background(), srcPath, seg1Key, SegmentUploadSpec{
			SessionID: sessionID, SegmentIndex: 1, SegmentTotal: 2,
			Offset: 0, Length: 1200, SegmentSHA: seg1SHA,
			TotalSize: 2400, TotalSHA: totalSHA, MtimeUnix: origMtime,
		}, nil); err != nil {
			t.Fatalf("upload seg1: %v", err)
		}
		seg1Meta, ok, err := tm.HeadObject(context.Background(), seg1Key)
		if err != nil || !ok {
			t.Fatalf("head seg1=(%v, %v)", ok, err)
		}
		if _, err := tm.DownloadObjectAndCleanup(context.Background(), seg1Meta, syncRoot, nil); err != nil {
			t.Fatalf("download seg1: %v", err)
		}

		// Upload segment 2/2 and fail DeleteObject after os.Rename.
		if err := tm.UploadSection(context.Background(), srcPath, seg2Key, SegmentUploadSpec{
			SessionID: sessionID, SegmentIndex: 2, SegmentTotal: 2,
			Offset: 1200, Length: 1200, SegmentSHA: seg2SHA,
			TotalSize: 2400, TotalSHA: totalSHA, MtimeUnix: origMtime,
		}, nil); err != nil {
			t.Fatalf("upload seg2: %v", err)
		}
		seg2Meta, ok, err := tm.HeadObject(context.Background(), seg2Key)
		if err != nil || !ok {
			t.Fatalf("head seg2=(%v, %v)", ok, err)
		}

		fake.failDelete.Store(true)
		if _, err := tm.DownloadObjectAndCleanup(context.Background(), seg2Meta, syncRoot, nil); err == nil {
			t.Fatal("expected DeleteObject error on final segment 2/2")
		}

		dstPath := filepath.Join(syncRoot, "sub", "movie.bin")
		partPath := dstPath + ".r2sync.part"
		metaPath := dstPath + ".r2sync.part.meta"

		if _, err := os.Stat(partPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected .r2sync.part renamed away, stat err=%v", err)
		}
		gotDst, err := os.ReadFile(dstPath)
		if err != nil || !bytes.Equal(gotDst, payload) {
			t.Fatalf("expected assembled dstPath intact (err=%v, len=%d)", err, len(gotDst))
		}
		pm, hasMeta := readPartMeta(metaPath)
		if !hasMeta || !pm.Finalized || pm.CompletedBytes != 2400 {
			t.Fatalf("expected finalized meta preserved while DeleteObject failed, got hasMeta=%v pm=%+v", hasMeta, pm)
		}
		if _, exists := baseFake.objects[seg2Key]; !exists {
			t.Fatal("expected seg2 still on R2 after failed DeleteObject")
		}

		// Retry 1: with finalized meta present.
		fake.failDelete.Store(false)
		rangesBefore := len(baseFake.getRangeCalls)
		res, err := tm.DownloadObjectAndCleanup(context.Background(), seg2Meta, syncRoot, nil)
		if err != nil {
			t.Fatalf("retry final segment with finalized meta failed: %v", err)
		}
		if !res.Finalized || res.DestPath != dstPath || res.FinalSize != 2400 || res.FinalSHA256 != totalSHA {
			t.Fatalf("unexpected recovery DownloadResult: %+v", res)
		}
		if len(baseFake.getRangeCalls) != rangesBefore {
			t.Fatalf("recovery must not re-download ranges; extra=%d", len(baseFake.getRangeCalls)-rangesBefore)
		}
		if _, exists := baseFake.objects[seg2Key]; exists {
			t.Fatal("expected seg2 deleted from R2 on retry")
		}
		if _, err := os.Stat(metaPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected metaPath removed after DeleteObject succeeded, err=%v", err)
		}

		// Retry 2: simulate !hasMeta (meta also gone while seg2 stayed on R2 and dstPath exists).
		baseFake.objects[seg2Key] = &fakeStoredObject{
			data: append([]byte(nil), payload[1200:]...),
			metadata: map[string]string{
				"sha256":       seg2SHA,
				"size":         "1200",
				"mtime":        strconv.FormatInt(origMtime, 10),
				"seg-id":       sessionID,
				"seg-index":    "2",
				"seg-total":    "2",
				"seg-offset":   "1200",
				"total-size":   "2400",
				"total-sha256": totalSHA,
			},
		}
		rangesBefore = len(baseFake.getRangeCalls)
		res2, err := tm.DownloadObjectAndCleanup(context.Background(), seg2Meta, syncRoot, nil)
		if err != nil {
			t.Fatalf("retry final segment without meta failed: %v", err)
		}
		if !res2.Finalized || res2.FinalSize != 2400 || res2.FinalSHA256 != totalSHA {
			t.Fatalf("unexpected no-meta recovery DownloadResult: %+v", res2)
		}
		if len(baseFake.getRangeCalls) != rangesBefore {
			t.Fatalf("no-meta recovery must not re-download ranges; extra=%d", len(baseFake.getRangeCalls)-rangesBefore)
		}
		if _, exists := baseFake.objects[seg2Key]; exists {
			t.Fatal("expected seg2 deleted from R2 after no-meta recovery")
		}
	})

	t.Run("non_contiguous_segment_offset_and_bad_final_segment_bounds_rejected", func(t *testing.T) {
		srcDir := t.TempDir()
		syncRoot := t.TempDir()
		fake := newFakeRawS3()
		tm := NewTransferManagerWithConcurrency(fake, 1024, 4, nil)

		payload, totalSHA := deterministicBytes(3200, 99)
		srcPath := filepath.Join(srcDir, "contig.bin")
		if err := os.WriteFile(srcPath, payload, 0o600); err != nil {
			t.Fatalf("write source: %v", err)
		}
		const (
			logicalRel = "contig.bin"
			sessionID  = "sess-contig-1"
			origMtime  = int64(1769444555)
		)
		seg1SHA, _ := ComputeSectionSHA256(context.Background(), srcPath, 0, 1200, nil)
		seg1Key := "sync-relay/files/" + FormatSegmentRelPath(logicalRel, 1, 3)
		if err := tm.UploadSection(context.Background(), srcPath, seg1Key, SegmentUploadSpec{
			SessionID: sessionID, SegmentIndex: 1, SegmentTotal: 3,
			Offset: 0, Length: 1200, SegmentSHA: seg1SHA,
			TotalSize: 3200, TotalSHA: totalSHA, MtimeUnix: origMtime,
		}, nil); err != nil {
			t.Fatalf("upload seg1: %v", err)
		}
		seg1Meta, _, _ := tm.HeadObject(context.Background(), seg1Key)
		if _, err := tm.DownloadObjectAndCleanup(context.Background(), seg1Meta, syncRoot, nil); err != nil {
			t.Fatalf("download seg1: %v", err)
		}

		// Segment 2/3 with overlapping offset 1000 != CompletedBytes (1200) must be rejected.
		badSeg2Key := "sync-relay/files/" + FormatSegmentRelPath(logicalRel, 2, 3)
		badSeg2Data := payload[1000:2200]
		badSeg2Sum := sha256.Sum256(badSeg2Data)
		fake.objects[badSeg2Key] = &fakeStoredObject{
			data: badSeg2Data,
			metadata: map[string]string{
				"sha256":       hex.EncodeToString(badSeg2Sum[:]),
				"size":         "1200",
				"mtime":        strconv.FormatInt(origMtime, 10),
				"seg-id":       sessionID,
				"seg-index":    "2",
				"seg-total":    "3",
				"seg-offset":   "1000",
				"total-size":   "3200",
				"total-sha256": totalSHA,
			},
		}
		badSeg2Meta, _, _ := tm.HeadObject(context.Background(), badSeg2Key)
		if _, err := tm.DownloadObjectAndCleanup(context.Background(), badSeg2Meta, syncRoot, nil); err == nil || !strings.Contains(err.Error(), "non-contiguous") {
			t.Fatalf("expected non-contiguous segment error, got %v", err)
		}

		// Final segment 3/3 where offset+size != totalSize must be rejected.
		badSeg3Key := "sync-relay/files/" + FormatSegmentRelPath(logicalRel, 3, 3)
		badSeg3Data := payload[2400:3100]
		badSeg3Sum := sha256.Sum256(badSeg3Data)
		fake.objects[badSeg3Key] = &fakeStoredObject{
			data: badSeg3Data,
			metadata: map[string]string{
				"sha256":       hex.EncodeToString(badSeg3Sum[:]),
				"size":         "700",
				"mtime":        strconv.FormatInt(origMtime, 10),
				"seg-id":       sessionID,
				"seg-index":    "3",
				"seg-total":    "3",
				"seg-offset":   "2400",
				"total-size":   "3200",
				"total-sha256": totalSHA,
			},
		}
		badSeg3Meta, _, _ := tm.HeadObject(context.Background(), badSeg3Key)
		if _, err := tm.DownloadObjectAndCleanup(context.Background(), badSeg3Meta, syncRoot, nil); err == nil || !strings.Contains(err.Error(), "!= totalSize") {
			t.Fatalf("expected final segment bounds error, got %v", err)
		}
	})
}

type partSizeRecordingRawS3 struct {
	*fakeRawS3
	partMu    sync.Mutex
	partSizes map[int32]int64
}

func (r *partSizeRecordingRawS3) UploadPart(ctx context.Context, key, uploadID string, partNumber int32, body io.Reader, size int64) (string, error) {
	r.partMu.Lock()
	if r.partSizes == nil {
		r.partSizes = make(map[int32]int64)
	}
	r.partSizes[partNumber] = size
	r.partMu.Unlock()
	return r.fakeRawS3.UploadPart(ctx, key, uploadID, partNumber, body, size)
}

func TestResolvePartSizeConfigAndFixed64MiB(t *testing.T) {
	if MinPartSizeMB != 5 || MaxPartSizeMB != 512 {
		t.Fatalf("unexpected r2 part size bounds: min=%d max=%d", MinPartSizeMB, MaxPartSizeMB)
	}

	resolveCases := []struct {
		in        int
		wantBytes int64
		wantFixed bool
	}{
		{0, PartSizeBytes, false},
		{-5, PartSizeBytes, false},
		{3, 5 * 1024 * 1024, true},
		{5, 5 * 1024 * 1024, true},
		{64, 64 * 1024 * 1024, true},
		{512, 512 * 1024 * 1024, true},
		{999, 512 * 1024 * 1024, true},
	}
	for _, tc := range resolveCases {
		gotBytes, gotFixed := ResolvePartSizeConfig(tc.in)
		if gotBytes != tc.wantBytes || gotFixed != tc.wantFixed {
			t.Fatalf("ResolvePartSizeConfig(%d) = (%d, %v), want (%d, %v)",
				tc.in, gotBytes, gotFixed, tc.wantBytes, tc.wantFixed)
		}
	}

	// Verify FixedPartSize() getter across constructors.
	if tmDefault := NewTransferManagerWithConcurrency(newFakeRawS3(), PartSizeBytes, 8, nil); tmDefault.FixedPartSize() {
		t.Fatal("expected NewTransferManagerWithConcurrency(..., PartSizeBytes, ...) FixedPartSize() == false")
	}
	if tmByteOverride := NewTransferManagerWithConcurrency(newFakeRawS3(), 1024, 8, nil); !tmByteOverride.FixedPartSize() {
		t.Fatal("expected NewTransferManagerWithConcurrency(..., 1024, ...) FixedPartSize() == true")
	}

	// 1. 128 MiB payload at concurrency = 8:
	//    - Auto (partSizeMB = 0): adaptive 16 MiB -> 8 parts
	//    - Fixed 64 MiB (partSizeMB = 64): fixed 64 MiB -> 2 parts
	dir := t.TempDir()
	const size128MiB = 128 * 1024 * 1024
	buf128 := make([]byte, size128MiB)
	buf128[0] = 0xAA
	buf128[size128MiB/2] = 0x55
	buf128[size128MiB-1] = 0xEE
	sum128 := sha256.Sum256(buf128)
	sha128 := hex.EncodeToString(sum128[:])

	path128 := filepath.Join(dir, "payload128.bin")
	if err := os.WriteFile(path128, buf128, 0o600); err != nil {
		t.Fatalf("write 128 MiB file: %v", err)
	}
	buf128 = nil // release slice so fakeRawS3 doesn't hold extra copy

	{
		recAuto := &partSizeRecordingRawS3{fakeRawS3: newFakeRawS3()}
		tmAuto := NewTransferManagerForConfig(recAuto, 0, 8, nil)
		if tmAuto.FixedPartSize() || tmAuto.PartSize() != PartSizeBytes {
			t.Fatalf("tmAuto FixedPartSize=%v PartSize=%d, want false / %d", tmAuto.FixedPartSize(), tmAuto.PartSize(), PartSizeBytes)
		}
		if err := tmAuto.UploadFile(context.Background(), path128, "sync-relay/files/auto128.bin", sha128, 1770000000, nil); err != nil {
			t.Fatalf("tmAuto.UploadFile(128 MiB) failed: %v", err)
		}
		if recAuto.uploadPartCalls != 8 {
			t.Fatalf("auto (partSizeMB=0, concurrency=8) UploadPart calls=%d, want 8 (16 MiB parts)", recAuto.uploadPartCalls)
		}
		for p := int32(1); p <= 8; p++ {
			if recAuto.partSizes[p] != 16*1024*1024 {
				t.Fatalf("auto part %d size=%d, want %d", p, recAuto.partSizes[p], 16*1024*1024)
			}
		}
	}

	{
		recFixed64 := &partSizeRecordingRawS3{fakeRawS3: newFakeRawS3()}
		tmFixed64 := NewTransferManagerForConfig(recFixed64, 64, 8, nil)
		if !tmFixed64.FixedPartSize() || tmFixed64.PartSize() != 64*1024*1024 {
			t.Fatalf("tmFixed64 FixedPartSize=%v PartSize=%d, want true / %d", tmFixed64.FixedPartSize(), tmFixed64.PartSize(), 64*1024*1024)
		}
		if err := tmFixed64.UploadFile(context.Background(), path128, "sync-relay/files/fixed64.bin", sha128, 1770000000, nil); err != nil {
			t.Fatalf("tmFixed64.UploadFile(128 MiB) failed: %v", err)
		}
		if recFixed64.uploadPartCalls != 2 {
			t.Fatalf("fixed 64 MiB (partSizeMB=64, concurrency=8) UploadPart calls=%d, want 2 (64 MiB parts)", recFixed64.uploadPartCalls)
		}
		for p := int32(1); p <= 2; p++ {
			if recFixed64.partSizes[p] != 64*1024*1024 {
				t.Fatalf("fixed64 part %d size=%d, want %d", p, recFixed64.partSizes[p], 64*1024*1024)
			}
		}
	}
	_ = os.Remove(path128)

	// 2. Fixed 5 MiB (partSizeMB = 5, concurrency = 4) on a 12 MiB file:
	//    - Upload: 3 parts (5 MiB, 5 MiB, 2 MiB)
	//    - Download: 3 GetRange calls (5 MiB, 5 MiB, 2 MiB)
	const (
		fiveMiB   = 5 * 1024 * 1024
		twoMiB    = 2 * 1024 * 1024
		twelveMiB = 12 * 1024 * 1024
	)
	buf12, sha12 := deterministicBytes(twelveMiB, 71)
	path12 := filepath.Join(dir, "payload12.bin")
	if err := os.WriteFile(path12, buf12, 0o600); err != nil {
		t.Fatalf("write 12 MiB file: %v", err)
	}

	rec5 := &partSizeRecordingRawS3{fakeRawS3: newFakeRawS3()}
	tm5 := NewTransferManagerForConfig(rec5, 5, 4, nil)
	if !tm5.FixedPartSize() || tm5.PartSize() != fiveMiB {
		t.Fatalf("tm5 FixedPartSize=%v PartSize=%d, want true / %d", tm5.FixedPartSize(), tm5.PartSize(), fiveMiB)
	}
	const key12 = "sync-relay/files/twelve.bin"
	if err := tm5.UploadFile(context.Background(), path12, key12, sha12, 1770000123, nil); err != nil {
		t.Fatalf("tm5.UploadFile(12 MiB) failed: %v", err)
	}
	if rec5.uploadPartCalls != 3 {
		t.Fatalf("5 MiB on 12 MiB UploadPart calls=%d, want 3", rec5.uploadPartCalls)
	}
	wantPartSizes := map[int32]int64{1: fiveMiB, 2: fiveMiB, 3: twoMiB}
	for p, wantSz := range wantPartSizes {
		if rec5.partSizes[p] != wantSz {
			t.Fatalf("upload part %d size=%d, want %d", p, rec5.partSizes[p], wantSz)
		}
	}

	dlRoot := filepath.Join(dir, "downloads")
	dlObj := ObjectMeta{
		Key:       key12,
		RelPath:   "twelve.bin",
		Size:      twelveMiB,
		SHA256:    sha12,
		OrigMtime: 1770000123,
	}
	dstPath, err := tm5.DownloadAndCleanup(context.Background(), dlObj, dlRoot, nil)
	if err != nil {
		t.Fatalf("tm5.DownloadAndCleanup(12 MiB) failed: %v", err)
	}
	gotDL, err := os.ReadFile(dstPath)
	if err != nil || !bytes.Equal(gotDL, buf12) {
		t.Fatalf("downloaded 12 MiB payload mismatch: err=%v len=%d", err, len(gotDL))
	}
	wantRanges := []rangeCall{
		{key: key12, offset: 0, length: fiveMiB},
		{key: key12, offset: fiveMiB, length: fiveMiB},
		{key: key12, offset: 2 * fiveMiB, length: twoMiB},
	}
	if len(rec5.getRangeCalls) != len(wantRanges) {
		t.Fatalf("GetRange call count=%d, want %d (%+v)", len(rec5.getRangeCalls), len(wantRanges), rec5.getRangeCalls)
	}
	for i, wantRC := range wantRanges {
		if rec5.getRangeCalls[i] != wantRC {
			t.Fatalf("GetRange[%d]=%+v, want %+v", i, rec5.getRangeCalls[i], wantRC)
		}
	}
}

func TestEffectiveFixedUploadPartSize10000PartsClamp(t *testing.T) {
	const (
		sixtyGiB = int64(60) * 1024 * 1024 * 1024
		fiveMiB  = int64(5) * 1024 * 1024
		sevenMiB = int64(7) * 1024 * 1024
	)
	got60GiB := EffectiveFixedUploadPartSize(sixtyGiB, fiveMiB)
	if got60GiB != sevenMiB {
		t.Fatalf("EffectiveFixedUploadPartSize(60 GiB, 5 MiB) = %d, want %d (7 MiB)", got60GiB, sevenMiB)
	}
	if parts := ceilDiv(sixtyGiB, got60GiB); parts > maxMultipartParts {
		t.Fatalf("clamped part count=%d exceeds %d", parts, maxMultipartParts)
	}

	if gotSmall := EffectiveFixedUploadPartSize(5000, 1024); gotSmall != 1024 {
		t.Fatalf("EffectiveFixedUploadPartSize(5000, 1024) = %d, want 1024", gotSmall)
	}
}
