package r2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultPrefix          = "sync-relay/"
	defaultRetryBackoff    = 150 * time.Millisecond
	downloadStreamBufBytes = 256 * 1024
	maxMultipartParts      = 10000
)

type partMeta struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// TransferManager coordinates streaming multipart uploads, resumable range downloads,
// stale multipart cleanup, remote ledger I/O, and Class A/B operation accounting.
type TransferManager struct {
	raw          RawS3API
	partSize     int64
	onOps        OpsCounterFunc
	retryBackoff time.Duration
}

// NewTransferManager creates a TransferManager with the given RawS3API, chunk size, and ops counter.
func NewTransferManager(raw RawS3API, partSize int64, onOps OpsCounterFunc) *TransferManager {
	if partSize <= 0 {
		partSize = PartSizeBytes
	}
	return &TransferManager{
		raw:          raw,
		partSize:     partSize,
		onOps:        onOps,
		retryBackoff: defaultRetryBackoff,
	}
}

// Raw returns the underlying RawS3API used by this TransferManager.
func (m *TransferManager) Raw() RawS3API {
	return m.raw
}

// PartSize returns the configured multipart and HTTP Range chunk size in bytes.
func (m *TransferManager) PartSize() int64 {
	return m.partSize
}

func (m *TransferManager) recordOps(classA, classB int64) {
	if m.onOps != nil && (classA > 0 || classB > 0) {
		m.onOps(classA, classB)
	}
}

// UploadFile uploads localPath to R2 key using PutSingle when size <= partSize, or a 3-worker
// concurrent multipart upload with per-part retries and automatic AbortMultipart on error/cancel.
func (m *TransferManager) UploadFile(
	ctx context.Context,
	localPath, key, sha256Hex string,
	mtimeUnix int64,
	onProgress func(ProgressEvent),
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.raw == nil {
		return errors.New("raw S3 client is nil")
	}

	cleanKey := normalizeObjectKey(key)
	if cleanKey == "" {
		return errors.New("remote object key is empty")
	}

	f, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("open local file %q: %w", localPath, err)
	}
	defer func() {
		_ = f.Close()
	}()

	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat local file %q: %w", localPath, err)
	}
	if info.IsDir() {
		return fmt.Errorf("cannot upload directory %q", localPath)
	}

	fileSize := info.Size()
	if mtimeUnix <= 0 {
		mtimeUnix = info.ModTime().Unix()
	}

	cleanSHA := strings.ToLower(strings.TrimSpace(sha256Hex))
	if cleanSHA == "" {
		computed, _, err := ComputeFileSHA256(ctx, localPath, nil)
		if err != nil {
			return fmt.Errorf("compute sha256 for %q: %w", localPath, err)
		}
		cleanSHA = computed
	}

	metadata := map[string]string{
		"sha256": cleanSHA,
		"size":   strconv.FormatInt(fileSize, 10),
		"mtime":  strconv.FormatInt(mtimeUnix, 10),
	}

	var progMu sync.Mutex
	emitProgress := func(done int64) {
		if onProgress == nil {
			return
		}
		if done < 0 {
			done = 0
		}
		if done > fileSize {
			done = fileSize
		}
		progMu.Lock()
		onProgress(ProgressEvent{
			Stage:      "uploading",
			BytesDone:  done,
			BytesTotal: fileSize,
		})
		progMu.Unlock()
	}

	emitProgress(0)

	// Single-part upload for files <= partSize (including 0 B and exact partSize).
	if fileSize <= m.partSize {
		m.recordOps(1, 0)
		if fileSize == 0 {
			if err := m.raw.PutSingle(ctx, cleanKey, bytes.NewReader(nil), 0, metadata); err != nil {
				return fmt.Errorf("put empty object %q: %w", cleanKey, err)
			}
			return nil
		}

		var totalDone atomic.Int64
		prs := newProgressReadSeeker(io.NewSectionReader(f, 0, fileSize), &totalDone, emitProgress)
		if err := m.raw.PutSingle(ctx, cleanKey, prs, fileSize, metadata); err != nil {
			return fmt.Errorf("put single object %q: %w", cleanKey, err)
		}
		emitProgress(fileSize)
		return nil
	}

	// Multipart upload for files > partSize.
	numParts64 := (fileSize + m.partSize - 1) / m.partSize
	if numParts64 > maxMultipartParts {
		return fmt.Errorf("file size %d exceeds %d parts at partSize %d", fileSize, maxMultipartParts, m.partSize)
	}
	numParts := int(numParts64)

	m.recordOps(1, 0)
	uploadID, err := m.raw.CreateMultipart(ctx, cleanKey, metadata)
	if err != nil {
		return fmt.Errorf("create multipart upload for %q: %w", cleanKey, err)
	}

	completed := false
	defer func() {
		if !completed {
			abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			_ = m.raw.AbortMultipart(abortCtx, cleanKey, uploadID)
		}
	}()

	uploadCtx, cancelUpload := context.WithCancel(ctx)
	defer cancelUpload()

	workers := MultipartConcurrency
	if numParts < workers {
		workers = numParts
	}

	results := make([]CompletedPart, numParts)
	var (
		nextPartIdx atomic.Int32
		totalDone   atomic.Int64
		errMu       sync.Mutex
		firstErr    error
		wg          sync.WaitGroup
	)

	setErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancelUpload()
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if uploadCtx.Err() != nil {
					return
				}
				idx := int(nextPartIdx.Add(1) - 1)
				if idx >= numParts {
					return
				}

				partNum := int32(idx + 1)
				offset := int64(idx) * m.partSize
				partLen := m.partSize
				if rem := fileSize - offset; rem < partLen {
					partLen = rem
				}

				etag, err := m.uploadPartWithRetry(uploadCtx, f, cleanKey, uploadID, partNum, offset, partLen, &totalDone, emitProgress)
				if err != nil {
					setErr(err)
					return
				}
				results[idx] = CompletedPart{
					PartNumber: partNum,
					ETag:       etag,
				}
			}
		}()
	}

	wg.Wait()

	if firstErr != nil {
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].PartNumber < results[j].PartNumber
	})

	m.recordOps(1, 0)
	if err := m.raw.CompleteMultipart(ctx, cleanKey, uploadID, results); err != nil {
		return fmt.Errorf("complete multipart upload for %q: %w", cleanKey, err)
	}

	completed = true
	emitProgress(fileSize)
	return nil
}

func (m *TransferManager) uploadPartWithRetry(
	ctx context.Context,
	f *os.File,
	key, uploadID string,
	partNum int32,
	offset, partLen int64,
	totalDone *atomic.Int64,
	emitProgress func(int64),
) (string, error) {
	var lastErr error
	for attempt := 0; attempt <= MaxPartRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if attempt > 0 {
			if err := m.waitRetryBackoff(ctx, attempt); err != nil {
				return "", err
			}
		}

		section := io.NewSectionReader(f, offset, partLen)
		prs := newProgressReadSeeker(section, totalDone, emitProgress)
		m.recordOps(1, 0)
		etag, err := m.raw.UploadPart(ctx, key, uploadID, partNum, prs, partLen)
		if err == nil {
			return etag, nil
		}

		prs.Rollback()
		lastErr = err
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}

	return "", fmt.Errorf("upload part %d of %q failed after %d attempts: %w", partNum, key, MaxPartRetries+1, lastErr)
}

// DownloadAndCleanup downloads obj into syncRoot using resumable HTTP Range chunks into
// <dst>.r2sync.part (+ <dst>.r2sync.part.meta), closes file handles before verifying SHA-256
// and renaming onto dstPath, restores mtime, and calls DeleteObject on R2.
func (m *TransferManager) DownloadAndCleanup(
	ctx context.Context,
	obj ObjectMeta,
	syncRoot string,
	onProgress func(ProgressEvent),
) (string, error) {
	// Validate path traversal first before touching disk or R2.
	dstPath, err := resolveSafeDestPath(syncRoot, obj.RelPath)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if m.raw == nil {
		return "", errors.New("raw S3 client is nil")
	}

	cleanKey := normalizeObjectKey(obj.Key)
	if cleanKey == "" {
		return "", errors.New("remote object key is empty")
	}
	if obj.Size < 0 {
		return "", fmt.Errorf("invalid negative object size %d", obj.Size)
	}

	// Hydrate user metadata via HeadObject if obj came from ListObjectsV2 without SHA-256.
	if strings.TrimSpace(obj.SHA256) == "" {
		headMeta, exists, err := m.HeadObject(ctx, cleanKey)
		if err != nil {
			return "", fmt.Errorf("head object %q: %w", cleanKey, err)
		}
		if !exists {
			return "", fmt.Errorf("remote object %q: %w", cleanKey, ErrObjectNotFound)
		}
		obj.SHA256 = headMeta.SHA256
		obj.Size = headMeta.Size
		obj.OrigMtime = headMeta.OrigMtime
	}

	if obj.Size < 0 {
		return "", fmt.Errorf("invalid negative object size %d", obj.Size)
	}

	expectedSHA := strings.ToLower(strings.TrimSpace(obj.SHA256))
	if expectedSHA == "" {
		return "", fmt.Errorf("remote object %q is missing sha256 metadata", cleanKey)
	}

	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return "", fmt.Errorf("create destination directory for %q: %w", dstPath, err)
	}

	partPath := dstPath + ".r2sync.part"
	metaPath := dstPath + ".r2sync.part.meta"

	emit := func(stage string, done, total int64) {
		if onProgress != nil {
			onProgress(ProgressEvent{
				Stage:      stage,
				BytesDone:  done,
				BytesTotal: total,
			})
		}
	}

	if obj.Size == 0 {
		_ = os.Remove(metaPath)
		emit("downloading", 0, 0)

		if err := m.downloadZeroByteToPart(ctx, cleanKey, partPath); err != nil {
			return "", err
		}
	} else {
		resumeOffset := m.computeResumeOffset(partPath, metaPath, expectedSHA, obj.Size)
		if err := writePartMeta(metaPath, partMeta{SHA256: expectedSHA, Size: obj.Size}); err != nil {
			return "", fmt.Errorf("write part meta %q: %w", metaPath, err)
		}

		if err := m.downloadRangesToPart(ctx, cleanKey, partPath, resumeOffset, obj.Size, emit); err != nil {
			return "", err
		}
	}

	// File handle on partPath is strictly closed before SHA-256 verification and os.Rename.
	gotSHA, gotSize, err := ComputeFileSHA256(ctx, partPath, func(done, total int64) {
		emit("verifying", done, total)
	})
	if err != nil {
		return "", fmt.Errorf("verify downloaded part %q: %w", partPath, err)
	}

	if gotSize != obj.Size || !strings.EqualFold(gotSHA, expectedSHA) {
		_ = os.Remove(partPath)
		_ = os.Remove(metaPath)
		return "", fmt.Errorf(
			"sha256 checksum mismatch for %q: got (%s, %d B), want (%s, %d B)",
			obj.RelPath, gotSHA, gotSize, expectedSHA, obj.Size,
		)
	}

	if err := os.Rename(partPath, dstPath); err != nil {
		return "", fmt.Errorf("rename verified part %q to %q: %w", partPath, dstPath, err)
	}
	_ = os.Remove(metaPath)

	if obj.OrigMtime > 0 {
		mtime := time.Unix(obj.OrigMtime, 0)
		_ = os.Chtimes(dstPath, mtime, mtime)
	}

	if err := m.raw.DeleteObject(ctx, cleanKey); err != nil {
		return dstPath, fmt.Errorf("delete remote object %q after verified download: %w", cleanKey, err)
	}

	return dstPath, nil
}

func (m *TransferManager) waitRetryBackoff(ctx context.Context, attempt int) error {
	if attempt <= 0 {
		return ctx.Err()
	}
	backoff := m.retryBackoff * time.Duration(1<<(attempt-1))
	if backoff <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(backoff)
	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (m *TransferManager) downloadZeroByteToPart(ctx context.Context, key, partPath string) error {
	var lastErr error
	for attempt := 0; attempt <= MaxPartRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if attempt > 0 {
			if err := m.waitRetryBackoff(ctx, attempt); err != nil {
				return err
			}
		}

		m.recordOps(0, 1)
		rc, err := m.raw.GetRange(ctx, key, 0, 0)
		if err != nil {
			lastErr = fmt.Errorf("download empty object %q: %w", key, err)
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			continue
		}
		if err := writeEmptyOrFullPart(ctx, partPath, rc); err != nil {
			lastErr = err
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			continue
		}
		return nil
	}
	return fmt.Errorf("download empty object %q failed after %d attempts: %w", key, MaxPartRetries+1, lastErr)
}

func writeEmptyOrFullPart(ctx context.Context, partPath string, rc io.ReadCloser) error {
	defer func() {
		_ = rc.Close()
	}()

	partFile, err := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("open part file %q: %w", partPath, err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = partFile.Close()
		}
	}()

	buf := make([]byte, 4096)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, rerr := rc.Read(buf)
		if n > 0 {
			if _, werr := partFile.Write(buf[:n]); werr != nil {
				return fmt.Errorf("write part file %q: %w", partPath, werr)
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return fmt.Errorf("read 0B stream: %w", rerr)
		}
	}

	if err := partFile.Sync(); err != nil {
		return fmt.Errorf("sync part file %q: %w", partPath, err)
	}
	if err := partFile.Close(); err != nil {
		return fmt.Errorf("close part file %q: %w", partPath, err)
	}
	closed = true
	return nil
}

func (m *TransferManager) computeResumeOffset(partPath, metaPath, expectedSHA string, expectedSize int64) int64 {
	rawMeta, err := os.ReadFile(metaPath)
	if err != nil {
		return 0
	}
	var pm partMeta
	if err := json.Unmarshal(rawMeta, &pm); err != nil {
		return 0
	}
	if !strings.EqualFold(strings.TrimSpace(pm.SHA256), expectedSHA) || pm.Size != expectedSize {
		return 0
	}

	st, err := os.Stat(partPath)
	if err != nil || st.IsDir() {
		return 0
	}
	existingSize := st.Size()
	if existingSize <= 0 || existingSize > expectedSize {
		return 0
	}
	return (existingSize / m.partSize) * m.partSize
}

func writePartMeta(metaPath string, pm partMeta) error {
	payload, err := json.Marshal(pm)
	if err != nil {
		return err
	}
	return os.WriteFile(metaPath, payload, 0o644)
}

func (m *TransferManager) downloadRangesToPart(
	ctx context.Context,
	key, partPath string,
	resumeOffset, totalSize int64,
	emit func(stage string, done, total int64),
) error {
	flags := os.O_CREATE | os.O_RDWR
	if resumeOffset == 0 {
		flags |= os.O_TRUNC
	}

	partFile, err := os.OpenFile(partPath, flags, 0o644)
	if err != nil {
		return fmt.Errorf("open part file %q: %w", partPath, err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = partFile.Close()
		}
	}()

	if resumeOffset > 0 {
		if err := partFile.Truncate(resumeOffset); err != nil {
			return fmt.Errorf("truncate part file %q to %d: %w", partPath, resumeOffset, err)
		}
		if _, err := partFile.Seek(resumeOffset, io.SeekStart); err != nil {
			return fmt.Errorf("seek part file %q to %d: %w", partPath, resumeOffset, err)
		}
	}

	bytesDone := resumeOffset
	maxEmitted := resumeOffset
	emit("downloading", resumeOffset, totalSize)

	buf := make([]byte, downloadStreamBufBytes)
	for offset := resumeOffset; offset < totalSize; {
		if err := ctx.Err(); err != nil {
			return err
		}

		chunkLen := m.partSize
		if rem := totalSize - offset; rem < chunkLen {
			chunkLen = rem
		}

		var (
			chunkDone bool
			lastErr   error
		)
		for attempt := 0; attempt <= MaxPartRetries; attempt++ {
			if err := ctx.Err(); err != nil {
				_ = partFile.Sync()
				return err
			}
			if attempt > 0 {
				// Roll back partial bytes on disk and in chunk progress before retrying.
				bytesDone = offset
				if err := partFile.Truncate(offset); err != nil {
					return fmt.Errorf("truncate part file %q to %d before retry: %w", partPath, offset, err)
				}
				if _, err := partFile.Seek(offset, io.SeekStart); err != nil {
					return fmt.Errorf("seek part file %q to %d before retry: %w", partPath, offset, err)
				}
				if err := m.waitRetryBackoff(ctx, attempt); err != nil {
					_ = partFile.Sync()
					return err
				}
			}

			m.recordOps(0, 1)
			rc, err := m.raw.GetRange(ctx, key, offset, chunkLen)
			if err != nil {
				lastErr = fmt.Errorf("get range [%d, %d) of %q: %w", offset, offset+chunkLen, key, err)
				if ctxErr := ctx.Err(); ctxErr != nil {
					_ = partFile.Sync()
					return ctxErr
				}
				continue
			}

			var written int64
			var copyErr error
			for {
				if err := ctx.Err(); err != nil {
					copyErr = err
					break
				}
				n, rerr := rc.Read(buf)
				if n > 0 {
					nw, werr := partFile.Write(buf[:n])
					if nw > 0 {
						written += int64(nw)
						bytesDone = offset + written
						if bytesDone > maxEmitted {
							maxEmitted = bytesDone
							emit("downloading", maxEmitted, totalSize)
						}
					}
					if werr != nil {
						copyErr = fmt.Errorf("write part file %q: %w", partPath, werr)
						break
					}
					if nw != n {
						copyErr = io.ErrShortWrite
						break
					}
				}
				if rerr != nil {
					if errors.Is(rerr, io.EOF) {
						break
					}
					copyErr = fmt.Errorf("read range stream of %q: %w", key, rerr)
					break
				}
			}
			_ = rc.Close()

			if copyErr != nil {
				lastErr = copyErr
				if ctxErr := ctx.Err(); ctxErr != nil {
					_ = partFile.Sync()
					return ctxErr
				}
				continue
			}
			if written != chunkLen {
				lastErr = fmt.Errorf("unexpected range length for %q at %d: got %d, want %d", key, offset, written, chunkLen)
				if ctxErr := ctx.Err(); ctxErr != nil {
					_ = partFile.Sync()
					return ctxErr
				}
				continue
			}

			chunkDone = true
			break
		}

		if !chunkDone {
			bytesDone = offset
			_ = partFile.Truncate(offset)
			_, _ = partFile.Seek(offset, io.SeekStart)
			_ = partFile.Sync()
			return fmt.Errorf("download range [%d, %d) of %q failed after %d attempts: %w", offset, offset+chunkLen, key, MaxPartRetries+1, lastErr)
		}
		offset += chunkLen
	}

	if err := partFile.Sync(); err != nil {
		return fmt.Errorf("sync part file %q: %w", partPath, err)
	}
	if err := partFile.Close(); err != nil {
		return fmt.Errorf("close part file %q: %w", partPath, err)
	}
	closed = true
	return nil
}

// CleanupStaleMultipart lists in-progress multipart uploads under prefix older than maxAge
// (recording ListMultipartUploads page Class A ops) and aborts each stale upload (free on R2).
func (m *TransferManager) CleanupStaleMultipart(ctx context.Context, prefix string, maxAge time.Duration) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if m.raw == nil {
		return 0, errors.New("raw S3 client is nil")
	}

	cleanPrefix := strings.TrimLeft(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	cutoff := time.Now().UTC().Add(-maxAge)

	uploads, pages, err := m.raw.ListMultipartOlderThan(ctx, cleanPrefix, cutoff)
	m.recordOps(pages, 0)
	if err != nil {
		return 0, fmt.Errorf("list stale multipart uploads: %w", err)
	}

	aborted := 0
	for _, u := range uploads {
		if err := ctx.Err(); err != nil {
			return aborted, err
		}
		if err := m.raw.AbortMultipart(ctx, u.Key, u.UploadID); err != nil {
			return aborted, fmt.Errorf("abort stale multipart %q (%s): %w", u.Key, u.UploadID, err)
		}
		aborted++
	}
	return aborted, nil
}

// ReadRemoteLedger fetches <normalizedPrefix>.usage-<utcMonth>.json, returning a zero-value
// RemoteLedger{Month: utcMonth} without error if the ledger object does not exist yet (1 Class B op).
func (m *TransferManager) ReadRemoteLedger(ctx context.Context, prefix, utcMonth string) (RemoteLedger, error) {
	if err := ctx.Err(); err != nil {
		return RemoteLedger{}, err
	}
	if m.raw == nil {
		return RemoteLedger{}, errors.New("raw S3 client is nil")
	}

	month := normalizeMonth(utcMonth)
	key := normalizePrefix(prefix) + ".usage-" + month + ".json"

	m.recordOps(0, 1)
	rc, err := m.raw.GetRange(ctx, key, 0, -1)
	if err != nil {
		if errors.Is(err, ErrObjectNotFound) || isS3NotFound(err) {
			return RemoteLedger{Month: month}, nil
		}
		return RemoteLedger{}, fmt.Errorf("read remote ledger %q: %w", key, err)
	}
	defer func() {
		_ = rc.Close()
	}()

	raw, err := io.ReadAll(rc)
	if err != nil {
		return RemoteLedger{}, fmt.Errorf("read remote ledger body %q: %w", key, err)
	}

	var ledger RemoteLedger
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &ledger); err != nil {
			return RemoteLedger{}, fmt.Errorf("decode remote ledger %q: %w", key, err)
		}
	}
	if strings.TrimSpace(ledger.Month) == "" {
		ledger.Month = month
	}
	return ledger, nil
}

// WriteRemoteLedger serializes ledger to <normalizedPrefix>.usage-<utcMonth>.json via PutSingle (1 Class A op).
func (m *TransferManager) WriteRemoteLedger(ctx context.Context, prefix string, ledger RemoteLedger) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.raw == nil {
		return errors.New("raw S3 client is nil")
	}

	ledger.Month = normalizeMonth(ledger.Month)
	if ledger.UpdatedAt == 0 {
		ledger.UpdatedAt = time.Now().UTC().Unix()
	}

	payload, err := json.MarshalIndent(ledger, "", "  ")
	if err != nil {
		return fmt.Errorf("encode remote ledger: %w", err)
	}
	payload = append(payload, '\n')

	key := normalizePrefix(prefix) + ".usage-" + ledger.Month + ".json"
	m.recordOps(1, 0)
	if err := m.raw.PutSingle(ctx, key, bytes.NewReader(payload), int64(len(payload)), nil); err != nil {
		return fmt.Errorf("write remote ledger %q: %w", key, err)
	}
	return nil
}

// HeadObject queries object metadata and records 1 Class B operation.
func (m *TransferManager) HeadObject(ctx context.Context, key string) (ObjectMeta, bool, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, false, err
	}
	if m.raw == nil {
		return ObjectMeta{}, false, errors.New("raw S3 client is nil")
	}
	m.recordOps(0, 1)
	return m.raw.HeadObject(ctx, normalizeObjectKey(key))
}

// ListObjects lists objects under prefix and records pages * 1 Class A operations.
func (m *TransferManager) ListObjects(ctx context.Context, prefix string) ([]ObjectMeta, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if m.raw == nil {
		return nil, 0, errors.New("raw S3 client is nil")
	}
	cleanPrefix := strings.TrimLeft(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	objs, pages, err := m.raw.ListObjects(ctx, cleanPrefix)
	m.recordOps(pages, 0)
	return objs, pages, err
}

// DeleteObject deletes key from R2 (0 operation cost on R2).
func (m *TransferManager) DeleteObject(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.raw == nil {
		return errors.New("raw S3 client is nil")
	}
	return m.raw.DeleteObject(ctx, normalizeObjectKey(key))
}

// progressReadSeeker wraps an io.ReadSeeker and updates an atomic byte counter as new bytes
// within the section are read, supporting rollback if a part attempt fails and retries.
type progressReadSeeker struct {
	rs           io.ReadSeeker
	curPos       int64
	reported     int64
	totalDone    *atomic.Int64
	emitProgress func(int64)
}

func newProgressReadSeeker(rs io.ReadSeeker, totalDone *atomic.Int64, emitProgress func(int64)) *progressReadSeeker {
	return &progressReadSeeker{
		rs:           rs,
		totalDone:    totalDone,
		emitProgress: emitProgress,
	}
}

func (p *progressReadSeeker) Read(buf []byte) (int, error) {
	n, err := p.rs.Read(buf)
	if n > 0 {
		p.curPos += int64(n)
		if p.curPos > p.reported {
			delta := p.curPos - p.reported
			p.reported = p.curPos
			nowDone := p.totalDone.Add(delta)
			if p.emitProgress != nil {
				p.emitProgress(nowDone)
			}
		}
	}
	return n, err
}

func (p *progressReadSeeker) Seek(offset int64, whence int) (int64, error) {
	pos, err := p.rs.Seek(offset, whence)
	if err == nil {
		p.curPos = pos
	}
	return pos, err
}

func (p *progressReadSeeker) Rollback() {
	if p.reported > 0 {
		nowDone := p.totalDone.Add(-p.reported)
		p.reported = 0
		if p.emitProgress != nil {
			p.emitProgress(nowDone)
		}
	}
}

func resolveSafeDestPath(syncRoot, relPath string) (string, error) {
	trimmedRoot := strings.TrimSpace(syncRoot)
	if trimmedRoot == "" {
		return "", errors.New("syncRoot is empty")
	}
	cleanRoot := filepath.Clean(trimmedRoot)

	rawRel := strings.TrimSpace(relPath)
	if rawRel == "" {
		return "", errors.New("object relative path is empty")
	}
	if strings.ContainsRune(rawRel, 0) {
		return "", errors.New("object relative path contains null byte")
	}

	// Normalize both POSIX and Windows separators uniformly on all platforms.
	slashRel := strings.ReplaceAll(rawRel, "\\", "/")
	if strings.HasPrefix(slashRel, "/") {
		return "", fmt.Errorf("absolute relative path %q is not allowed", relPath)
	}
	if len(slashRel) >= 2 && slashRel[1] == ':' {
		return "", fmt.Errorf("volume-qualified path %q is not allowed", relPath)
	}

	segments := strings.Split(slashRel, "/")
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("unsafe relative path %q rejected", relPath)
		}
	}

	dstPath := filepath.Join(cleanRoot, filepath.FromSlash(slashRel))
	relCheck, err := filepath.Rel(cleanRoot, dstPath)
	if err != nil || relCheck == "." || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path traversal rejected for %q", relPath)
	}
	if strings.HasSuffix(dstPath, ".r2sync.part") || strings.HasSuffix(dstPath, ".r2sync.part.meta") {
		return "", fmt.Errorf("reserved temporary suffix rejected for %q", relPath)
	}
	return dstPath, nil
}

func normalizePrefix(prefix string) string {
	p := strings.TrimSpace(prefix)
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.Trim(p, "/")
	if p != "" {
		p = path.Clean(p)
	}
	if p == "" || p == "." {
		return defaultPrefix
	}
	return p + "/"
}

func normalizeObjectKey(key string) string {
	k := strings.TrimSpace(key)
	k = strings.ReplaceAll(k, "\\", "/")
	k = strings.TrimLeft(k, "/")
	return k
}

func normalizeMonth(utcMonth string) string {
	m := strings.TrimSpace(utcMonth)
	if m == "" {
		return time.Now().UTC().Format("2006-01")
	}
	return m
}
