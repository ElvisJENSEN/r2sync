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
	Mode              string `json:"mode,omitempty"`
	SessionID         string `json:"sessionId,omitempty"`
	SHA256            string `json:"sha256,omitempty"`
	Size              int64  `json:"size,omitempty"`
	TotalSHA256       string `json:"totalSha256,omitempty"`
	TotalSize         int64  `json:"totalSize,omitempty"`
	OrigMtime         int64  `json:"origMtime,omitempty"`
	SegmentTotal      int    `json:"segmentTotal,omitempty"`
	CompletedSegments int    `json:"completedSegments,omitempty"`
	CompletedBytes    int64  `json:"completedBytes,omitempty"`
	Finalized         bool   `json:"finalized,omitempty"`
	CurrentSegIndex   int    `json:"currentSegIndex,omitempty"`
	CurrentSegOffset  int64  `json:"currentSegOffset,omitempty"`
	CurrentSegSize    int64  `json:"currentSegSize,omitempty"`
	CurrentSegSHA256  string `json:"currentSegSha256,omitempty"`
}

// TransferManager coordinates streaming multipart uploads, resumable range downloads,
// stale multipart cleanup, remote ledger I/O, and Class A/B operation accounting.
type TransferManager struct {
	raw           RawS3API
	partSize      int64
	fixedPartSize bool
	fromConfigMB  bool
	concurrency   int
	onOps         OpsCounterFunc
	retryBackoff  time.Duration
}

// NewTransferManager creates a TransferManager with the default upload concurrency.
func NewTransferManager(raw RawS3API, partSize int64, onOps OpsCounterFunc) *TransferManager {
	return NewTransferManagerWithConcurrency(raw, partSize, DefaultUploadConcurrency, onOps)
}

// NewTransferManagerWithConcurrency creates a TransferManager with explicit per-file upload concurrency.
func NewTransferManagerWithConcurrency(raw RawS3API, partSize int64, concurrency int, onOps OpsCounterFunc) *TransferManager {
	fixed := partSize > 0 && partSize != PartSizeBytes
	if partSize <= 0 {
		partSize = PartSizeBytes
	}
	return &TransferManager{
		raw:           raw,
		partSize:      partSize,
		fixedPartSize: fixed,
		concurrency:   normalizeUploadConcurrency(concurrency),
		onOps:         onOps,
		retryBackoff:  defaultRetryBackoff,
	}
}

// NewTransferManagerForConfig creates a TransferManager from Config.PartSizeMB (0 = auto 16..64 MiB
// adaptive upload / 64 MiB download; 5..512 = fixed MiB upload and download chunk size).
func NewTransferManagerForConfig(raw RawS3API, partSizeMB int, concurrency int, onOps OpsCounterFunc) *TransferManager {
	partSize, fixed := ResolvePartSizeConfig(partSizeMB)
	return &TransferManager{
		raw:           raw,
		partSize:      partSize,
		fixedPartSize: fixed,
		fromConfigMB:  true,
		concurrency:   normalizeUploadConcurrency(concurrency),
		onOps:         onOps,
		retryBackoff:  defaultRetryBackoff,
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

// FixedPartSize reports whether upload part sizing uses a fixed chunk size instead of adaptive 16..64 MiB sizing.
func (m *TransferManager) FixedPartSize() bool {
	return m.fixedPartSize
}

// Concurrency returns the normalized per-file upload worker count (1..16).
func (m *TransferManager) Concurrency() int {
	return normalizeUploadConcurrency(m.concurrency)
}

func (m *TransferManager) recordOps(classA, classB int64) {
	if m.onOps != nil && (classA > 0 || classB > 0) {
		m.onOps(classA, classB)
	}
}

// UploadFile uploads localPath to R2 key using PutSingle when size <= effective part size, or a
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
	return m.uploadFileRange(ctx, f, cleanKey, 0, fileSize, metadata, onProgress)
}

// UploadSection streams the byte interval [spec.Offset, spec.Offset+spec.Length) directly from
// localPath using io.NewSectionReader without creating any local slice temporary files.
func (m *TransferManager) UploadSection(
	ctx context.Context,
	localPath, key string,
	spec SegmentUploadSpec,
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
	sessionID := strings.TrimSpace(spec.SessionID)
	if sessionID == "" {
		return errors.New("segment sessionID is empty")
	}
	if spec.SegmentIndex < 1 || spec.SegmentTotal < spec.SegmentIndex {
		return fmt.Errorf("invalid segment index/total: %d/%d", spec.SegmentIndex, spec.SegmentTotal)
	}
	if spec.Offset < 0 || spec.Length < 0 || spec.TotalSize < 0 {
		return fmt.Errorf("invalid negative segment bounds offset=%d length=%d total=%d", spec.Offset, spec.Length, spec.TotalSize)
	}
	if spec.Offset > spec.TotalSize || spec.Length > spec.TotalSize-spec.Offset {
		return fmt.Errorf("segment [%d, %d) exceeds declared totalSize %d", spec.Offset, spec.Offset+spec.Length, spec.TotalSize)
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
	if spec.Offset > info.Size() || spec.Length > info.Size()-spec.Offset {
		return fmt.Errorf("segment [%d, %d) exceeds local file size %d of %q", spec.Offset, spec.Offset+spec.Length, info.Size(), localPath)
	}

	mtimeUnix := spec.MtimeUnix
	if mtimeUnix <= 0 {
		mtimeUnix = info.ModTime().Unix()
	}

	segSHA := strings.ToLower(strings.TrimSpace(spec.SegmentSHA))
	if segSHA == "" {
		computed, err := ComputeSectionSHA256(ctx, localPath, spec.Offset, spec.Length, nil)
		if err != nil {
			return fmt.Errorf("compute section sha256 for %q: %w", localPath, err)
		}
		segSHA = computed
	}

	metadata := map[string]string{
		"sha256":       segSHA,
		"size":         strconv.FormatInt(spec.Length, 10),
		"mtime":        strconv.FormatInt(mtimeUnix, 10),
		"seg-id":       sessionID,
		"seg-index":    strconv.Itoa(spec.SegmentIndex),
		"seg-total":    strconv.Itoa(spec.SegmentTotal),
		"seg-offset":   strconv.FormatInt(spec.Offset, 10),
		"total-size":   strconv.FormatInt(spec.TotalSize, 10),
		"total-sha256": strings.ToLower(strings.TrimSpace(spec.TotalSHA)),
	}
	return m.uploadFileRange(ctx, f, cleanKey, spec.Offset, spec.Length, metadata, onProgress)
}

func (m *TransferManager) uploadFileRange(
	ctx context.Context,
	f *os.File,
	cleanKey string,
	baseOffset, payloadSize int64,
	metadata map[string]string,
	onProgress func(ProgressEvent),
) error {
	var progMu sync.Mutex
	emitProgress := func(done int64) {
		if onProgress == nil {
			return
		}
		if done < 0 {
			done = 0
		}
		if done > payloadSize {
			done = payloadSize
		}
		progMu.Lock()
		onProgress(ProgressEvent{
			Stage:      "uploading",
			BytesDone:  done,
			BytesTotal: payloadSize,
		})
		progMu.Unlock()
	}

	emitProgress(0)

	var effPartSize int64
	if m.fixedPartSize {
		effPartSize = EffectiveFixedUploadPartSize(payloadSize, m.partSize)
	} else {
		effPartSize = EffectiveUploadPartSize(payloadSize, m.partSize, m.Concurrency())
	}

	// Single-part upload when payload <= effective part size (including 0 B and exact threshold).
	if payloadSize <= effPartSize {
		m.recordOps(1, 0)
		if payloadSize == 0 {
			if err := m.raw.PutSingle(ctx, cleanKey, bytes.NewReader(nil), 0, metadata); err != nil {
				return fmt.Errorf("put empty object %q: %w", cleanKey, err)
			}
			return nil
		}

		var totalDone atomic.Int64
		prs := newProgressReadSeeker(io.NewSectionReader(f, baseOffset, payloadSize), &totalDone, emitProgress)
		if err := m.raw.PutSingle(ctx, cleanKey, prs, payloadSize, metadata); err != nil {
			return fmt.Errorf("put single object %q: %w", cleanKey, err)
		}
		emitProgress(payloadSize)
		return nil
	}

	// Multipart upload for payload > effective part size.
	numParts64 := ceilDiv(payloadSize, effPartSize)
	if numParts64 > maxMultipartParts {
		return fmt.Errorf("payload size %d exceeds %d parts at partSize %d", payloadSize, maxMultipartParts, effPartSize)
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

	workers := m.Concurrency()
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
				relOffset := int64(idx) * effPartSize
				partLen := effPartSize
				if rem := payloadSize - relOffset; rem < partLen {
					partLen = rem
				}

				etag, err := m.uploadPartWithRetry(uploadCtx, f, cleanKey, uploadID, partNum, baseOffset+relOffset, partLen, &totalDone, emitProgress)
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
	emitProgress(payloadSize)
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
	res, err := m.DownloadObjectAndCleanup(ctx, obj, syncRoot, onProgress)
	return res.DestPath, err
}

// DownloadObjectAndCleanup downloads either a single object or a segmented relay object directly
// into <dst>.r2sync.part at obj.SegmentOffset, verifying each segment before deleting it from R2
// and finalizing the destination file only after the final segment passes whole-file SHA-256.
func (m *TransferManager) DownloadObjectAndCleanup(
	ctx context.Context,
	obj ObjectMeta,
	syncRoot string,
	onProgress func(ProgressEvent),
) (DownloadResult, error) {
	logicalRel := obj.RelPath
	if parsedRel, parsedIdx, parsedTot, ok := ParseSegmentRelPath(obj.RelPath); ok {
		logicalRel = parsedRel
		if obj.SegmentIndex == 0 {
			obj.SegmentIndex = parsedIdx
		}
		if obj.SegmentTotal == 0 {
			obj.SegmentTotal = parsedTot
		}
	}

	// Validate path traversal first before touching disk or R2.
	dstPath, err := resolveSafeDestPath(syncRoot, logicalRel)
	if err != nil {
		return DownloadResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return DownloadResult{}, err
	}
	if m.raw == nil {
		return DownloadResult{}, errors.New("raw S3 client is nil")
	}

	cleanKey := normalizeObjectKey(obj.Key)
	if cleanKey == "" {
		return DownloadResult{}, errors.New("remote object key is empty")
	}
	if obj.Size < 0 {
		return DownloadResult{}, fmt.Errorf("invalid negative object size %d", obj.Size)
	}

	// Hydrate user metadata via HeadObject if obj came from ListObjectsV2 without SHA-256.
	if strings.TrimSpace(obj.SHA256) == "" {
		headMeta, exists, err := m.HeadObject(ctx, cleanKey)
		if err != nil {
			return DownloadResult{}, fmt.Errorf("head object %q: %w", cleanKey, err)
		}
		if !exists {
			return DownloadResult{}, fmt.Errorf("remote object %q: %w", cleanKey, ErrObjectNotFound)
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
	}

	if obj.Size < 0 {
		return DownloadResult{}, fmt.Errorf("invalid negative object size %d", obj.Size)
	}

	expectedSHA := strings.ToLower(strings.TrimSpace(obj.SHA256))
	if expectedSHA == "" {
		return DownloadResult{}, fmt.Errorf("remote object %q is missing sha256 metadata", cleanKey)
	}

	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return DownloadResult{}, fmt.Errorf("create destination directory for %q: %w", dstPath, err)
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

	isSegmented := obj.SegmentTotal > 1 || obj.SegmentIndex > 0 || strings.TrimSpace(obj.SegmentID) != ""
	if isSegmented {
		return m.downloadSegmentedObject(ctx, obj, cleanKey, logicalRel, dstPath, partPath, metaPath, expectedSHA, emit)
	}

	if obj.Size == 0 {
		_ = os.Remove(metaPath)
		emit("downloading", 0, 0)

		if err := m.downloadZeroByteToPart(ctx, cleanKey, partPath); err != nil {
			return DownloadResult{}, err
		}
	} else {
		resumeOffset := m.computeResumeOffset(partPath, metaPath, expectedSHA, obj.Size)
		if err := writePartMeta(metaPath, partMeta{Mode: "single", SHA256: expectedSHA, Size: obj.Size}); err != nil {
			return DownloadResult{}, fmt.Errorf("write part meta %q: %w", metaPath, err)
		}

		if err := m.downloadRangesToPartAt(ctx, cleanKey, partPath, 0, resumeOffset, obj.Size, obj.Size, emit); err != nil {
			return DownloadResult{}, err
		}
	}

	// File handle on partPath is strictly closed before SHA-256 verification and os.Rename.
	gotSHA, gotSize, err := ComputeFileSHA256(ctx, partPath, func(done, total int64) {
		emit("verifying", done, total)
	})
	if err != nil {
		return DownloadResult{}, fmt.Errorf("verify downloaded part %q: %w", partPath, err)
	}

	if gotSize != obj.Size || !strings.EqualFold(gotSHA, expectedSHA) {
		_ = os.Remove(partPath)
		_ = os.Remove(metaPath)
		return DownloadResult{}, fmt.Errorf(
			"sha256 checksum mismatch for %q: got (%s, %d B), want (%s, %d B)",
			logicalRel, gotSHA, gotSize, expectedSHA, obj.Size,
		)
	}

	if err := os.Rename(partPath, dstPath); err != nil {
		return DownloadResult{}, fmt.Errorf("rename verified part %q to %q: %w", partPath, dstPath, err)
	}
	_ = os.Remove(metaPath)

	if obj.OrigMtime > 0 {
		mtime := time.Unix(obj.OrigMtime, 0)
		_ = os.Chtimes(dstPath, mtime, mtime)
	}

	res := DownloadResult{
		DestPath:       dstPath,
		LogicalRelPath: logicalRel,
		Segmented:      false,
		Finalized:      true,
		FinalSize:      gotSize,
		FinalSHA256:    gotSHA,
	}
	if err := m.raw.DeleteObject(ctx, cleanKey); err != nil {
		return res, fmt.Errorf("delete remote object %q after verified download: %w", cleanKey, err)
	}

	return res, nil
}

func (m *TransferManager) downloadSegmentedObject(
	ctx context.Context,
	obj ObjectMeta,
	cleanKey, logicalRel, dstPath, partPath, metaPath, expectedSegSHA string,
	emit func(stage string, done, total int64),
) (DownloadResult, error) {
	sessionID := strings.TrimSpace(obj.SegmentID)
	if sessionID == "" {
		return DownloadResult{}, fmt.Errorf("remote segment %q is missing seg-id metadata", cleanKey)
	}
	if obj.SegmentIndex < 1 || obj.SegmentTotal < obj.SegmentIndex {
		return DownloadResult{}, fmt.Errorf("remote segment %q has invalid index/total %d/%d", cleanKey, obj.SegmentIndex, obj.SegmentTotal)
	}
	if obj.SegmentOffset < 0 || obj.TotalSize < 0 || obj.SegmentOffset > obj.TotalSize || obj.Size > obj.TotalSize-obj.SegmentOffset {
		return DownloadResult{}, fmt.Errorf("remote segment %q has invalid bounds offset=%d size=%d total=%d", cleanKey, obj.SegmentOffset, obj.Size, obj.TotalSize)
	}
	if obj.SegmentIndex == 1 && obj.SegmentOffset != 0 {
		return DownloadResult{}, fmt.Errorf("remote segment 1 of %q must start at offset 0, got %d", cleanKey, obj.SegmentOffset)
	}
	if obj.SegmentIndex == obj.SegmentTotal && obj.SegmentOffset+obj.Size != obj.TotalSize {
		return DownloadResult{}, fmt.Errorf("final segment %q bounds offset=%d + size=%d != totalSize=%d", cleanKey, obj.SegmentOffset, obj.Size, obj.TotalSize)
	}
	expectedTotalSHA := strings.ToLower(strings.TrimSpace(obj.TotalSHA256))
	if obj.SegmentIndex == obj.SegmentTotal && expectedTotalSHA == "" {
		return DownloadResult{}, fmt.Errorf("final segment %q is missing total-sha256 metadata", cleanKey)
	}

	origMtime := obj.OrigMtime
	pm, hasMeta := readPartMeta(metaPath)
	sameSession := hasMeta &&
		pm.Mode == "segmented" &&
		pm.SessionID == sessionID &&
		pm.SegmentTotal == obj.SegmentTotal &&
		pm.TotalSize == obj.TotalSize &&
		(expectedTotalSHA == "" || strings.EqualFold(pm.TotalSHA256, expectedTotalSHA))

	if sameSession && origMtime <= 0 {
		origMtime = pm.OrigMtime
	}
	if sameSession && expectedTotalSHA == "" {
		expectedTotalSHA = strings.ToLower(strings.TrimSpace(pm.TotalSHA256))
	}

	baseRes := DownloadResult{
		DestPath:       dstPath,
		LogicalRelPath: logicalRel,
		Segmented:      true,
		SegmentIndex:   obj.SegmentIndex,
		SegmentTotal:   obj.SegmentTotal,
		Finalized:      false,
		FinalSize:      obj.TotalSize,
		FinalSHA256:    expectedTotalSHA,
	}

	// Post-rename / before-DeleteObject recovery: if the final segment already assembled and
	// renamed onto dstPath while DeleteObject failed (leaving finalized meta or no meta),
	// verify dstPath size + whole-file SHA-256 before deleting the final segment from R2.
	if obj.SegmentIndex == obj.SegmentTotal && (!hasMeta || (sameSession && pm.Finalized)) {
		if _, partErr := os.Stat(partPath); errors.Is(partErr, os.ErrNotExist) {
			if dstInfo, dstErr := os.Stat(dstPath); dstErr == nil && !dstInfo.IsDir() {
				if dstInfo.Size() == obj.TotalSize {
					gotTotalSHA, gotTotalSize, hashErr := ComputeFileSHA256(ctx, dstPath, func(done, total int64) {
						emit("verifying", done, total)
					})
					if hashErr != nil {
						return DownloadResult{}, fmt.Errorf("verify already-assembled file %q: %w", dstPath, hashErr)
					}
					if gotTotalSize == obj.TotalSize && strings.EqualFold(gotTotalSHA, expectedTotalSHA) {
						if origMtime > 0 {
							mtime := time.Unix(origMtime, 0)
							_ = os.Chtimes(dstPath, mtime, mtime)
						}
						res := DownloadResult{
							DestPath:       dstPath,
							LogicalRelPath: logicalRel,
							Segmented:      true,
							SegmentIndex:   obj.SegmentIndex,
							SegmentTotal:   obj.SegmentTotal,
							Finalized:      true,
							FinalSize:      gotTotalSize,
							FinalSHA256:    gotTotalSHA,
						}
						if err := m.raw.DeleteObject(ctx, cleanKey); err != nil {
							return res, fmt.Errorf("delete final remote segment %q after verified assembly: %w", cleanKey, err)
						}
						if hasMeta {
							_ = os.Remove(metaPath)
						}
						return res, nil
					}
				}
				if sameSession && pm.Finalized {
					return DownloadResult{}, fmt.Errorf(
						"already-assembled file %q does not match expected final size/sha256 for segment %d/%d",
						dstPath, obj.SegmentIndex, obj.SegmentTotal,
					)
				}
			}
		}
	}

	// Idempotent cleanup: segment was already written and verified into .r2sync.part,
	// so verify the local range hash without re-downloading and delete from R2.
	if sameSession && obj.SegmentIndex <= pm.CompletedSegments {
		st, err := os.Stat(partPath)
		if err != nil || st.IsDir() || st.Size() < obj.SegmentOffset+obj.Size {
			return DownloadResult{}, fmt.Errorf("existing part file %q missing bytes for completed segment %d/%d", partPath, obj.SegmentIndex, obj.SegmentTotal)
		}
		gotSegSHA, err := ComputeSectionSHA256(ctx, partPath, obj.SegmentOffset, obj.Size, func(done, total int64) {
			emit("verifying", obj.SegmentOffset+done, obj.TotalSize)
		})
		if err != nil {
			return DownloadResult{}, fmt.Errorf("re-verify completed segment %d of %q: %w", obj.SegmentIndex, partPath, err)
		}
		if !strings.EqualFold(gotSegSHA, expectedSegSHA) {
			return DownloadResult{}, fmt.Errorf(
				"sha256 checksum mismatch verifying existing segment %d/%d for %q: got %s, want %s",
				obj.SegmentIndex, obj.SegmentTotal, logicalRel, gotSegSHA, expectedSegSHA,
			)
		}
		if obj.SegmentIndex == obj.SegmentTotal {
			return m.finalizeSegmentedPart(ctx, cleanKey, logicalRel, dstPath, partPath, metaPath, obj, expectedTotalSHA, origMtime, emit)
		}
		if err := m.raw.DeleteObject(ctx, cleanKey); err != nil {
			return baseRes, fmt.Errorf("delete already-verified remote segment %q: %w", cleanKey, err)
		}
		return baseRes, nil
	}

	var (
		completedBefore      int
		completedBytesBefore int64
		segResumeOffset      int64
	)
	switch {
	case sameSession && obj.SegmentIndex == pm.CompletedSegments+1:
		if pm.CompletedSegments > 0 && pm.CompletedBytes > 0 && obj.SegmentOffset != pm.CompletedBytes {
			return DownloadResult{}, fmt.Errorf(
				"non-contiguous segment %d/%d for %q: offset %d != completedBytes %d",
				obj.SegmentIndex, obj.SegmentTotal, logicalRel, obj.SegmentOffset, pm.CompletedBytes,
			)
		}
		st, err := os.Stat(partPath)
		if err != nil || st.IsDir() || st.Size() < obj.SegmentOffset {
			return DownloadResult{}, fmt.Errorf("part file %q is missing prior segments before offset %d", partPath, obj.SegmentOffset)
		}
		completedBefore = pm.CompletedSegments
		completedBytesBefore = pm.CompletedBytes
		if pm.CurrentSegIndex == obj.SegmentIndex &&
			pm.CurrentSegOffset == obj.SegmentOffset &&
			pm.CurrentSegSize == obj.Size &&
			strings.EqualFold(pm.CurrentSegSHA256, expectedSegSHA) &&
			st.Size() > obj.SegmentOffset &&
			st.Size() <= obj.SegmentOffset+obj.Size {
			existingInSeg := st.Size() - obj.SegmentOffset
			segResumeOffset = (existingInSeg / m.partSize) * m.partSize
		}
	case !sameSession && obj.SegmentIndex == 1:
		completedBefore = 0
		completedBytesBefore = 0
		segResumeOffset = 0
	default:
		expectedIdx := 1
		if sameSession {
			expectedIdx = pm.CompletedSegments + 1
		}
		return DownloadResult{}, fmt.Errorf(
			"unexpected segment %d/%d for %q: expected segment %d",
			obj.SegmentIndex, obj.SegmentTotal, logicalRel, expectedIdx,
		)
	}

	inProgressMeta := partMeta{
		Mode:              "segmented",
		SessionID:         sessionID,
		TotalSHA256:       expectedTotalSHA,
		TotalSize:         obj.TotalSize,
		OrigMtime:         origMtime,
		SegmentTotal:      obj.SegmentTotal,
		CompletedSegments: completedBefore,
		CompletedBytes:    completedBytesBefore,
		CurrentSegIndex:   obj.SegmentIndex,
		CurrentSegOffset:  obj.SegmentOffset,
		CurrentSegSize:    obj.Size,
		CurrentSegSHA256:  expectedSegSHA,
	}
	if err := writePartMeta(metaPath, inProgressMeta); err != nil {
		return DownloadResult{}, fmt.Errorf("write segment part meta %q: %w", metaPath, err)
	}

	if obj.Size == 0 {
		if err := m.verifyEmptySegmentObject(ctx, cleanKey, partPath, obj.SegmentOffset); err != nil {
			return DownloadResult{}, err
		}
		emit("downloading", obj.SegmentOffset, obj.TotalSize)
	} else {
		if err := m.downloadRangesToPartAt(ctx, cleanKey, partPath, obj.SegmentOffset, segResumeOffset, obj.Size, obj.TotalSize, emit); err != nil {
			return DownloadResult{}, err
		}
	}

	// File handle on partPath is strictly closed before section verification, truncation, or rename.
	gotSegSHA, err := ComputeSectionSHA256(ctx, partPath, obj.SegmentOffset, obj.Size, func(done, total int64) {
		emit("verifying", obj.SegmentOffset+done, obj.TotalSize)
	})
	if err != nil {
		return DownloadResult{}, fmt.Errorf("verify downloaded segment %d/%d in %q: %w", obj.SegmentIndex, obj.SegmentTotal, partPath, err)
	}
	if !strings.EqualFold(gotSegSHA, expectedSegSHA) {
		// Roll back only this segment, preserving all previously verified segments intact.
		if obj.SegmentOffset == 0 {
			_ = os.Remove(partPath)
			_ = os.Remove(metaPath)
		} else {
			_ = os.Truncate(partPath, obj.SegmentOffset)
			rollbackMeta := inProgressMeta
			rollbackMeta.CurrentSegIndex = 0
			rollbackMeta.CurrentSegOffset = 0
			rollbackMeta.CurrentSegSize = 0
			rollbackMeta.CurrentSegSHA256 = ""
			_ = writePartMeta(metaPath, rollbackMeta)
		}
		return DownloadResult{}, fmt.Errorf(
			"sha256 checksum mismatch for segment %d/%d of %q: got %s, want %s",
			obj.SegmentIndex, obj.SegmentTotal, logicalRel, gotSegSHA, expectedSegSHA,
		)
	}

	doneMeta := inProgressMeta
	doneMeta.CompletedSegments = obj.SegmentIndex
	doneMeta.CompletedBytes = obj.SegmentOffset + obj.Size
	if err := writePartMeta(metaPath, doneMeta); err != nil {
		return DownloadResult{}, fmt.Errorf("update completed segment meta %q: %w", metaPath, err)
	}

	if obj.SegmentIndex < obj.SegmentTotal {
		if err := m.raw.DeleteObject(ctx, cleanKey); err != nil {
			return baseRes, fmt.Errorf("delete remote segment %q after verified download: %w", cleanKey, err)
		}
		return baseRes, nil
	}

	return m.finalizeSegmentedPart(ctx, cleanKey, logicalRel, dstPath, partPath, metaPath, obj, expectedTotalSHA, origMtime, emit)
}

func (m *TransferManager) finalizeSegmentedPart(
	ctx context.Context,
	cleanKey, logicalRel, dstPath, partPath, metaPath string,
	obj ObjectMeta,
	expectedTotalSHA string,
	origMtime int64,
	emit func(stage string, done, total int64),
) (DownloadResult, error) {
	gotTotalSHA, gotTotalSize, err := ComputeFileSHA256(ctx, partPath, func(done, total int64) {
		emit("verifying", done, total)
	})
	if err != nil {
		return DownloadResult{}, fmt.Errorf("verify assembled file %q: %w", partPath, err)
	}
	if gotTotalSize != obj.TotalSize || !strings.EqualFold(gotTotalSHA, expectedTotalSHA) {
		_ = os.Remove(partPath)
		_ = os.Remove(metaPath)
		return DownloadResult{}, fmt.Errorf(
			"whole-file sha256 checksum mismatch for %q: got (%s, %d B), want (%s, %d B)",
			logicalRel, gotTotalSHA, gotTotalSize, expectedTotalSHA, obj.TotalSize,
		)
	}

	finalMeta := partMeta{
		Mode:              "segmented",
		SessionID:         strings.TrimSpace(obj.SegmentID),
		TotalSHA256:       expectedTotalSHA,
		TotalSize:         obj.TotalSize,
		OrigMtime:         origMtime,
		SegmentTotal:      obj.SegmentTotal,
		CompletedSegments: obj.SegmentTotal,
		CompletedBytes:    obj.TotalSize,
		Finalized:         true,
	}
	if err := writePartMeta(metaPath, finalMeta); err != nil {
		return DownloadResult{}, fmt.Errorf("write finalized segment meta %q: %w", metaPath, err)
	}

	if err := os.Rename(partPath, dstPath); err != nil {
		return DownloadResult{}, fmt.Errorf("rename assembled part %q to %q: %w", partPath, dstPath, err)
	}

	if origMtime > 0 {
		mtime := time.Unix(origMtime, 0)
		_ = os.Chtimes(dstPath, mtime, mtime)
	}

	res := DownloadResult{
		DestPath:       dstPath,
		LogicalRelPath: logicalRel,
		Segmented:      true,
		SegmentIndex:   obj.SegmentIndex,
		SegmentTotal:   obj.SegmentTotal,
		Finalized:      true,
		FinalSize:      gotTotalSize,
		FinalSHA256:    gotTotalSHA,
	}
	if err := m.raw.DeleteObject(ctx, cleanKey); err != nil {
		return res, fmt.Errorf("delete final remote segment %q after verified assembly: %w", cleanKey, err)
	}
	_ = os.Remove(metaPath)
	return res, nil
}

func (m *TransferManager) verifyEmptySegmentObject(ctx context.Context, key, partPath string, baseOffset int64) error {
	if baseOffset == 0 {
		return m.downloadZeroByteToPart(ctx, key, partPath)
	}
	m.recordOps(0, 1)
	rc, err := m.raw.GetRange(ctx, key, 0, 0)
	if err != nil {
		return fmt.Errorf("download empty segment %q: %w", key, err)
	}
	data, readErr := io.ReadAll(rc)
	_ = rc.Close()
	if readErr != nil {
		return fmt.Errorf("read empty segment %q: %w", key, readErr)
	}
	if len(data) != 0 {
		return fmt.Errorf("empty segment %q returned %d unexpected bytes", key, len(data))
	}
	return os.Truncate(partPath, baseOffset)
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

func readPartMeta(metaPath string) (partMeta, bool) {
	rawMeta, err := os.ReadFile(metaPath)
	if err != nil {
		return partMeta{}, false
	}
	var pm partMeta
	if err := json.Unmarshal(rawMeta, &pm); err != nil {
		return partMeta{}, false
	}
	return pm, true
}

func (m *TransferManager) computeResumeOffset(partPath, metaPath, expectedSHA string, expectedSize int64) int64 {
	pm, ok := readPartMeta(metaPath)
	if !ok {
		return 0
	}
	if pm.Mode != "" && pm.Mode != "single" {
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

func (m *TransferManager) downloadRangesToPartAt(
	ctx context.Context,
	key, partPath string,
	baseOffset, resumeRelOffset, segSize, overallTotalSize int64,
	emit func(stage string, done, total int64),
) error {
	flags := os.O_CREATE | os.O_RDWR
	if baseOffset == 0 && resumeRelOffset == 0 {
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

	startGlobalOffset := baseOffset + resumeRelOffset
	if startGlobalOffset > 0 {
		if err := partFile.Truncate(startGlobalOffset); err != nil {
			return fmt.Errorf("truncate part file %q to %d: %w", partPath, startGlobalOffset, err)
		}
		if _, err := partFile.Seek(startGlobalOffset, io.SeekStart); err != nil {
			return fmt.Errorf("seek part file %q to %d: %w", partPath, startGlobalOffset, err)
		}
	}

	maxEmitted := startGlobalOffset
	emit("downloading", maxEmitted, overallTotalSize)

	buf := make([]byte, downloadStreamBufBytes)
	for relOffset := resumeRelOffset; relOffset < segSize; {
		if err := ctx.Err(); err != nil {
			return err
		}

		chunkLen := m.partSize
		if rem := segSize - relOffset; rem < chunkLen {
			chunkLen = rem
		}
		chunkGlobalOffset := baseOffset + relOffset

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
				// Roll back partial bytes on disk without disturbing prior segments or completed chunks.
				if err := partFile.Truncate(chunkGlobalOffset); err != nil {
					return fmt.Errorf("truncate part file %q to %d before retry: %w", partPath, chunkGlobalOffset, err)
				}
				if _, err := partFile.Seek(chunkGlobalOffset, io.SeekStart); err != nil {
					return fmt.Errorf("seek part file %q to %d before retry: %w", partPath, chunkGlobalOffset, err)
				}
				if err := m.waitRetryBackoff(ctx, attempt); err != nil {
					_ = partFile.Sync()
					return err
				}
			}

			m.recordOps(0, 1)
			rc, err := m.raw.GetRange(ctx, key, relOffset, chunkLen)
			if err != nil {
				lastErr = fmt.Errorf("get range [%d, %d) of %q: %w", relOffset, relOffset+chunkLen, key, err)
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
						curGlobal := chunkGlobalOffset + written
						if curGlobal > maxEmitted {
							maxEmitted = curGlobal
							emit("downloading", maxEmitted, overallTotalSize)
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
				lastErr = fmt.Errorf("unexpected range length for %q at %d: got %d, want %d", key, relOffset, written, chunkLen)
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
			_ = partFile.Truncate(chunkGlobalOffset)
			_, _ = partFile.Seek(chunkGlobalOffset, io.SeekStart)
			_ = partFile.Sync()
			return fmt.Errorf("download range [%d, %d) of %q failed after %d attempts: %w", relOffset, relOffset+chunkLen, key, MaxPartRetries+1, lastErr)
		}
		relOffset += chunkLen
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
