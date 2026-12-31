package r2

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"syncfiles/internal/config"
)

const (
	// PartSizeBytes is the default 64 MiB chunk threshold and multipart/range unit.
	PartSizeBytes int64 = 64 * 1024 * 1024
	// MinAdaptivePartSizeBytes is the lower bound for adaptive multipart sizing (16 MiB).
	MinAdaptivePartSizeBytes int64 = 16 * 1024 * 1024
	// MultipartConcurrency is the legacy default concurrent part worker count.
	MultipartConcurrency = 3
	// DefaultUploadConcurrency is the default per-file concurrent upload worker count.
	DefaultUploadConcurrency = config.DefaultUploadConcurrency
	// MinUploadConcurrency is the minimum configurable upload worker count.
	MinUploadConcurrency = config.MinUploadConcurrency
	// MaxUploadConcurrency is the maximum configurable upload worker count.
	MaxUploadConcurrency = config.MaxUploadConcurrency
	// MinPartSizeMB is the minimum custom multipart/range chunk size in MiB (R2 S3 5 MiB floor).
	MinPartSizeMB = config.MinPartSizeMB
	// MaxPartSizeMB is the maximum custom multipart/range chunk size in MiB.
	MaxPartSizeMB = config.MaxPartSizeMB
	// DefaultRelaySegmentBytes is the default single-segment ceiling (8.00 decimal GB).
	DefaultRelaySegmentBytes int64 = 8_000_000_000
	// MaxPartRetries is the maximum number of retry attempts per part after an initial failure.
	MaxPartRetries = 3

	segmentMarker = ".r2seg."
	oneMiBBytes   = int64(1024 * 1024)
)

// ErrObjectNotFound indicates that the requested R2 object does not exist.
var ErrObjectNotFound = errors.New("r2 object not found")

// ObjectMeta describes an R2 object and its relay synchronization user metadata.
type ObjectMeta struct {
	Key           string    `json:"key"`
	RelPath       string    `json:"relPath"`
	Size          int64     `json:"size"`
	SHA256        string    `json:"sha256"`
	OrigMtime     int64     `json:"origMtime"`
	LastModified  time.Time `json:"lastModified"`
	ETag          string    `json:"etag"`
	SegmentID     string    `json:"segmentId,omitempty"`
	SegmentIndex  int       `json:"segmentIndex,omitempty"`
	SegmentTotal  int       `json:"segmentTotal,omitempty"`
	SegmentOffset int64     `json:"segmentOffset,omitempty"`
	TotalSize     int64     `json:"totalSize,omitempty"`
	TotalSHA256   string    `json:"totalSha256,omitempty"`
}

// SegmentUploadSpec describes a single streaming byte range uploaded as part of a segmented relay.
type SegmentUploadSpec struct {
	SessionID    string
	SegmentIndex int
	SegmentTotal int
	Offset       int64
	Length       int64
	SegmentSHA   string
	TotalSize    int64
	TotalSHA     string
	MtimeUnix    int64
}

// DownloadResult summarizes the outcome of downloading a single object or segmented relay piece.
type DownloadResult struct {
	DestPath       string
	LogicalRelPath string
	Segmented      bool
	SegmentIndex   int
	SegmentTotal   int
	Finalized      bool
	FinalSize      int64
	FinalSHA256    string
}

// FormatSegmentRelPath encodes a logical relative path into its relay segment object suffix.
func FormatSegmentRelPath(relPath string, segIndex, segTotal int) string {
	return fmt.Sprintf("%s%s%06d_of_%06d", relPath, segmentMarker, segIndex, segTotal)
}

// ParseSegmentRelPath extracts the logical relative path and 1-based segment index/total from rawRel.
func ParseSegmentRelPath(rawRel string) (logicalRel string, segIndex int, segTotal int, ok bool) {
	markerIdx := strings.LastIndex(rawRel, segmentMarker)
	if markerIdx <= 0 {
		return rawRel, 0, 0, false
	}
	suffix := rawRel[markerIdx+len(segmentMarker):]
	if strings.ContainsAny(suffix, "/\\") {
		return rawRel, 0, 0, false
	}
	parts := strings.Split(suffix, "_of_")
	if len(parts) != 2 || len(parts[0]) < 6 || len(parts[1]) < 6 {
		return rawRel, 0, 0, false
	}
	if !isAllASCIIDigits(parts[0]) || !isAllASCIIDigits(parts[1]) {
		return rawRel, 0, 0, false
	}
	idx, err := strconv.Atoi(parts[0])
	if err != nil || idx <= 0 {
		return rawRel, 0, 0, false
	}
	total, err := strconv.Atoi(parts[1])
	if err != nil || total <= 0 || idx > total {
		return rawRel, 0, 0, false
	}
	logical := rawRel[:markerIdx]
	if strings.HasSuffix(logical, "/") || strings.HasSuffix(logical, "\\") {
		return rawRel, 0, 0, false
	}
	return logical, idx, total, true
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// ResolvePartSizeConfig resolves a configured MiB part size into byte chunk size and whether
// fixed-size chunking is active (partSizeMB <= 0 selects Auto mode with 64 MiB base / adaptive upload).
func ResolvePartSizeConfig(partSizeMB int) (partSizeBytes int64, fixed bool) {
	if partSizeMB <= config.AutoPartSizeMB {
		return PartSizeBytes, false
	}
	mb := partSizeMB
	if mb < MinPartSizeMB {
		mb = MinPartSizeMB
	} else if mb > MaxPartSizeMB {
		mb = MaxPartSizeMB
	}
	return int64(mb) * oneMiBBytes, true
}

// EffectiveFixedUploadPartSize returns the upload part size in bytes when fixed part sizing is enabled,
// raising it to a 1 MiB-aligned multiple only if payloadSize would exceed S3's 10,000-part limit.
func EffectiveFixedUploadPartSize(payloadSize, fixedPartSize int64) int64 {
	if fixedPartSize <= 0 {
		fixedPartSize = PartSizeBytes
	}
	target := fixedPartSize
	if payloadSize > 0 && ceilDiv(payloadSize, target) > maxMultipartParts {
		minForLimit := ceilDiv(payloadSize, maxMultipartParts)
		minForLimit = ceilDiv(minForLimit, oneMiBBytes) * oneMiBBytes
		if minForLimit > target {
			target = minForLimit
		}
	}
	return target
}

// EffectiveUploadPartSize returns the upload part size in bytes for payloadSize and concurrency.
// Custom non-default basePartSize values (such as small test chunk sizes) are returned unchanged.
func EffectiveUploadPartSize(payloadSize, basePartSize int64, concurrency int) int64 {
	if basePartSize <= 0 {
		basePartSize = PartSizeBytes
	}
	if basePartSize != PartSizeBytes {
		return basePartSize
	}
	if concurrency <= 1 || payloadSize <= MinAdaptivePartSizeBytes {
		return PartSizeBytes
	}
	if concurrency > MaxUploadConcurrency {
		concurrency = MaxUploadConcurrency
	}

	target := ceilDiv(payloadSize, int64(concurrency))
	target = ceilDiv(target, oneMiBBytes) * oneMiBBytes
	if target < MinAdaptivePartSizeBytes {
		target = MinAdaptivePartSizeBytes
	}
	if target > PartSizeBytes {
		target = PartSizeBytes
	}
	if ceilDiv(payloadSize, target) > maxMultipartParts {
		minForLimit := ceilDiv(payloadSize, maxMultipartParts)
		minForLimit = ceilDiv(minForLimit, oneMiBBytes) * oneMiBBytes
		if minForLimit > target {
			target = minForLimit
		}
	}
	return target
}

func normalizeUploadConcurrency(n int) int {
	if n < MinUploadConcurrency {
		return DefaultUploadConcurrency
	}
	if n > MaxUploadConcurrency {
		return MaxUploadConcurrency
	}
	return n
}

// ProgressEvent reports byte-level progress for hashing, uploading, downloading, or verifying.
type ProgressEvent struct {
	Stage      string `json:"stage"`
	BytesDone  int64  `json:"bytesDone"`
	BytesTotal int64  `json:"bytesTotal"`
}

// RemoteLedger stores bucket-shared monthly operation counts at <prefix>.usage-<YYYY-MM>.json.
type RemoteLedger struct {
	Month     string `json:"month"`
	ClassAOps int64  `json:"classAOps"`
	ClassBOps int64  `json:"classBOps"`
	UpdatedAt int64  `json:"updatedAt"`
}

// CompletedPart identifies an uploaded S3 multipart segment by 1-based PartNumber and ETag.
type CompletedPart struct {
	PartNumber int32
	ETag       string
}

// MultipartUploadInfo represents an in-progress S3 multipart upload on R2.
type MultipartUploadInfo struct {
	Key       string
	UploadID  string
	Initiated time.Time
}

// OpsCounterFunc records consumed Cloudflare R2 Class A and Class B operations.
type OpsCounterFunc func(classA, classB int64)

// RawS3API defines low-level S3 primitives against a single configured Cloudflare R2 bucket.
type RawS3API interface {
	PutSingle(ctx context.Context, key string, body io.Reader, size int64, metadata map[string]string) error
	CreateMultipart(ctx context.Context, key string, metadata map[string]string) (string, error)
	UploadPart(ctx context.Context, key, uploadID string, partNumber int32, body io.Reader, size int64) (string, error)
	CompleteMultipart(ctx context.Context, key, uploadID string, parts []CompletedPart) error
	AbortMultipart(ctx context.Context, key, uploadID string) error
	ListMultipartOlderThan(ctx context.Context, prefix string, cutoff time.Time) ([]MultipartUploadInfo, int64, error)
	GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
	HeadObject(ctx context.Context, key string) (ObjectMeta, bool, error)
	ListObjects(ctx context.Context, prefix string) ([]ObjectMeta, int64, error)
	DeleteObject(ctx context.Context, key string) error
}
