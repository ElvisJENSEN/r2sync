package r2

import (
	"context"
	"errors"
	"io"
	"time"
)

const (
	// PartSizeBytes is the fixed 64 MiB chunk threshold and multipart/range unit.
	PartSizeBytes int64 = 64 * 1024 * 1024
	// MultipartConcurrency is the per-file concurrent part worker count for files > PartSizeBytes.
	MultipartConcurrency = 3
	// MaxPartRetries is the maximum number of retry attempts per part after an initial failure.
	MaxPartRetries = 3
)

// ErrObjectNotFound indicates that the requested R2 object does not exist.
var ErrObjectNotFound = errors.New("r2 object not found")

// ObjectMeta describes an R2 object and its relay synchronization user metadata.
type ObjectMeta struct {
	Key          string    `json:"key"`
	RelPath      string    `json:"relPath"`
	Size         int64     `json:"size"`
	SHA256       string    `json:"sha256"`
	OrigMtime    int64     `json:"origMtime"`
	LastModified time.Time `json:"lastModified"`
	ETag         string    `json:"etag"`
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
