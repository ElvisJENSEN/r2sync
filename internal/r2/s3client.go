package r2

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"

	"syncfiles/internal/config"
)

// S3Client implements RawS3API using AWS SDK for Go v2 against Cloudflare R2.
type S3Client struct {
	client      *s3.Client
	bucket      string
	prefix      string
	filesPrefix string
}

var _ RawS3API = (*S3Client)(nil)

// NewS3Client builds an R2-compatible S3Client targeting https://<AccountID>.r2.cloudflarestorage.com
// with region "auto", WhenRequired checksum compatibility, and mandatory STANDARD storage class.
func NewS3Client(cfg config.Config) (*S3Client, error) {
	norm := cfg.Normalized()
	if norm.AccountID == "" {
		return nil, errors.New("accountId is required")
	}
	endpoint := fmt.Sprintf("https://%s.r2.cloudflarestorage.com", norm.AccountID)
	return newS3ClientWithEndpoint(norm, endpoint, nil)
}

func newS3ClientWithEndpoint(cfg config.Config, baseEndpoint string, httpClient s3.HTTPClient) (*S3Client, error) {
	norm := cfg.Normalized()
	if norm.AccountID == "" {
		return nil, errors.New("accountId is required")
	}
	if norm.AccessKeyID == "" {
		return nil, errors.New("accessKeyId is required")
	}
	if norm.SecretAccessKey == "" {
		return nil, errors.New("secretAccessKey is required")
	}
	if norm.BucketName == "" {
		return nil, errors.New("bucketName is required")
	}
	if strings.TrimSpace(baseEndpoint) == "" {
		return nil, errors.New("baseEndpoint is required")
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(
		context.Background(),
		awsconfig.WithRegion("auto"),
		awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(norm.AccessKeyID, norm.SecretAccessKey, ""),
		),
		awsconfig.WithSharedConfigFiles([]string{}),
		awsconfig.WithSharedCredentialsFiles([]string{}),
		awsconfig.WithRetryMaxAttempts(1),
		awsconfig.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
		awsconfig.WithResponseChecksumValidation(aws.ResponseChecksumValidationWhenRequired),
	)
	if err != nil {
		return nil, fmt.Errorf("load R2 AWS config: %w", err)
	}

	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(baseEndpoint)
		o.Region = "auto"
		o.UsePathStyle = true
		o.RetryMaxAttempts = 1
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		if httpClient != nil {
			o.HTTPClient = httpClient
		} else {
			o.HTTPClient = &http.Client{
				Transport: newR2HTTPTransport(norm.UploadConcurrency),
			}
		}
	})

	return &S3Client{
		client:      s3Client,
		bucket:      norm.BucketName,
		prefix:      norm.Prefix,
		filesPrefix: norm.Prefix + "files/",
	}, nil
}

func newR2HTTPTransport(concurrency int) *http.Transport {
	pool := normalizeUploadConcurrency(concurrency) * 2
	if pool < 16 {
		pool = 16
	}

	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		tr = base.Clone()
	} else {
		tr = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   30 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
	}

	// Disable HTTP/2 single-connection multiplexing so concurrent UploadPart calls
	// spread across independent HTTP/1.1 TCP connections.
	tr.ForceAttemptHTTP2 = false
	tr.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
	tr.MaxIdleConns = pool * 2
	tr.MaxIdleConnsPerHost = pool
	tr.MaxConnsPerHost = pool
	return tr
}

// PutSingle uploads a single object using StorageClass STANDARD.
func (c *S3Client) PutSingle(ctx context.Context, key string, body io.Reader, size int64, metadata map[string]string) error {
	input := &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentLength: aws.Int64(size),
		StorageClass:  types.StorageClassStandard,
		Metadata:      metadata,
	}
	_, err := c.client.PutObject(ctx, input)
	return err
}

// CreateMultipart initiates an S3 multipart upload using StorageClass STANDARD.
func (c *S3Client) CreateMultipart(ctx context.Context, key string, metadata map[string]string) (string, error) {
	out, err := c.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket:       aws.String(c.bucket),
		Key:          aws.String(key),
		StorageClass: types.StorageClassStandard,
		Metadata:     metadata,
	})
	if err != nil {
		return "", err
	}
	uploadID := aws.ToString(out.UploadId)
	if uploadID == "" {
		return "", errors.New("CreateMultipartUpload returned empty uploadId")
	}
	return uploadID, nil
}

// UploadPart uploads a single 1-based part and returns its unquoted ETag.
func (c *S3Client) UploadPart(ctx context.Context, key, uploadID string, partNumber int32, body io.Reader, size int64) (string, error) {
	out, err := c.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(key),
		UploadId:      aws.String(uploadID),
		PartNumber:    aws.Int32(partNumber),
		Body:          body,
		ContentLength: aws.Int64(size),
	})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.ETag), nil
}

// CompleteMultipart commits an uploaded multipart object with parts ordered by PartNumber ascending.
func (c *S3Client) CompleteMultipart(ctx context.Context, key, uploadID string, parts []CompletedPart) error {
	ordered := make([]CompletedPart, len(parts))
	copy(ordered, parts)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].PartNumber < ordered[j].PartNumber
	})

	s3Parts := make([]types.CompletedPart, len(ordered))
	for i, p := range ordered {
		s3Parts[i] = types.CompletedPart{
			PartNumber: aws.Int32(p.PartNumber),
			ETag:       aws.String(p.ETag),
		}
	}

	_, err := c.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(c.bucket),
		Key:      aws.String(key),
		UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: s3Parts,
		},
	})
	return err
}

// AbortMultipart aborts an in-progress multipart upload (free operation on R2).
func (c *S3Client) AbortMultipart(ctx context.Context, key, uploadID string) error {
	_, err := c.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(c.bucket),
		Key:      aws.String(key),
		UploadId: aws.String(uploadID),
	})
	if err != nil && isS3NotFound(err) {
		return nil
	}
	return err
}

// ListMultipartOlderThan paginates ListMultipartUploads under prefix, returning uploads initiated
// at or before cutoff along with the exact number of ListMultipartUploads pages consumed.
func (c *S3Client) ListMultipartOlderThan(ctx context.Context, prefix string, cutoff time.Time) ([]MultipartUploadInfo, int64, error) {
	var (
		stale          []MultipartUploadInfo
		pages          int64
		keyMarker      *string
		uploadIDMarker *string
	)

	for {
		input := &s3.ListMultipartUploadsInput{
			Bucket:         aws.String(c.bucket),
			KeyMarker:      keyMarker,
			UploadIdMarker: uploadIDMarker,
		}
		if prefix != "" {
			input.Prefix = aws.String(prefix)
		}

		pages++
		out, err := c.client.ListMultipartUploads(ctx, input)
		if err != nil {
			return nil, pages, err
		}

		for _, u := range out.Uploads {
			initiated := aws.ToTime(u.Initiated)
			if !initiated.IsZero() && !initiated.After(cutoff) {
				stale = append(stale, MultipartUploadInfo{
					Key:       aws.ToString(u.Key),
					UploadID:  aws.ToString(u.UploadId),
					Initiated: initiated,
				})
			}
		}

		if !aws.ToBool(out.IsTruncated) {
			break
		}
		nextKey := aws.ToString(out.NextKeyMarker)
		nextUID := aws.ToString(out.NextUploadIdMarker)
		if nextKey == "" && nextUID == "" {
			break
		}
		keyMarker = out.NextKeyMarker
		uploadIDMarker = out.NextUploadIdMarker
	}

	return stale, pages, nil
}

// GetRange performs a GetObject call. When length <= 0 (e.g. 0 B files or full JSON ledgers),
// no HTTP Range header is sent; when length > 0, sends Range: bytes=<offset>-<offset+length-1>.
func (c *S3Client) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 {
		return nil, fmt.Errorf("negative range offset %d", offset)
	}

	input := &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	}
	if length > 0 {
		end := offset + length - 1
		input.Range = aws.String(fmt.Sprintf("bytes=%d-%d", offset, end))
	}

	out, err := c.client.GetObject(ctx, input)
	if err != nil {
		if isS3NotFound(err) {
			return nil, fmt.Errorf("%s: %w", key, ErrObjectNotFound)
		}
		return nil, err
	}
	return out.Body, nil
}

// HeadObject queries metadata for key, returning (ObjectMeta{}, false, nil) on 404/NotFound.
func (c *S3Client) HeadObject(ctx context.Context, key string) (ObjectMeta, bool, error) {
	out, err := c.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isS3NotFound(err) {
			return ObjectMeta{}, false, nil
		}
		return ObjectMeta{}, false, err
	}

	size := aws.ToInt64(out.ContentLength)
	if size == 0 {
		if rawSize := lookupMetaValue(out.Metadata, "size"); rawSize != "" {
			if parsed, perr := strconv.ParseInt(rawSize, 10, 64); perr == nil {
				size = parsed
			}
		}
	}

	var origMtime int64
	if rawMtime := lookupMetaValue(out.Metadata, "mtime"); rawMtime != "" {
		if parsed, perr := strconv.ParseInt(rawMtime, 10, 64); perr == nil {
			origMtime = parsed
		}
	}

	meta := ObjectMeta{
		Key:          key,
		RelPath:      c.deriveRelPath(key, ""),
		Size:         size,
		SHA256:       strings.ToLower(strings.TrimSpace(lookupMetaValue(out.Metadata, "sha256"))),
		OrigMtime:    origMtime,
		LastModified: aws.ToTime(out.LastModified),
		ETag:         strings.Trim(aws.ToString(out.ETag), "\""),
	}
	populateSegmentMeta(&meta, out.Metadata)
	return meta, true, nil
}

// ListObjects paginates ListObjectsV2 under prefix and returns all objects plus page count consumed.
func (c *S3Client) ListObjects(ctx context.Context, prefix string) ([]ObjectMeta, int64, error) {
	var (
		objects   []ObjectMeta
		pages     int64
		contToken *string
	)

	for {
		input := &s3.ListObjectsV2Input{
			Bucket:            aws.String(c.bucket),
			ContinuationToken: contToken,
		}
		if prefix != "" {
			input.Prefix = aws.String(prefix)
		}

		pages++
		out, err := c.client.ListObjectsV2(ctx, input)
		if err != nil {
			return nil, pages, err
		}

		for _, obj := range out.Contents {
			k := aws.ToString(obj.Key)
			meta := ObjectMeta{
				Key:          k,
				RelPath:      c.deriveRelPath(k, prefix),
				Size:         aws.ToInt64(obj.Size),
				LastModified: aws.ToTime(obj.LastModified),
				ETag:         strings.Trim(aws.ToString(obj.ETag), "\""),
			}
			populateSegmentMeta(&meta, nil)
			objects = append(objects, meta)
		}

		if !aws.ToBool(out.IsTruncated) {
			break
		}
		if aws.ToString(out.NextContinuationToken) == "" {
			break
		}
		contToken = out.NextContinuationToken
	}

	return objects, pages, nil
}

// DeleteObject removes key from the configured R2 bucket.
func (c *S3Client) DeleteObject(ctx context.Context, key string) error {
	_, err := c.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	return err
}

func (c *S3Client) deriveRelPath(key, listPrefix string) string {
	if c.filesPrefix != "" && strings.HasPrefix(key, c.filesPrefix) {
		return strings.TrimPrefix(key, c.filesPrefix)
	}
	if listPrefix != "" && strings.HasPrefix(key, listPrefix) {
		return strings.TrimPrefix(key, listPrefix)
	}
	if c.prefix != "" && strings.HasPrefix(key, c.prefix) {
		return strings.TrimPrefix(key, c.prefix)
	}
	return key
}

func populateSegmentMeta(meta *ObjectMeta, rawMeta map[string]string) {
	if logicalRel, segIdx, segTot, ok := ParseSegmentRelPath(meta.RelPath); ok {
		meta.RelPath = logicalRel
		meta.SegmentIndex = segIdx
		meta.SegmentTotal = segTot
	}
	if len(rawMeta) == 0 {
		return
	}
	if v := strings.TrimSpace(lookupMetaValue(rawMeta, "seg-id")); v != "" {
		meta.SegmentID = v
	}
	if rawIdx := strings.TrimSpace(lookupMetaValue(rawMeta, "seg-index")); rawIdx != "" {
		if parsed, err := strconv.Atoi(rawIdx); err == nil && parsed > 0 {
			meta.SegmentIndex = parsed
		}
	}
	if rawTot := strings.TrimSpace(lookupMetaValue(rawMeta, "seg-total")); rawTot != "" {
		if parsed, err := strconv.Atoi(rawTot); err == nil && parsed > 0 {
			meta.SegmentTotal = parsed
		}
	}
	if rawOffset := strings.TrimSpace(lookupMetaValue(rawMeta, "seg-offset")); rawOffset != "" {
		if parsed, err := strconv.ParseInt(rawOffset, 10, 64); err == nil && parsed >= 0 {
			meta.SegmentOffset = parsed
		}
	}
	if rawTotalSize := strings.TrimSpace(lookupMetaValue(rawMeta, "total-size")); rawTotalSize != "" {
		if parsed, err := strconv.ParseInt(rawTotalSize, 10, 64); err == nil && parsed >= 0 {
			meta.TotalSize = parsed
		}
	}
	if v := strings.ToLower(strings.TrimSpace(lookupMetaValue(rawMeta, "total-sha256"))); v != "" {
		meta.TotalSHA256 = v
	}
}

func lookupMetaValue(meta map[string]string, key string) string {
	if len(meta) == 0 {
		return ""
	}
	if v, ok := meta[key]; ok {
		return v
	}
	for k, v := range meta {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

func isS3NotFound(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrObjectNotFound) {
		return true
	}

	var noSuchKey *types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return true
	}
	var notFound *types.NotFound
	if errors.As(err, &notFound) {
		return true
	}
	var noSuchUpload *types.NoSuchUpload
	if errors.As(err, &noSuchUpload) {
		return true
	}

	var statusErr interface{ HTTPStatusCode() int }
	if errors.As(err, &statusErr) && statusErr.HTTPStatusCode() == http.StatusNotFound {
		return true
	}

	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound", "NoSuchUpload", "404":
			return true
		}
	}
	return false
}
