package r2

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
)

const hashStreamBufferBytes = 1024 * 1024 // 1 MiB constant streaming buffer

// ComputeFileSHA256 streams path in fixed-size chunks to compute its lowercase hex SHA-256
// and total byte size while honoring context cancellation and reporting byte progress.
func ComputeFileSHA256(ctx context.Context, path string, onProgress func(done, total int64)) (string, int64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}

	f, err := os.Open(path)
	if err != nil {
		return "", 0, fmt.Errorf("open %q for sha256: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()

	info, err := f.Stat()
	if err != nil {
		return "", 0, fmt.Errorf("stat %q for sha256: %w", path, err)
	}
	if info.IsDir() {
		return "", 0, fmt.Errorf("cannot hash directory %q", path)
	}

	total := info.Size()
	return streamSHA256(ctx, f, total, path, onProgress)
}

// ComputeSectionSHA256 streams the byte interval [offset, offset+length) of path using
// io.NewSectionReader and the shared 1 MiB buffer without creating temporary files.
func ComputeSectionSHA256(ctx context.Context, path string, offset, length int64, onProgress func(done, total int64)) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if offset < 0 || length < 0 {
		return "", fmt.Errorf("invalid section bounds offset=%d length=%d", offset, length)
	}

	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open %q for section sha256: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()

	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat %q for section sha256: %w", path, err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("cannot hash directory %q", path)
	}
	if offset > info.Size() || length > info.Size()-offset {
		return "", fmt.Errorf("section [%d, %d) exceeds size %d of %q", offset, offset+length, info.Size(), path)
	}

	sr := io.NewSectionReader(f, offset, length)
	sum, done, err := streamSHA256(ctx, sr, length, path, onProgress)
	if err != nil {
		return "", err
	}
	if done != length {
		return "", fmt.Errorf("short read hashing section [%d, %d) of %q: got %d bytes", offset, offset+length, path, done)
	}
	return sum, nil
}

func streamSHA256(ctx context.Context, r io.Reader, total int64, label string, onProgress func(done, total int64)) (string, int64, error) {
	hasher := sha256.New()

	if total == 0 {
		if onProgress != nil {
			onProgress(0, 0)
		}
		if err := ctx.Err(); err != nil {
			return "", 0, err
		}
		return hex.EncodeToString(hasher.Sum(nil)), 0, nil
	}

	buf := make([]byte, hashStreamBufferBytes)
	var done int64
	for {
		if err := ctx.Err(); err != nil {
			return "", 0, err
		}

		n, readErr := r.Read(buf)
		if n > 0 {
			_, _ = hasher.Write(buf[:n])
			done += int64(n)
			if onProgress != nil {
				onProgress(done, total)
			}
			if err := ctx.Err(); err != nil {
				return "", 0, err
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return "", 0, fmt.Errorf("read %q for sha256: %w", label, readErr)
		}
	}

	return hex.EncodeToString(hasher.Sum(nil)), done, nil
}
