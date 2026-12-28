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

		n, readErr := f.Read(buf)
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
			return "", 0, fmt.Errorf("read %q for sha256: %w", path, readErr)
		}
	}

	return hex.EncodeToString(hasher.Sum(nil)), done, nil
}
