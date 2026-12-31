package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"syncfiles/internal/version"
)

// Role identifies whether the current desktop instance sends or receives relay files.
type Role string

const (
	RoleUploader   Role = "uploader"
	RoleDownloader Role = "downloader"

	defaultPrefix          = "sync-relay/"
	defaultPollIntervalSec = 60

	DefaultUploadConcurrency = 8
	MinUploadConcurrency     = 1
	MaxUploadConcurrency     = 16

	AutoPartSizeMB = 0
	MinPartSizeMB  = 5
	MaxPartSizeMB  = 512
)

// Config holds persisted user settings and Cloudflare R2 credentials.
type Config struct {
	Role              Role   `json:"role"`
	SyncDir           string `json:"syncDir"`
	AccountID         string `json:"accountId"`
	AccessKeyID       string `json:"accessKeyId"`
	SecretAccessKey   string `json:"secretAccessKey"`
	BucketName        string `json:"bucketName"`
	Prefix            string `json:"prefix"`
	CFAPIToken        string `json:"cfApiToken"`
	AutoUpload        bool   `json:"autoUpload"`
	AutoDownload      bool   `json:"autoDownload"`
	PollIntervalSec   int    `json:"pollIntervalSec"`
	UploadConcurrency int    `json:"uploadConcurrency"`
	PartSizeMB        int    `json:"partSizeMb"`
	AutoUpdate        bool   `json:"autoUpdate"`
	GitHubRepo        string `json:"githubRepo"`
}

var configMu sync.RWMutex

// DefaultConfig returns the normalized default configuration for fresh installs
// and v1.0 config migration.
func DefaultConfig() Config {
	return (Config{
		AutoUpdate:        true,
		UploadConcurrency: DefaultUploadConcurrency,
		GitHubRepo:        version.DefaultGitHubRepo,
	}).Normalized()
}

// DefaultConfigPath returns the OS-standard user configuration file path for r2sync.
func DefaultConfigPath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("resolve user config dir: %w", err)
	}
	return filepath.Join(dir, "r2sync", "config.json"), nil
}

// Normalized returns a copy of Config with canonical defaults, trimmed strings,
// forward-slash prefix ending in "/", and a valid poll interval (30, 60, or 300s).
func (c Config) Normalized() Config {
	if c.Role != RoleUploader && c.Role != RoleDownloader {
		c.Role = RoleUploader
	}

	c.SyncDir = strings.TrimSpace(c.SyncDir)
	c.AccountID = strings.TrimSpace(c.AccountID)
	c.AccessKeyID = strings.TrimSpace(c.AccessKeyID)
	c.SecretAccessKey = strings.TrimSpace(c.SecretAccessKey)
	c.BucketName = strings.TrimSpace(c.BucketName)
	c.CFAPIToken = strings.TrimSpace(c.CFAPIToken)

	p := strings.TrimSpace(c.Prefix)
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.Trim(p, "/")
	if p != "" {
		p = path.Clean(p)
	}
	if p == "" || p == "." {
		c.Prefix = defaultPrefix
	} else {
		c.Prefix = p + "/"
	}

	switch c.PollIntervalSec {
	case 30, 60, 300:
	default:
		c.PollIntervalSec = defaultPollIntervalSec
	}

	if c.UploadConcurrency < MinUploadConcurrency {
		c.UploadConcurrency = DefaultUploadConcurrency
	} else if c.UploadConcurrency > MaxUploadConcurrency {
		c.UploadConcurrency = MaxUploadConcurrency
	}

	if c.PartSizeMB <= AutoPartSizeMB {
		c.PartSizeMB = AutoPartSizeMB
	} else if c.PartSizeMB < MinPartSizeMB {
		c.PartSizeMB = MinPartSizeMB
	} else if c.PartSizeMB > MaxPartSizeMB {
		c.PartSizeMB = MaxPartSizeMB
	}

	c.GitHubRepo = version.NormalizeGitHubRepo(c.GitHubRepo)

	return c
}

// ValidateForSync checks that all required fields for starting a sync operation are set.
func (c Config) ValidateForSync() error {
	if strings.TrimSpace(c.SyncDir) == "" {
		return errors.New("syncDir is required")
	}
	if strings.TrimSpace(c.AccountID) == "" {
		return errors.New("accountId is required")
	}
	if strings.TrimSpace(c.AccessKeyID) == "" {
		return errors.New("accessKeyId is required")
	}
	if strings.TrimSpace(c.SecretAccessKey) == "" {
		return errors.New("secretAccessKey is required")
	}
	if strings.TrimSpace(c.BucketName) == "" {
		return errors.New("bucketName is required")
	}
	return nil
}

// Load reads and normalizes Config from path. If path does not exist yet, Load
// returns a default normalized Config with no error.
func Load(path string) (Config, error) {
	if strings.TrimSpace(path) == "" {
		return Config{}, errors.New("config path is empty")
	}

	configMu.RLock()
	defer configMu.RUnlock()

	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return DefaultConfig(), nil
		}
		return Config{}, fmt.Errorf("read config %q: %w", path, err)
	}

	cfg := DefaultConfig()
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return Config{}, fmt.Errorf("decode config %q: %w", path, err)
	}
	return cfg.Normalized(), nil
}

// Save normalizes cfg and writes it atomically to path with 0600 permissions,
// closing the temporary file handle before os.Rename for Windows 10 compatibility.
func Save(path string, cfg Config) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("config path is empty")
	}

	normalized := cfg.Normalized()
	payload, err := json.MarshalIndent(normalized, "", "  ")
	if err != nil {
		return fmt.Errorf("encode config: %w", err)
	}
	payload = append(payload, '\n')

	configMu.Lock()
	defer configMu.Unlock()

	return writeFileAtomic(path, payload, 0o600)
}

func writeFileAtomic(targetPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create config dir %q: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".r2sync-cfg-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp config file: %w", err)
	}
	tmpName := tmp.Name()
	closed := false
	renamed := false
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		if !renamed {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(perm); err != nil {
		return fmt.Errorf("chmod temp config file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write temp config file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync temp config file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp config file: %w", err)
	}
	closed = true

	if err := os.Rename(tmpName, targetPath); err != nil {
		return fmt.Errorf("rename temp config file to %q: %w", targetPath, err)
	}
	renamed = true
	return nil
}
