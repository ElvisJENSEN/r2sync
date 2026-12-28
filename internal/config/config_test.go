package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestConfigNormalizeAndPersist(t *testing.T) {
	// 1. Default normalization: empty prefix -> "sync-relay/", invalid poll interval -> 60, empty role -> uploader.
	empty := (Config{}).Normalized()
	if empty.Role != RoleUploader {
		t.Fatalf("expected default Role %q, got %q", RoleUploader, empty.Role)
	}
	if empty.Prefix != "sync-relay/" {
		t.Fatalf("expected default Prefix %q, got %q", "sync-relay/", empty.Prefix)
	}
	if empty.PollIntervalSec != 60 {
		t.Fatalf("expected default PollIntervalSec 60, got %d", empty.PollIntervalSec)
	}

	// 2. Custom prefix normalization.
	prefixCases := []struct {
		in   string
		want string
	}{
		{"", "sync-relay/"},
		{"   ", "sync-relay/"},
		{"/", "sync-relay/"},
		{"my-box", "my-box/"},
		{"my-box/", "my-box/"},
		{"/my-box/", "my-box/"},
		{"team\\nested", "team/nested/"},
	}
	for _, tc := range prefixCases {
		got := (Config{Prefix: tc.in}).Normalized().Prefix
		if got != tc.want {
			t.Errorf("Prefix(%q).Normalized() = %q, want %q", tc.in, got, tc.want)
		}
	}

	// 3. PollIntervalSec normalization (allowed: 30, 60, 300; anything else -> 60).
	pollCases := []struct {
		in   int
		want int
	}{
		{30, 30},
		{60, 60},
		{300, 300},
		{0, 60},
		{-10, 60},
		{15, 60},
		{120, 60},
	}
	for _, tc := range pollCases {
		got := (Config{PollIntervalSec: tc.in}).Normalized().PollIntervalSec
		if got != tc.want {
			t.Errorf("PollIntervalSec(%d).Normalized() = %d, want %d", tc.in, got, tc.want)
		}
	}

	// 4. Persist & round-trip all fields with 0600 permissions on Unix.
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "nested", "config.json")

	// Loading non-existent path returns normalized default config.
	initial, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load non-existent config returned error: %v", err)
	}
	if initial.Prefix != "sync-relay/" || initial.PollIntervalSec != 60 || initial.Role != RoleUploader {
		t.Fatalf("unexpected initial defaults: %+v", initial)
	}

	toSave := Config{
		Role:            RoleDownloader,
		SyncDir:         filepath.Join(tmpDir, "downloads"),
		AccountID:       "acc-12345",
		AccessKeyID:     "ak-67890",
		SecretAccessKey: "sk-secret-xyz",
		BucketName:      "cross-border-relay",
		Prefix:          "my-box",
		CFAPIToken:      "cf-token-abc",
		AutoUpload:      true,
		AutoDownload:    true,
		PollIntervalSec: 300,
	}

	if err := Save(cfgPath, toSave); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	if runtime.GOOS != "windows" {
		info, err := os.Stat(cfgPath)
		if err != nil {
			t.Fatalf("Stat saved config failed: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("expected saved config perm 0600, got %04o", perm)
		}
	}

	// Verify no temp files left behind.
	entries, err := os.ReadDir(filepath.Dir(cfgPath))
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "config.json" {
		t.Fatalf("expected only config.json in dir, got %v", entries)
	}

	// Verify camelCase JSON keys for frontend interoperability.
	rawBytes, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(rawBytes, &rawMap); err != nil {
		t.Fatalf("Unmarshal raw JSON failed: %v", err)
	}
	expectedKeys := []string{
		"role", "syncDir", "accountId", "accessKeyId", "secretAccessKey",
		"bucketName", "prefix", "cfApiToken", "autoUpload", "autoDownload", "pollIntervalSec",
	}
	for _, k := range expectedKeys {
		if _, ok := rawMap[k]; !ok {
			t.Errorf("expected JSON key %q in saved config, got map keys: %v", k, rawMap)
		}
	}

	loaded, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load saved config failed: %v", err)
	}
	wantLoaded := toSave.Normalized()
	if loaded != wantLoaded {
		t.Fatalf("loaded config mismatch:\ngot:  %+v\nwant: %+v", loaded, wantLoaded)
	}

	// 5. ValidateForSync rejects missing required fields and accepts valid config (even without CFAPIToken).
	validCfg := wantLoaded
	validCfg.CFAPIToken = ""
	if err := validCfg.ValidateForSync(); err != nil {
		t.Fatalf("expected validCfg.ValidateForSync() to succeed, got: %v", err)
	}

	missingChecks := []struct {
		name   string
		mutate func(*Config)
	}{
		{"AccountID", func(c *Config) { c.AccountID = "   " }},
		{"AccessKeyID", func(c *Config) { c.AccessKeyID = "" }},
		{"SecretAccessKey", func(c *Config) { c.SecretAccessKey = "" }},
		{"BucketName", func(c *Config) { c.BucketName = "" }},
		{"SyncDir", func(c *Config) { c.SyncDir = "" }},
	}
	for _, tc := range missingChecks {
		broken := validCfg
		tc.mutate(&broken)
		if err := broken.ValidateForSync(); err == nil {
			t.Errorf("ValidateForSync() should reject missing %s, but returned nil", tc.name)
		}
	}
}

func TestDefaultConfigPath(t *testing.T) {
	p, err := DefaultConfigPath()
	if err != nil {
		t.Fatalf("DefaultConfigPath returned error: %v", err)
	}
	wantSuffix := filepath.Join("r2sync", "config.json")
	if !strings.HasSuffix(p, wantSuffix) {
		t.Fatalf("expected DefaultConfigPath %q to end with %q", p, wantSuffix)
	}
}
