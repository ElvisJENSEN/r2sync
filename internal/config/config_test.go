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
		"uploadConcurrency", "partSizeMb", "autoUpdate", "githubRepo",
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

func TestConfigV1MigrationAndExplicitAutoUpdateFalse(t *testing.T) {
	if DefaultUploadConcurrency != 8 || MinUploadConcurrency != 1 || MaxUploadConcurrency != 16 {
		t.Fatalf("unexpected concurrency constants: default=%d min=%d max=%d",
			DefaultUploadConcurrency, MinUploadConcurrency, MaxUploadConcurrency)
	}

	def := DefaultConfig()
	if def.UploadConcurrency != 8 || !def.AutoUpdate || def.GitHubRepo != "ElvisJENSEN/r2sync" {
		t.Fatalf("unexpected DefaultConfig(): %+v", def)
	}

	empty := (Config{}).Normalized()
	if empty.UploadConcurrency != 8 || empty.GitHubRepo != "ElvisJENSEN/r2sync" || empty.AutoUpdate {
		t.Fatalf("unexpected (Config{}).Normalized(): %+v", empty)
	}

	// Non-existent file returns DefaultConfig() (AutoUpdate == true).
	tmpDir := t.TempDir()
	missingPath := filepath.Join(tmpDir, "missing.json")
	missingCfg, err := Load(missingPath)
	if err != nil {
		t.Fatalf("Load missing config returned error: %v", err)
	}
	if missingCfg.UploadConcurrency != 8 || !missingCfg.AutoUpdate || missingCfg.GitHubRepo != "ElvisJENSEN/r2sync" {
		t.Fatalf("unexpected missing-file defaults: %+v", missingCfg)
	}

	// Raw v1.0 JSON lacking uploadConcurrency, autoUpdate, and githubRepo migrates cleanly.
	v1Path := filepath.Join(tmpDir, "v1-config.json")
	v1Raw := `{
  "role": "uploader",
  "syncDir": "/tmp/sync",
  "accountId": "acc-1",
  "accessKeyId": "ak-1",
  "secretAccessKey": "sk-1",
  "bucketName": "bucket-1",
  "prefix": "relay",
  "cfApiToken": "tok-1",
  "autoUpload": true,
  "autoDownload": false,
  "pollIntervalSec": 30
}`
	if err := os.WriteFile(v1Path, []byte(v1Raw), 0o600); err != nil {
		t.Fatalf("WriteFile v1 config failed: %v", err)
	}
	migrated, err := Load(v1Path)
	if err != nil {
		t.Fatalf("Load v1 config failed: %v", err)
	}
	if migrated.UploadConcurrency != 8 {
		t.Fatalf("expected migrated UploadConcurrency 8, got %d", migrated.UploadConcurrency)
	}
	if !migrated.AutoUpdate {
		t.Fatalf("expected migrated AutoUpdate true, got false")
	}
	if migrated.GitHubRepo != "ElvisJENSEN/r2sync" {
		t.Fatalf("expected migrated GitHubRepo %q, got %q", "ElvisJENSEN/r2sync", migrated.GitHubRepo)
	}
	if migrated.Prefix != "relay/" || migrated.PollIntervalSec != 30 || !migrated.AutoUpload {
		t.Fatalf("v1 fields were not preserved: %+v", migrated)
	}

	// UploadConcurrency clamping/normalization.
	concurrencyCases := []struct {
		in   int
		want int
	}{
		{0, 8},
		{-3, 8},
		{1, 1},
		{16, 16},
		{32, 16},
	}
	for _, tc := range concurrencyCases {
		got := (Config{UploadConcurrency: tc.in}).Normalized().UploadConcurrency
		if got != tc.want {
			t.Errorf("UploadConcurrency(%d).Normalized() = %d, want %d", tc.in, got, tc.want)
		}
	}

	// Saving explicit AutoUpdate: false preserves false across Normalized() and Load().
	explicitPath := filepath.Join(tmpDir, "explicit-config.json")
	explicitCfg := Config{
		Role:              RoleUploader,
		SyncDir:           "/tmp/sync",
		UploadConcurrency: 12,
		AutoUpdate:        false,
		GitHubRepo:        "https://github.com/ElvisJENSEN/r2sync",
	}
	if explicitCfg.Normalized().AutoUpdate {
		t.Fatalf("Normalized() overwrote explicit AutoUpdate: false with true")
	}
	if err := Save(explicitPath, explicitCfg); err != nil {
		t.Fatalf("Save explicit config failed: %v", err)
	}
	reloaded, err := Load(explicitPath)
	if err != nil {
		t.Fatalf("Load explicit config failed: %v", err)
	}
	if reloaded.AutoUpdate {
		t.Fatalf("expected reloaded AutoUpdate false, got true")
	}
	if reloaded.UploadConcurrency != 12 {
		t.Fatalf("expected reloaded UploadConcurrency 12, got %d", reloaded.UploadConcurrency)
	}
	if reloaded.GitHubRepo != "ElvisJENSEN/r2sync" {
		t.Fatalf("expected reloaded GitHubRepo %q, got %q", "ElvisJENSEN/r2sync", reloaded.GitHubRepo)
	}
}

func TestConfigPartSizeMBNormalizationAndMigration(t *testing.T) {
	if AutoPartSizeMB != 0 || MinPartSizeMB != 5 || MaxPartSizeMB != 512 {
		t.Fatalf("unexpected partSizeMb constants: auto=%d min=%d max=%d",
			AutoPartSizeMB, MinPartSizeMB, MaxPartSizeMB)
	}

	if got := DefaultConfig().PartSizeMB; got != 0 {
		t.Fatalf("DefaultConfig().PartSizeMB = %d, want 0", got)
	}

	tmpDir := t.TempDir()

	// Loading legacy JSON without "partSizeMb" yields PartSizeMB == 0.
	legacyPath := filepath.Join(tmpDir, "legacy.json")
	legacyRaw := `{
  "role": "uploader",
  "syncDir": "/tmp/sync",
  "accountId": "acc-1",
  "accessKeyId": "ak-1",
  "secretAccessKey": "sk-1",
  "bucketName": "bucket-1",
  "prefix": "relay",
  "pollIntervalSec": 60,
  "uploadConcurrency": 8,
  "autoUpdate": true
}`
	if err := os.WriteFile(legacyPath, []byte(legacyRaw), 0o600); err != nil {
		t.Fatalf("WriteFile legacy config: %v", err)
	}
	legacyCfg, err := Load(legacyPath)
	if err != nil {
		t.Fatalf("Load legacy config: %v", err)
	}
	if legacyCfg.PartSizeMB != 0 {
		t.Fatalf("legacy config PartSizeMB = %d, want 0", legacyCfg.PartSizeMB)
	}

	// Normalization table: -10 -> 0, 0 -> 0, 1 -> 5, 4 -> 5, 5 -> 5, 64 -> 64, 512 -> 512, 1024 -> 512.
	normCases := []struct {
		in   int
		want int
	}{
		{-10, 0},
		{0, 0},
		{1, 5},
		{4, 5},
		{5, 5},
		{64, 64},
		{512, 512},
		{1024, 512},
	}
	for _, tc := range normCases {
		got := (Config{PartSizeMB: tc.in}).Normalized().PartSizeMB
		if got != tc.want {
			t.Errorf("(Config{PartSizeMB: %d}).Normalized().PartSizeMB = %d, want %d", tc.in, got, tc.want)
		}

		// Also verify hand-edited JSON loads with identical normalization.
		handPath := filepath.Join(tmpDir, "hand-edited.json")
		handJSON, err := json.Marshal(map[string]any{
			"role":       "uploader",
			"partSizeMb": tc.in,
		})
		if err != nil {
			t.Fatalf("Marshal hand JSON: %v", err)
		}
		if err := os.WriteFile(handPath, handJSON, 0o600); err != nil {
			t.Fatalf("WriteFile hand JSON: %v", err)
		}
		loadedHand, err := Load(handPath)
		if err != nil {
			t.Fatalf("Load hand JSON(%d): %v", tc.in, err)
		}
		if loadedHand.PartSizeMB != tc.want {
			t.Errorf("Load hand JSON(partSizeMb=%d) -> %d, want %d", tc.in, loadedHand.PartSizeMB, tc.want)
		}
	}

	// Save + Load round-trip preserves PartSizeMB: 32 and PartSizeMB: 0.
	for _, roundTripVal := range []int{32, 0} {
		rtPath := filepath.Join(tmpDir, "roundtrip.json")
		cfg := DefaultConfig()
		cfg.PartSizeMB = roundTripVal
		if err := Save(rtPath, cfg); err != nil {
			t.Fatalf("Save(PartSizeMB=%d) failed: %v", roundTripVal, err)
		}
		gotCfg, err := Load(rtPath)
		if err != nil {
			t.Fatalf("Load(PartSizeMB=%d) failed: %v", roundTripVal, err)
		}
		if gotCfg.PartSizeMB != roundTripVal {
			t.Fatalf("round-trip PartSizeMB = %d, want %d", gotCfg.PartSizeMB, roundTripVal)
		}
	}
}
