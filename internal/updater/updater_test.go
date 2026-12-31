package updater

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"syncfiles/internal/config"
)

func buildTestMacAppZip(t *testing.T, binaryContent []byte, extraEntries map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	hdr := &zip.FileHeader{
		Name:   "r2sync.app/Contents/MacOS/r2sync",
		Method: zip.Deflate,
	}
	hdr.SetMode(0o755)
	w, err := zw.CreateHeader(hdr)
	if err != nil {
		t.Fatalf("create macOS binary zip entry: %v", err)
	}
	if _, err := w.Write(binaryContent); err != nil {
		t.Fatalf("write macOS binary zip entry: %v", err)
	}

	plistHdr := &zip.FileHeader{
		Name:   "r2sync.app/Contents/Info.plist",
		Method: zip.Deflate,
	}
	plistHdr.SetMode(0o644)
	pw, err := zw.CreateHeader(plistHdr)
	if err != nil {
		t.Fatalf("create Info.plist zip entry: %v", err)
	}
	if _, err := pw.Write([]byte("<plist></plist>")); err != nil {
		t.Fatalf("write Info.plist zip entry: %v", err)
	}

	for name, content := range extraEntries {
		eh := &zip.FileHeader{
			Name:   name,
			Method: zip.Deflate,
		}
		eh.SetMode(0o644)
		ew, err := zw.CreateHeader(eh)
		if err != nil {
			t.Fatalf("create extra zip entry %q: %v", name, err)
		}
		if _, err := ew.Write([]byte(content)); err != nil {
			t.Fatalf("write extra zip entry %q: %v", name, err)
		}
	}

	if err := zw.Close(); err != nil {
		t.Fatalf("close zip writer: %v", err)
	}
	return buf.Bytes()
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func waitFor(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func newReleaseServer(t *testing.T, releaseFn func(r *http.Request) (int, githubRelease), assets map[string][]byte) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/repos/") && strings.HasSuffix(r.URL.Path, "/releases/latest"):
			status, rel := releaseFn(r)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(rel)
		case strings.HasPrefix(r.URL.Path, "/download/"):
			name := strings.TrimPrefix(r.URL.Path, "/download/")
			data, ok := assets[name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestUpdaterDetectsNewerReleaseAndSkipsSameOrPrerelease(t *testing.T) {
	var (
		mu      sync.Mutex
		current githubRelease
	)
	var srvURL string
	srv := newReleaseServer(t, func(r *http.Request) (int, githubRelease) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path != "/repos/ElvisJENSEN/r2sync/releases/latest" {
			t.Errorf("unexpected API path: %s", r.URL.Path)
		}
		return http.StatusOK, current
	}, nil)
	srvURL = srv.URL

	setRelease := func(rel githubRelease) {
		mu.Lock()
		current = rel
		mu.Unlock()
	}

	// 1. Newer release detected for darwin/arm64 with AutoUpdate=false -> stops at StateAvailable.
	setRelease(githubRelease{
		TagName: "v1.2.0",
		HTMLURL: "https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.2.0",
		Body:    "Added relay improvements",
		Assets: []githubAsset{
			{
				Name:               "r2sync-darwin-arm64.zip",
				BrowserDownloadURL: srvURL + "/download/r2sync-darwin-arm64.zip",
				Size:               12345,
			},
			{
				Name:               "r2sync-windows-amd64.exe",
				BrowserDownloadURL: srvURL + "/download/r2sync-windows-amd64.exe",
				Size:               67890,
			},
		},
	})

	cfg := config.DefaultConfig()
	cfg.AutoUpdate = false

	macMgr := NewManager(cfg, ManagerOptions{
		CurrentVersion: "v1.1.0",
		APIBaseURL:     srvURL,
		CacheDir:       t.TempDir(),
		GOOS:           "darwin",
		GOARCH:         "arm64",
	})
	defer macMgr.Close()

	st, err := macMgr.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("darwin CheckNow: %v", err)
	}
	if st.State != StateAvailable {
		t.Fatalf("darwin state = %q, want %q (msg=%q)", st.State, StateAvailable, st.Message)
	}
	if st.LatestVersion != "v1.2.0" || st.AssetName != "r2sync-darwin-arm64.zip" || st.TotalBytes != 12345 {
		t.Fatalf("unexpected darwin status: %+v", st)
	}

	// 2. Newer release detected for windows/amd64.
	winMgr := NewManager(cfg, ManagerOptions{
		CurrentVersion: "v1.1.0",
		APIBaseURL:     srvURL,
		CacheDir:       t.TempDir(),
		GOOS:           "windows",
		GOARCH:         "amd64",
	})
	defer winMgr.Close()

	st, err = winMgr.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("windows CheckNow: %v", err)
	}
	if st.State != StateAvailable || st.AssetName != "r2sync-windows-amd64.exe" || st.TotalBytes != 67890 {
		t.Fatalf("unexpected windows status: %+v", st)
	}

	// 3. Same version -> StateUpToDate.
	setRelease(githubRelease{
		TagName: "v1.1.0",
		HTMLURL: "https://github.com/ElvisJENSEN/r2sync/releases/tag/v1.1.0",
		Assets: []githubAsset{
			{
				Name:               "r2sync-darwin-arm64.zip",
				BrowserDownloadURL: srvURL + "/download/r2sync-darwin-arm64.zip",
			},
		},
	})
	st, err = macMgr.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("same version CheckNow: %v", err)
	}
	if st.State != StateUpToDate {
		t.Fatalf("same version state = %q, want %q", st.State, StateUpToDate)
	}

	// 4. Prerelease -> skipped, StateUpToDate.
	setRelease(githubRelease{
		TagName:    "v2.0.0-beta.1",
		Prerelease: true,
		Assets: []githubAsset{
			{
				Name:               "r2sync-darwin-arm64.zip",
				BrowserDownloadURL: srvURL + "/download/r2sync-darwin-arm64.zip",
			},
		},
	})
	st, err = macMgr.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("prerelease CheckNow: %v", err)
	}
	if st.State != StateUpToDate {
		t.Fatalf("prerelease state = %q, want %q", st.State, StateUpToDate)
	}
}

func TestUpdaterChecksumGuardIdleGateAndRollback(t *testing.T) {
	t.Run("missing checksum and tampered asset refused", func(t *testing.T) {
		tmp := t.TempDir()
		exePath := filepath.Join(tmp, "r2sync.exe")
		origContent := []byte("original-binary-v1.1.0")
		if err := os.WriteFile(exePath, origContent, 0o755); err != nil {
			t.Fatalf("write original exe: %v", err)
		}

		newContent := []byte("new-binary-v1.2.0")
		assets := map[string][]byte{
			"r2sync-windows-amd64.exe": newContent,
			"checksums.txt":            []byte(strings.Repeat("0", 64) + "  r2sync-windows-amd64.exe\n"),
		}
		var (
			mu  sync.Mutex
			rel githubRelease
		)
		srv := newReleaseServer(t, func(r *http.Request) (int, githubRelease) {
			mu.Lock()
			defer mu.Unlock()
			return http.StatusOK, rel
		}, assets)

		restarted := false
		cfg := config.DefaultConfig()
		cfg.AutoUpdate = true

		mgr := NewManager(cfg, ManagerOptions{
			CurrentVersion: "v1.1.0",
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache"),
			GOOS:           "windows",
			GOARCH:         "amd64",
			ExecutablePath: exePath,
			OnRestart: func(target string) error {
				restarted = true
				return nil
			},
		})
		defer mgr.Close()

		// Case A: neither checksums.txt nor asset.digest present.
		mu.Lock()
		rel = githubRelease{
			TagName: "v1.2.0",
			Assets: []githubAsset{
				{
					Name:               "r2sync-windows-amd64.exe",
					BrowserDownloadURL: srv.URL + "/download/r2sync-windows-amd64.exe",
					Size:               int64(len(newContent)),
				},
			},
		}
		mu.Unlock()

		st, err := mgr.CheckNow(context.Background())
		if err == nil || st.State != StateError || !strings.Contains(err.Error(), "SHA-256") {
			t.Fatalf("expected StateError mentioning SHA-256 without checksum, got state=%q err=%v", st.State, err)
		}
		if restarted {
			t.Fatalf("OnRestart must not run when checksum is missing")
		}
		got, _ := os.ReadFile(exePath)
		if !bytes.Equal(got, origContent) {
			t.Fatalf("original binary modified on missing checksum")
		}

		// Case B: checksums.txt has mismatched SHA-256.
		mu.Lock()
		rel = githubRelease{
			TagName: "v1.2.0",
			Assets: []githubAsset{
				{
					Name:               "r2sync-windows-amd64.exe",
					BrowserDownloadURL: srv.URL + "/download/r2sync-windows-amd64.exe",
					Size:               int64(len(newContent)),
				},
				{
					Name:               "checksums.txt",
					BrowserDownloadURL: srv.URL + "/download/checksums.txt",
				},
			},
		}
		mu.Unlock()

		st, err = mgr.CheckNow(context.Background())
		if err == nil || st.State != StateError || !strings.Contains(err.Error(), "校验失败") {
			t.Fatalf("expected StateError mentioning checksum mismatch, got state=%q err=%v", st.State, err)
		}
		if restarted {
			t.Fatalf("OnRestart must not run when checksum mismatches")
		}
		got, _ = os.ReadFile(exePath)
		if !bytes.Equal(got, origContent) {
			t.Fatalf("original binary modified on checksum mismatch")
		}
	})

	t.Run("idle gate parks in waiting_idle and applies on NotifyIdle with macOS bundle and asset digest", func(t *testing.T) {
		tmp := t.TempDir()
		appPath := filepath.Join(tmp, "r2sync.app")
		binDir := filepath.Join(appPath, "Contents", "MacOS")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatalf("mkdir mac app: %v", err)
		}
		exePath := filepath.Join(binDir, "r2sync")
		if err := os.WriteFile(exePath, []byte("mac-v1.1.0"), 0o755); err != nil {
			t.Fatalf("write old mac binary: %v", err)
		}

		newBin := []byte("mac-v1.2.0-updated")
		zipBytes := buildTestMacAppZip(t, newBin, nil)
		assets := map[string][]byte{
			"r2sync-darwin-arm64.zip": zipBytes,
		}
		srv := newReleaseServer(t, func(r *http.Request) (int, githubRelease) {
			return http.StatusOK, githubRelease{
				TagName: "v1.2.0",
				Assets: []githubAsset{
					{
						Name:               "r2sync-darwin-arm64.zip",
						BrowserDownloadURL: srvURL(r) + "/download/r2sync-darwin-arm64.zip",
						Size:               int64(len(zipBytes)),
						Digest:             "sha256:" + sha256Hex(zipBytes),
					},
				},
			}
		}, assets)

		var busy atomic.Bool
		busy.Store(true)

		var (
			mu          sync.Mutex
			restartPath string
			restarts    int
		)
		cfg := config.DefaultConfig()
		cfg.AutoUpdate = true

		mgr := NewManager(cfg, ManagerOptions{
			CurrentVersion: "v1.1.0",
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache"),
			GOOS:           "darwin",
			GOARCH:         "arm64",
			ExecutablePath: exePath,
			IsBusy:         busy.Load,
			OnRestart: func(target string) error {
				mu.Lock()
				restartPath = target
				restarts++
				mu.Unlock()
				return nil
			},
		})
		defer mgr.Close()

		st, err := mgr.CheckNow(context.Background())
		if err != nil {
			t.Fatalf("CheckNow while busy: %v", err)
		}
		if st.State != StateWaitingIdle {
			t.Fatalf("state while busy = %q, want %q (msg=%q)", st.State, StateWaitingIdle, st.Message)
		}

		// NotifyIdle while still busy must remain waiting_idle.
		mgr.NotifyIdle()
		time.Sleep(40 * time.Millisecond)
		mu.Lock()
		if restarts != 0 {
			mu.Unlock()
			t.Fatalf("OnRestart must not fire while still busy")
		}
		mu.Unlock()

		// Release busy gate and notify idle -> swaps .app bundle and invokes OnRestart(appPath).
		busy.Store(false)
		mgr.NotifyIdle()

		waitFor(t, 3*time.Second, "macOS bundle swap and OnRestart", func() bool {
			mu.Lock()
			defer mu.Unlock()
			return restarts == 1
		})

		mu.Lock()
		gotRestart := restartPath
		mu.Unlock()
		if gotRestart != appPath {
			t.Fatalf("OnRestart target = %q, want %q", gotRestart, appPath)
		}

		gotBin, err := os.ReadFile(exePath)
		if err != nil {
			t.Fatalf("read updated mac binary: %v", err)
		}
		if !bytes.Equal(gotBin, newBin) {
			t.Fatalf("updated mac binary = %q, want %q", gotBin, newBin)
		}
		info, err := os.Stat(exePath)
		if err != nil {
			t.Fatalf("stat updated mac binary: %v", err)
		}
		if info.Mode().Perm()&0o111 == 0 {
			t.Fatalf("expected executable bit on updated mac binary, got mode %v", info.Mode().Perm())
		}
		if _, err := os.Stat(appPath + ".old"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected stale .old bundle to be cleaned up, stat err=%v", err)
		}
	})

	t.Run("macOS zip-slip rejected before touching app", func(t *testing.T) {
		tmp := t.TempDir()
		appPath := filepath.Join(tmp, "r2sync.app")
		binDir := filepath.Join(appPath, "Contents", "MacOS")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatalf("mkdir mac app: %v", err)
		}
		exePath := filepath.Join(binDir, "r2sync")
		origBin := []byte("safe-original-mac")
		if err := os.WriteFile(exePath, origBin, 0o755); err != nil {
			t.Fatalf("write old mac binary: %v", err)
		}

		evilZip := buildTestMacAppZip(t, []byte("evil-bin"), map[string]string{
			"../evil.txt": "pwned",
		})
		assets := map[string][]byte{
			"r2sync-darwin-arm64.zip": evilZip,
			"checksums.txt":           []byte(sha256Hex(evilZip) + "  r2sync-darwin-arm64.zip\n"),
		}
		srv := newReleaseServer(t, func(r *http.Request) (int, githubRelease) {
			return http.StatusOK, githubRelease{
				TagName: "v1.2.0",
				Assets: []githubAsset{
					{Name: "r2sync-darwin-arm64.zip", BrowserDownloadURL: srvURL(r) + "/download/r2sync-darwin-arm64.zip"},
					{Name: "checksums.txt", BrowserDownloadURL: srvURL(r) + "/download/checksums.txt"},
				},
			}
		}, assets)

		cfg := config.DefaultConfig()
		cfg.AutoUpdate = true
		mgr := NewManager(cfg, ManagerOptions{
			CurrentVersion: "v1.1.0",
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache"),
			GOOS:           "darwin",
			GOARCH:         "arm64",
			ExecutablePath: exePath,
			OnRestart: func(string) error {
				t.Fatalf("OnRestart must not run on Zip-Slip archive")
				return nil
			},
		})
		defer mgr.Close()

		st, err := mgr.CheckNow(context.Background())
		if err == nil || st.State != StateError || !strings.Contains(err.Error(), "traversal") {
			t.Fatalf("expected StateError on Zip-Slip traversal, got state=%q err=%v", st.State, err)
		}
		got, _ := os.ReadFile(exePath)
		if !bytes.Equal(got, origBin) {
			t.Fatalf("original app modified on Zip-Slip rejection")
		}
		if _, err := os.Stat(filepath.Join(tmp, "evil.txt")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("evil.txt escaped zip extraction!")
		}
	})

	t.Run("windows exe swap cleans stale old backup and rolls back on failure", func(t *testing.T) {
		tmp := t.TempDir()
		exePath := filepath.Join(tmp, "r2sync.exe")
		origContent := []byte("win-v1.1.0")
		if err := os.WriteFile(exePath, origContent, 0o755); err != nil {
			t.Fatalf("write exe: %v", err)
		}
		staleOld := exePath + ".old"
		if err := os.WriteFile(staleOld, []byte("stale-old"), 0o755); err != nil {
			t.Fatalf("write stale .old: %v", err)
		}

		// CleanupStaleBackups removes leftover .old file.
		CleanupStaleBackups("windows", exePath)
		if _, err := os.Stat(staleOld); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected stale .old removed, err=%v", err)
		}

		newContent := []byte("win-v1.2.0")
		assets := map[string][]byte{
			"r2sync-windows-amd64.exe": newContent,
			"checksums.txt":            []byte(fmt.Sprintf("%s  r2sync-windows-amd64.exe\n", sha256Hex(newContent))),
		}
		srv := newReleaseServer(t, func(r *http.Request) (int, githubRelease) {
			return http.StatusOK, githubRelease{
				TagName: "v1.2.0",
				Assets: []githubAsset{
					{Name: "r2sync-windows-amd64.exe", BrowserDownloadURL: srvURL(r) + "/download/r2sync-windows-amd64.exe"},
					{Name: "checksums.txt", BrowserDownloadURL: srvURL(r) + "/download/checksums.txt"},
				},
			}
		}, assets)

		// First simulate failure when moving staged new binary over exePath -> must roll back .old -> exePath!
		origRename := renamePath
		calls := 0
		renamePath = func(oldPath, newPath string) error {
			calls++
			if calls == 2 {
				return errors.New("simulated move failure")
			}
			return origRename(oldPath, newPath)
		}
		t.Cleanup(func() { renamePath = origRename })

		cfg := config.DefaultConfig()
		cfg.AutoUpdate = true
		mgr := NewManager(cfg, ManagerOptions{
			CurrentVersion: "v1.1.0",
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache"),
			GOOS:           "windows",
			GOARCH:         "amd64",
			ExecutablePath: exePath,
			OnRestart: func(string) error {
				t.Fatalf("OnRestart must not run on rollback")
				return nil
			},
		})
		defer mgr.Close()

		st, err := mgr.CheckNow(context.Background())
		if err == nil || st.State != StateError || !strings.Contains(err.Error(), "simulated move failure") {
			t.Fatalf("expected StateError on simulated rename failure, got state=%q err=%v", st.State, err)
		}
		got, err := os.ReadFile(exePath)
		if err != nil {
			t.Fatalf("original exe missing after rollback: %v", err)
		}
		if !bytes.Equal(got, origContent) {
			t.Fatalf("rollback content = %q, want %q", got, origContent)
		}

		// Now allow rename to succeed -> updates exePath cleanly and triggers OnRestart.
		renamePath = origRename
		var restartedTarget string
		mgr2 := NewManager(cfg, ManagerOptions{
			CurrentVersion: "v1.1.0",
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache2"),
			GOOS:           "windows",
			GOARCH:         "amd64",
			ExecutablePath: exePath,
			OnRestart: func(target string) error {
				restartedTarget = target
				return nil
			},
		})
		defer mgr2.Close()

		st, err = mgr2.CheckNow(context.Background())
		if err != nil {
			t.Fatalf("windows swap CheckNow: %v", err)
		}
		if st.State != StateApplying {
			t.Fatalf("state after swap = %q, want %q", st.State, StateApplying)
		}
		if restartedTarget != exePath {
			t.Fatalf("OnRestart target = %q, want %q", restartedTarget, exePath)
		}
		got, err = os.ReadFile(exePath)
		if err != nil {
			t.Fatalf("read updated exe: %v", err)
		}
		if !bytes.Equal(got, newContent) {
			t.Fatalf("updated exe = %q, want %q", got, newContent)
		}
	})

	t.Run("read-only parent directory reports manual_required", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("POSIX read-only directory test requires non-root unix")
		}
		tmp := t.TempDir()
		roDir := filepath.Join(tmp, "readonly")
		if err := os.MkdirAll(roDir, 0o755); err != nil {
			t.Fatalf("mkdir roDir: %v", err)
		}
		exePath := filepath.Join(roDir, "r2sync.exe")
		origContent := []byte("win-ro-v1.1.0")
		if err := os.WriteFile(exePath, origContent, 0o755); err != nil {
			t.Fatalf("write exe: %v", err)
		}
		if err := os.Chmod(roDir, 0o555); err != nil {
			t.Fatalf("chmod roDir: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0o755) })

		newContent := []byte("win-ro-v1.2.0")
		assets := map[string][]byte{
			"r2sync-windows-amd64.exe": newContent,
			"checksums.txt":            []byte(sha256Hex(newContent) + "  r2sync-windows-amd64.exe\n"),
		}
		srv := newReleaseServer(t, func(r *http.Request) (int, githubRelease) {
			return http.StatusOK, githubRelease{
				TagName: "v1.2.0",
				Assets: []githubAsset{
					{Name: "r2sync-windows-amd64.exe", BrowserDownloadURL: srvURL(r) + "/download/r2sync-windows-amd64.exe"},
					{Name: "checksums.txt", BrowserDownloadURL: srvURL(r) + "/download/checksums.txt"},
				},
			}
		}, assets)

		cfg := config.DefaultConfig()
		cfg.AutoUpdate = true
		mgr := NewManager(cfg, ManagerOptions{
			CurrentVersion: "v1.1.0",
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache"),
			GOOS:           "windows",
			GOARCH:         "amd64",
			ExecutablePath: exePath,
			OnRestart: func(string) error {
				t.Fatalf("OnRestart must not run on read-only dir")
				return nil
			},
		})
		defer mgr.Close()

		st, err := mgr.CheckNow(context.Background())
		if err != nil {
			t.Fatalf("expected nil error for manual_required, got %v", err)
		}
		if st.State != StateManualRequired {
			t.Fatalf("state = %q, want %q (msg=%q)", st.State, StateManualRequired, st.Message)
		}
		got, _ := os.ReadFile(exePath)
		if !bytes.Equal(got, origContent) {
			t.Fatalf("original binary altered in read-only directory")
		}
	})
}

func srvURL(r *http.Request) string {
	return "http://" + r.Host
}
