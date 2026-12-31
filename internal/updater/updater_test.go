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
		wantAppPath, err := resolveExecutablePath(appPath)
		if err != nil {
			wantAppPath = appPath
		}
		if gotRestart != wantAppPath {
			t.Fatalf("OnRestart target = %q, want %q", gotRestart, wantAppPath)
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
		CleanupStaleBackups("windows", exePath, "")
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
		wantExePath, err := resolveExecutablePath(exePath)
		if err != nil {
			wantExePath = exePath
		}
		if restartedTarget != wantExePath {
			t.Fatalf("OnRestart target = %q, want %q", restartedTarget, wantExePath)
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

func buildChainedSymlinkEscapeZip(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	addSymlink := func(name, target string) {
		hdr := &zip.FileHeader{
			Name:   name,
			Method: zip.Store,
		}
		hdr.SetMode(os.ModeSymlink | 0o777)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("create symlink entry %q: %v", name, err)
		}
		if _, err := w.Write([]byte(target)); err != nil {
			t.Fatalf("write symlink target %q: %v", target, err)
		}
	}
	addFile := func(name, body string, mode os.FileMode) {
		hdr := &zip.FileHeader{
			Name:   name,
			Method: zip.Deflate,
		}
		hdr.SetMode(mode)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("create file entry %q: %v", name, err)
		}
		if _, err := w.Write([]byte(body)); err != nil {
			t.Fatalf("write file entry %q: %v", name, err)
		}
	}

	addFile("r2sync.app/Contents/MacOS/r2sync", "ok-bin", 0o755)
	// Step 1: symlink resolving to extraction root (must be rejected!).
	addSymlink("sub/d", "..")
	// Step 2: chained symlink through sub/d aiming outside extraction root.
	addSymlink("sub/d/x", "../outside")
	// Step 3: regular file written through the chained symlink.
	addFile("sub/d/x/pwned.txt", "pwned", 0o644)

	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	return buf.Bytes()
}

func TestExtractMacAppBundleRejectsChainedSymlinkEscapeAndDriveSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX symlink archive test")
	}

	tmp := t.TempDir()
	stageDir := filepath.Join(tmp, "stage")
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		t.Fatalf("mkdir stageDir: %v", err)
	}

	// Case 1: 2-step chained symlink escape (sub/d -> .., sub/d/x -> ../outside, sub/d/x/pwned.txt).
	chainZip := filepath.Join(tmp, "chain.zip")
	if err := os.WriteFile(chainZip, buildChainedSymlinkEscapeZip(t), 0o600); err != nil {
		t.Fatalf("write chain zip: %v", err)
	}
	if _, err := extractMacAppBundleFromZip(chainZip, stageDir, "r2sync.app", "r2sync"); err == nil {
		t.Fatalf("expected error on chained symlink escape zip")
	}
	if _, err := os.Stat(filepath.Join(tmp, "outside")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("outside directory created via chained symlink escape")
	}

	// Case 2: drive-qualified symlink target (C:\evil).
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	hdr := &zip.FileHeader{Name: "r2sync.app/Contents/MacOS/r2sync", Method: zip.Deflate}
	hdr.SetMode(0o755)
	w, err := zw.CreateHeader(hdr)
	if err != nil {
		t.Fatalf("create mac bin: %v", err)
	}
	_, _ = w.Write([]byte("bin"))
	sh := &zip.FileHeader{Name: "r2sync.app/Contents/link", Method: zip.Store}
	sh.SetMode(os.ModeSymlink | 0o777)
	sw, err := zw.CreateHeader(sh)
	if err != nil {
		t.Fatalf("create drive symlink: %v", err)
	}
	_, _ = sw.Write([]byte(`C:\evil`))
	if err := zw.Close(); err != nil {
		t.Fatalf("close drive zip: %v", err)
	}
	driveZip := filepath.Join(tmp, "drive.zip")
	if err := os.WriteFile(driveZip, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write drive zip: %v", err)
	}
	stageDir2 := filepath.Join(tmp, "stage2")
	if err := os.MkdirAll(stageDir2, 0o755); err != nil {
		t.Fatalf("mkdir stageDir2: %v", err)
	}
	if _, err := extractMacAppBundleFromZip(driveZip, stageDir2, "r2sync.app", "r2sync"); err == nil || !strings.Contains(err.Error(), "unsafe symlink target") {
		t.Fatalf("expected unsafe symlink target error for drive-qualified symlink, got %v", err)
	}

	// Case 3: regular file must refuse overwriting an existing symlink inside stageDir.
	var ovBuf bytes.Buffer
	ovw := zip.NewWriter(&ovBuf)
	lh := &zip.FileHeader{Name: "r2sync.app/Contents/MacOS/r2sync", Method: zip.Store}
	lh.SetMode(os.ModeSymlink | 0o777)
	lw, err := ovw.CreateHeader(lh)
	if err != nil {
		t.Fatalf("create link: %v", err)
	}
	_, _ = lw.Write([]byte("target"))
	fh := &zip.FileHeader{Name: "r2sync.app/Contents/MacOS/r2sync", Method: zip.Deflate}
	fh.SetMode(0o755)
	fw, err := ovw.CreateHeader(fh)
	if err != nil {
		t.Fatalf("create file: %v", err)
	}
	_, _ = fw.Write([]byte("overwrite"))
	if err := ovw.Close(); err != nil {
		t.Fatalf("close overwrite zip: %v", err)
	}
	ovZip := filepath.Join(tmp, "overwrite.zip")
	if err := os.WriteFile(ovZip, ovBuf.Bytes(), 0o600); err != nil {
		t.Fatalf("write overwrite zip: %v", err)
	}
	stageDir3 := filepath.Join(tmp, "stage3")
	if err := os.MkdirAll(stageDir3, 0o755); err != nil {
		t.Fatalf("mkdir stageDir3: %v", err)
	}
	if _, err := extractMacAppBundleFromZip(ovZip, stageDir3, "r2sync.app", "r2sync"); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("expected refusal when regular file targets existing symlink, got %v", err)
	}
}

func TestDefaultRelaunchRejectsEmptyTarget(t *testing.T) {
	for _, input := range []string{"", "   ", "\t\n"} {
		if err := DefaultRelaunch("darwin", input); err == nil {
			t.Fatalf("DefaultRelaunch(darwin, %q) = nil, want error", input)
		}
		if err := DefaultRelaunch("windows", input); err == nil {
			t.Fatalf("DefaultRelaunch(windows, %q) = nil, want error", input)
		}
	}
}

func TestNotifyIdleRetriesWhenApplyReparksDuringConcurrentTask(t *testing.T) {
	tmp := t.TempDir()
	exePath := filepath.Join(tmp, "r2sync.exe")
	if err := os.WriteFile(exePath, []byte("win-v1.1.0"), 0o755); err != nil {
		t.Fatalf("write original exe: %v", err)
	}
	newContent := []byte("win-v1.2.0-reparked")
	pkgPath := filepath.Join(tmp, "r2sync-windows-amd64.exe")
	if err := os.WriteFile(pkgPath, newContent, 0o600); err != nil {
		t.Fatalf("write package: %v", err)
	}

	var (
		busyCalls atomic.Int32
		restarts  atomic.Int32
		restarted = make(chan string, 1)
	)

	cfg := config.DefaultConfig()
	mgr := NewManager(cfg, ManagerOptions{
		CurrentVersion: "v1.1.0",
		CacheDir:       filepath.Join(tmp, "cache"),
		GOOS:           "windows",
		GOARCH:         "amd64",
		ExecutablePath: exePath,
		IsBusy: func() bool {
			// Call 1 (NotifyIdle pre-check): false -> spawns goroutine.
			// Call 2 (applyVerifiedPackage re-check): true -> re-parks pendingPkg while applying==true!
			// Call 3 (defer recheckPendingIdle): false -> task already finished before applying cleared!
			// Call 4+ (retry NotifyIdle / applyVerifiedPackage): false -> applies!
			return busyCalls.Add(1) == 2
		},
		OnRestart: func(target string) error {
			restarts.Add(1)
			restarted <- target
			return nil
		},
	})
	defer mgr.Close()

	mgr.mu.Lock()
	mgr.pendingPkg = &verifiedPackage{
		release: resolvedRelease{
			tag:   "v1.2.0",
			asset: githubAsset{Name: "r2sync-windows-amd64.exe", Size: int64(len(newContent))},
		},
		localPath: pkgPath,
		sha256:    sha256Hex(newContent),
	}
	mgr.mu.Unlock()

	mgr.NotifyIdle()

	select {
	case target := <-restarted:
		wantExePath, err := resolveExecutablePath(exePath)
		if err != nil {
			wantExePath = exePath
		}
		if target != wantExePath {
			t.Fatalf("OnRestart target = %q, want %q", target, wantExePath)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for NotifyIdle defer to retry re-parked update (state=%q, busyCalls=%d)", mgr.Status().State, busyCalls.Load())
	}

	if got := restarts.Load(); got != 1 {
		t.Fatalf("OnRestart count = %d, want 1", got)
	}
	gotBytes, err := os.ReadFile(exePath)
	if err != nil {
		t.Fatalf("read updated exe: %v", err)
	}
	if !bytes.Equal(gotBytes, newContent) {
		t.Fatalf("updated exe = %q, want %q", gotBytes, newContent)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestUpdaterDisableAutoUpdateDisarmsWaitingIdleAndMidDownload(t *testing.T) {
	t.Run("disabling_auto_update_disarms_waiting_idle_while_preserving_manual_apply", func(t *testing.T) {
		tmp := t.TempDir()
		exePath := filepath.Join(tmp, "r2sync.exe")
		if err := os.WriteFile(exePath, []byte("win-v1.1.0"), 0o755); err != nil {
			t.Fatalf("write exe: %v", err)
		}
		newContent := []byte("win-v1.2.0-disarm")
		assets := map[string][]byte{
			"r2sync-windows-amd64.exe": newContent,
			"checksums.txt":            []byte(sha256Hex(newContent) + "  r2sync-windows-amd64.exe\n"),
		}
		srv := newReleaseServer(t, func(r *http.Request) (int, githubRelease) {
			return http.StatusOK, githubRelease{
				TagName: "v1.2.0",
				Assets: []githubAsset{
					{Name: "r2sync-windows-amd64.exe", BrowserDownloadURL: srvURL(r) + "/download/r2sync-windows-amd64.exe", Size: int64(len(newContent))},
					{Name: "checksums.txt", BrowserDownloadURL: srvURL(r) + "/download/checksums.txt"},
				},
			}
		}, assets)

		var (
			busy     atomic.Bool
			restarts atomic.Int32
			mu       sync.Mutex
			statuses []UpdateStatus
		)
		busy.Store(true)

		cfg := config.DefaultConfig()
		cfg.AutoUpdate = true
		mgr := NewManager(cfg, ManagerOptions{
			CurrentVersion: "v1.1.0",
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache"),
			GOOS:           "windows",
			GOARCH:         "amd64",
			ExecutablePath: exePath,
			IsBusy:         busy.Load,
			OnStatus: func(st UpdateStatus) {
				mu.Lock()
				statuses = append(statuses, st)
				mu.Unlock()
			},
			OnRestart: func(string) error {
				restarts.Add(1)
				return nil
			},
		})
		defer mgr.Close()

		st, err := mgr.CheckNow(context.Background())
		if err != nil || st.State != StateWaitingIdle {
			t.Fatalf("expected waiting_idle, got state=%q err=%v", st.State, err)
		}

		cfgOff := cfg
		cfgOff.AutoUpdate = false
		mgr.UpdateConfig(cfgOff)

		if got := mgr.Status(); got.State != StateAvailable {
			t.Fatalf("expected state transitioned to available, got %+v", got)
		}
		mu.Lock()
		lastEmitted := statuses[len(statuses)-1]
		mu.Unlock()
		if lastEmitted.State != StateAvailable || !strings.Contains(lastEmitted.Message, "自动更新已关闭") {
			t.Fatalf("expected emitted available status with disabled message, got %+v", lastEmitted)
		}

		// Going idle must NOT apply after AutoUpdate was disabled.
		busy.Store(false)
		mgr.NotifyIdle()
		time.Sleep(60 * time.Millisecond)
		if restarts.Load() != 0 {
			t.Fatalf("expected 0 restarts after disarming waiting_idle, got %d", restarts.Load())
		}

		// Manual DownloadAndApply must still work using preserved pendingRelease.
		st, err = mgr.DownloadAndApply(context.Background())
		if err != nil || st.State != StateApplying || restarts.Load() != 1 {
			t.Fatalf("expected manual DownloadAndApply to succeed, got state=%q err=%v restarts=%d", st.State, err, restarts.Load())
		}
	})

	t.Run("disabling_auto_update_mid_download_parks_at_available", func(t *testing.T) {
		tmp := t.TempDir()
		exePath := filepath.Join(tmp, "r2sync.exe")
		if err := os.WriteFile(exePath, []byte("win-v1.1.0"), 0o755); err != nil {
			t.Fatalf("write exe: %v", err)
		}
		newContent := []byte("win-v1.2.0-mid-dl")
		checksums := []byte(sha256Hex(newContent) + "  r2sync-windows-amd64.exe\n")

		var (
			mgr      *Manager
			cfg      = config.DefaultConfig()
			restarts atomic.Int32
		)
		cfg.AutoUpdate = true

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/releases/latest"):
				_ = json.NewEncoder(w).Encode(githubRelease{
					TagName: "v1.2.0",
					Assets: []githubAsset{
						{Name: "r2sync-windows-amd64.exe", BrowserDownloadURL: "http://" + r.Host + "/download/r2sync-windows-amd64.exe", Size: int64(len(newContent))},
						{Name: "checksums.txt", BrowserDownloadURL: "http://" + r.Host + "/download/checksums.txt"},
					},
				})
			case r.URL.Path == "/download/checksums.txt":
				_, _ = w.Write(checksums)
			case r.URL.Path == "/download/r2sync-windows-amd64.exe":
				// Disable AutoUpdate mid-download!
				off := cfg
				off.AutoUpdate = false
				mgr.UpdateConfig(off)
				_, _ = w.Write(newContent)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		mgr = NewManager(cfg, ManagerOptions{
			CurrentVersion: "v1.1.0",
			APIBaseURL:     srv.URL,
			CacheDir:       filepath.Join(tmp, "cache"),
			GOOS:           "windows",
			GOARCH:         "amd64",
			ExecutablePath: exePath,
			OnRestart: func(string) error {
				restarts.Add(1)
				return nil
			},
		})
		defer mgr.Close()

		st, err := mgr.CheckNow(context.Background())
		if err != nil {
			t.Fatalf("CheckNow mid-download disable: %v", err)
		}
		if st.State != StateAvailable {
			t.Fatalf("expected CheckNow to stop at available when AutoUpdate disabled mid-download, got %+v", st)
		}
		if restarts.Load() != 0 {
			t.Fatalf("OnRestart must not run when AutoUpdate disabled mid-download")
		}
		got, _ := os.ReadFile(exePath)
		if string(got) != "win-v1.1.0" {
			t.Fatalf("exe must remain unchanged, got %q", got)
		}
	})
}

func TestUpdaterRejectsHTTPDownloadAndDowngradeWhenAPIIsHTTPS(t *testing.T) {
	if _, err := validateDownloadURL("http://example.com/pkg.zip", true); err == nil {
		t.Fatal("expected validateDownloadURL to reject http:// when requireHTTPS=true")
	}
	if _, err := validateDownloadURL("http://127.0.0.1:8080/pkg.zip", false); err != nil {
		t.Fatalf("expected validateDownloadURL to allow http:// when requireHTTPS=false, got %v", err)
	}

	// Default client CheckRedirect must reject HTTPS -> HTTP downgrade.
	cfg := config.DefaultConfig()
	httpsMgr := NewManager(cfg, ManagerOptions{
		CurrentVersion: "v1.1.0",
		APIBaseURL:     "https://api.github.com",
		CacheDir:       t.TempDir(),
		GOOS:           "windows",
		GOARCH:         "amd64",
		ExecutablePath: filepath.Join(t.TempDir(), "r2sync.exe"),
	})
	defer httpsMgr.Close()

	prevReq, _ := http.NewRequest(http.MethodGet, "https://github.com/release.exe", nil)
	httpReq, _ := http.NewRequest(http.MethodGet, "http://evil.example/release.exe", nil)
	if err := httpsMgr.httpClient.CheckRedirect(httpReq, []*http.Request{prevReq}); err == nil {
		t.Fatal("expected CheckRedirect to reject HTTPS -> HTTP downgrade")
	}

	// CheckNow against https:// API returning http:// asset URL must refuse before fetching asset.
	var fetchedHTTPAsset atomic.Bool
	httpsMgr.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Scheme == "http" {
				fetchedHTTPAsset.Store(true)
				return nil, errors.New("must not fetch plaintext http asset")
			}
			body, _ := json.Marshal(githubRelease{
				TagName: "v1.2.0",
				Assets: []githubAsset{
					{
						Name:               "r2sync-windows-amd64.exe",
						BrowserDownloadURL: "http://downloads.example/r2sync-windows-amd64.exe",
						Size:               12,
						Digest:             "sha256:" + strings.Repeat("a", 64),
					},
				},
			})
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       newReadCloser(body),
			}, nil
		}),
	}
	st, err := httpsMgr.CheckNow(context.Background())
	if err == nil || st.State != StateError || !strings.Contains(err.Error(), "HTTPS") {
		t.Fatalf("expected HTTPS validation error, got state=%q err=%v", st.State, err)
	}
	if fetchedHTTPAsset.Load() {
		t.Fatal("plaintext http asset URL must not be requested when apiBaseURL is https://")
	}
}

func newReadCloser(data []byte) *bytesReadCloser {
	return &bytesReadCloser{Reader: bytes.NewReader(data)}
}

type bytesReadCloser struct {
	*bytes.Reader
}

func (b *bytesReadCloser) Close() error { return nil }

func TestCleanupStaleBackupsRemovesStaleUpdatesDirAndAppliedStageDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX symlink executable resolution test")
	}
	tmp := t.TempDir()
	cacheDir := filepath.Join(tmp, "cache")
	staleDir := filepath.Join(cacheDir, "updates", "v1.0.9")
	if err := os.MkdirAll(staleDir, 0o700); err != nil {
		t.Fatalf("mkdir staleDir: %v", err)
	}
	staleFile := filepath.Join(staleDir, "stale.exe")
	if err := os.WriteFile(staleFile, []byte("old"), 0o600); err != nil {
		t.Fatalf("write stale file: %v", err)
	}

	realExe := filepath.Join(tmp, "real-r2sync.exe")
	if err := os.WriteFile(realExe, []byte("win-v1.1.0"), 0o755); err != nil {
		t.Fatalf("write realExe: %v", err)
	}
	staleOld := realExe + ".old"
	if err := os.WriteFile(staleOld, []byte("stale-old"), 0o755); err != nil {
		t.Fatalf("write staleOld: %v", err)
	}
	linkExe := filepath.Join(tmp, "link-r2sync.exe")
	if err := os.Symlink(realExe, linkExe); err != nil {
		t.Fatalf("symlink exe: %v", err)
	}

	// CleanupStaleBackups resolves symlinked exePath and cleans <cacheDir>/updates/*.
	CleanupStaleBackups("windows", linkExe, cacheDir)
	if _, err := os.Stat(staleOld); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected symlink-resolved .old removed, err=%v", err)
	}
	if _, err := os.Stat(staleDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected stale updates dir removed, err=%v", err)
	}

	// Applying a new update also removes <cacheDir>/updates/<tag> afterwards.
	newContent := []byte("win-v1.2.0-cleaned")
	assets := map[string][]byte{
		"r2sync-windows-amd64.exe": newContent,
		"checksums.txt":            []byte(sha256Hex(newContent) + "  r2sync-windows-amd64.exe\n"),
	}
	srv := newReleaseServer(t, func(r *http.Request) (int, githubRelease) {
		return http.StatusOK, githubRelease{
			TagName: "v1.2.0",
			Assets: []githubAsset{
				{Name: "r2sync-windows-amd64.exe", BrowserDownloadURL: srvURL(r) + "/download/r2sync-windows-amd64.exe", Size: int64(len(newContent))},
				{Name: "checksums.txt", BrowserDownloadURL: srvURL(r) + "/download/checksums.txt"},
			},
		}
	}, assets)

	cfg := config.DefaultConfig()
	cfg.AutoUpdate = true
	var restarted string
	mgr := NewManager(cfg, ManagerOptions{
		CurrentVersion: "v1.1.0",
		APIBaseURL:     srv.URL,
		CacheDir:       cacheDir,
		GOOS:           "windows",
		GOARCH:         "amd64",
		ExecutablePath: linkExe,
		OnRestart: func(target string) error {
			restarted = target
			return nil
		},
	})
	defer mgr.Close()

	st, err := mgr.CheckNow(context.Background())
	if err != nil || st.State != StateApplying {
		t.Fatalf("expected applying state, got state=%q err=%v", st.State, err)
	}
	wantReal, _ := filepath.EvalSymlinks(realExe)
	if restarted != wantReal {
		t.Fatalf("expected OnRestart with resolved path %q, got %q", wantReal, restarted)
	}
	if _, err := os.Stat(filepath.Join(cacheDir, "updates", "v1.2.0")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected applied staging dir removed, err=%v", err)
	}
	got, _ := os.ReadFile(realExe)
	if !bytes.Equal(got, newContent) {
		t.Fatalf("realExe content = %q, want %q", got, newContent)
	}
}
