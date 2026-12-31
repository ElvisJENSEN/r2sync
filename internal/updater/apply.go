package updater

import (
	"archive/zip"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
)

const maxExtractedBytes int64 = 2 << 30 // 2 GiB safety cap against zip bombs

// renamePath is overridden only in package-local rollback unit tests.
var renamePath = os.Rename

// ManualRequiredError indicates auto-replacement cannot proceed safely on the
// current installation location or platform and the user should update manually.
type ManualRequiredError struct {
	Message string
	Cause   error
}

func (e *ManualRequiredError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	return e.Message
}

func (e *ManualRequiredError) Unwrap() error {
	return e.Cause
}

// CleanupStaleBackups removes leftover .old backup files/bundles from a previous
// self-update and stale staged update downloads under <cacheDir>/updates on a best-effort basis.
func CleanupStaleBackups(goos, exePath, cacheDir string) {
	if resolved, err := resolveExecutablePath(exePath); err == nil {
		switch strings.ToLower(strings.TrimSpace(goos)) {
		case "darwin":
			if appPath, ok := locateMacAppBundle(resolved); ok {
				_ = os.RemoveAll(appPath + ".old")
			}
		default:
			_ = os.Remove(resolved + ".old")
		}
	}

	if trimmedCache := strings.TrimSpace(cacheDir); trimmedCache != "" {
		updatesDir := filepath.Join(filepath.Clean(trimmedCache), "updates")
		if entries, err := os.ReadDir(updatesDir); err == nil {
			for _, entry := range entries {
				_ = os.RemoveAll(filepath.Join(updatesDir, entry.Name()))
			}
		}
	}
}

func resolveExecutablePath(exePath string) (string, error) {
	trimmed := strings.TrimSpace(exePath)
	if trimmed == "" {
		resolved, err := os.Executable()
		if err != nil {
			return "", err
		}
		trimmed = resolved
	}
	clean := filepath.Clean(trimmed)
	if realPath, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(realPath), nil
	}
	return clean, nil
}

// DefaultRelaunch spawns a detached relaunch of the updated app bundle (macOS)
// or executable (Windows/other) without holding parent stdio handles.
func DefaultRelaunch(goos, targetPath string) error {
	trimmed := strings.TrimSpace(targetPath)
	if trimmed == "" {
		return errors.New("relaunch target path is empty")
	}
	cleanTarget := filepath.Clean(trimmed)

	var cmd *exec.Cmd
	switch strings.ToLower(strings.TrimSpace(goos)) {
	case "darwin":
		cmd = exec.Command("sh", "-c", `sleep 1; open -n "$1"`, "_", cleanTarget)
	default:
		cmd = exec.Command(cleanTarget)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("launch updated binary %q: %w", cleanTarget, err)
	}
	if cmd.Process != nil {
		_ = cmd.Process.Release()
	}
	return nil
}

func applyUpdatePackage(pkgPath, goos, exePath string) (string, error) {
	resolvedExe, err := resolveExecutablePath(exePath)
	if err != nil {
		return "", fmt.Errorf("resolve executable path: %w", err)
	}
	exePath = resolvedExe

	switch strings.ToLower(strings.TrimSpace(goos)) {
	case "darwin":
		return applyDarwinBundleUpdate(pkgPath, exePath)
	case "windows":
		return applyWindowsExeUpdate(pkgPath, exePath)
	default:
		return "", &ManualRequiredError{
			Message: "当前系统暂不支持自动替换更新，请前往 GitHub Releases 手动下载安装",
		}
	}
}

func applyDarwinBundleUpdate(zipPath, exePath string) (string, error) {
	appPath, ok := locateMacAppBundle(exePath)
	if !ok {
		return "", &ManualRequiredError{
			Message: "当前程序未运行在 .app 应用包内，请前往 GitHub Releases 手动下载更新",
		}
	}
	if isUnderVolumes(appPath) {
		return "", &ManualRequiredError{
			Message: "应用当前位于 /Volumes 只读磁盘映像中，请先拖入 Applications 后再更新",
		}
	}

	parentDir := filepath.Dir(appPath)
	if err := checkDirWritable(parentDir); err != nil {
		return "", &ManualRequiredError{
			Message: "应用所在目录无写入权限，请前往 GitHub Releases 手动下载更新",
			Cause:   err,
		}
	}

	stageDir, err := os.MkdirTemp(parentDir, ".r2sync-update-*")
	if err != nil {
		return "", &ManualRequiredError{
			Message: "无法在应用目录创建临时更新目录，请手动下载更新",
			Cause:   err,
		}
	}
	defer func() { _ = os.RemoveAll(stageDir) }()

	extractedApp, err := extractMacAppBundleFromZip(zipPath, stageDir, filepath.Base(appPath), filepath.Base(exePath))
	if err != nil {
		return "", err
	}

	backupPath := appPath + ".old"
	if err := os.RemoveAll(backupPath); err != nil {
		return "", fmt.Errorf("remove stale backup %q: %w", backupPath, err)
	}
	if _, err := os.Lstat(backupPath); err == nil {
		return "", fmt.Errorf("stale backup %q still exists", backupPath)
	}

	if err := renamePath(appPath, backupPath); err != nil {
		return "", fmt.Errorf("backup app bundle to %q: %w", backupPath, err)
	}
	if err := renamePath(extractedApp, appPath); err != nil {
		if rbErr := renamePath(backupPath, appPath); rbErr != nil {
			return "", fmt.Errorf("replace app bundle failed (%v) and rollback failed (%w)", err, rbErr)
		}
		return "", fmt.Errorf("replace app bundle failed (rolled back): %w", err)
	}

	_ = os.RemoveAll(backupPath)
	return appPath, nil
}

func applyWindowsExeUpdate(pkgPath, exePath string) (string, error) {
	parentDir := filepath.Dir(exePath)
	if err := checkDirWritable(parentDir); err != nil {
		return "", &ManualRequiredError{
			Message: "程序所在目录无写入权限，请前往 GitHub Releases 手动下载更新",
			Cause:   err,
		}
	}

	stageDir, err := os.MkdirTemp(parentDir, ".r2sync-update-*")
	if err != nil {
		return "", &ManualRequiredError{
			Message: "无法在程序目录创建临时更新目录，请手动下载更新",
			Cause:   err,
		}
	}
	defer func() { _ = os.RemoveAll(stageDir) }()

	var stagedExe string
	if strings.HasSuffix(strings.ToLower(pkgPath), ".zip") {
		stagedExe, err = extractWindowsExeFromZip(pkgPath, stageDir, filepath.Base(exePath))
	} else {
		stagedExe, err = copyFileToStage(pkgPath, stageDir)
	}
	if err != nil {
		return "", err
	}

	backupPath := exePath + ".old"
	if err := os.Remove(backupPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("remove stale backup %q: %w", backupPath, err)
	}

	if err := renamePath(exePath, backupPath); err != nil {
		return "", fmt.Errorf("backup executable to %q: %w", backupPath, err)
	}
	if err := renamePath(stagedExe, exePath); err != nil {
		if rbErr := renamePath(backupPath, exePath); rbErr != nil {
			return "", fmt.Errorf("replace executable failed (%v) and rollback failed (%w)", err, rbErr)
		}
		return "", fmt.Errorf("replace executable failed (rolled back): %w", err)
	}

	// Best-effort cleanup; on Windows a running image remains locked until next launch.
	_ = os.Remove(backupPath)
	return exePath, nil
}

func locateMacAppBundle(exePath string) (string, bool) {
	clean := filepath.Clean(exePath)
	macOSDir := filepath.Dir(clean)
	if filepath.Base(macOSDir) != "MacOS" {
		return "", false
	}
	contentsDir := filepath.Dir(macOSDir)
	if filepath.Base(contentsDir) != "Contents" {
		return "", false
	}
	appDir := filepath.Dir(contentsDir)
	if !strings.HasSuffix(strings.ToLower(filepath.Base(appDir)), ".app") {
		return "", false
	}
	return appDir, true
}

func isUnderVolumes(targetPath string) bool {
	s := filepath.ToSlash(filepath.Clean(targetPath))
	return s == "/Volumes" || strings.HasPrefix(s, "/Volumes/")
}

func checkDirWritable(dir string) error {
	info, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%q is not a directory", dir)
	}
	probe, err := os.CreateTemp(dir, ".r2sync-write-probe-*")
	if err != nil {
		return err
	}
	name := probe.Name()
	_ = probe.Close()
	_ = os.Remove(name)
	return nil
}

func validateZipEntryPath(destDirAbs, rawName string) (string, error) {
	if rawName == "" {
		return "", errors.New("empty zip entry name")
	}
	if strings.HasPrefix(rawName, "/") || strings.HasPrefix(rawName, "\\") {
		return "", fmt.Errorf("zip entry %q uses absolute path", rawName)
	}
	slashName := strings.ReplaceAll(rawName, "\\", "/")
	if isDriveQualifiedPath(slashName) {
		return "", fmt.Errorf("zip entry %q uses drive-qualified path", rawName)
	}
	for _, seg := range strings.Split(slashName, "/") {
		if seg == ".." {
			return "", fmt.Errorf("zip entry %q contains path traversal", rawName)
		}
	}

	cleaned := path.Clean(slashName)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") || path.IsAbs(cleaned) {
		return "", fmt.Errorf("zip entry %q escapes extraction root", rawName)
	}
	if cleaned == "." {
		return destDirAbs, nil
	}

	target := filepath.Join(destDirAbs, filepath.FromSlash(cleaned))
	prefix := destDirAbs + string(os.PathSeparator)
	if target != destDirAbs && !strings.HasPrefix(target, prefix) {
		return "", fmt.Errorf("zip entry %q escapes extraction root", rawName)
	}
	return target, nil
}

func extractMacAppBundleFromZip(zipPath, destDir, preferredAppName, preferredExeName string) (string, error) {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return "", fmt.Errorf("open update zip %q: %w", zipPath, err)
	}
	defer func() { _ = zr.Close() }()

	destDirAbs, err := filepath.Abs(destDir)
	if err != nil {
		return "", fmt.Errorf("resolve stage dir %q: %w", destDir, err)
	}
	destDirReal, err := filepath.EvalSymlinks(destDirAbs)
	if err != nil {
		return "", fmt.Errorf("resolve real stage dir %q: %w", destDirAbs, err)
	}

	// Validate all entries up front before writing anything.
	for _, f := range zr.File {
		if _, err := validateZipEntryPath(destDirAbs, f.Name); err != nil {
			return "", err
		}
	}

	var totalWritten int64
	for _, f := range zr.File {
		targetPath, err := validateZipEntryPath(destDirAbs, f.Name)
		if err != nil {
			return "", err
		}
		if targetPath == destDirAbs {
			continue
		}

		mode := f.Mode()
		switch {
		case f.FileInfo().IsDir():
			parentReal, err := ensureSafeParentDir(destDirAbs, destDirReal, filepath.Dir(targetPath))
			if err != nil {
				return "", err
			}
			dirTarget := filepath.Join(parentReal, filepath.Base(targetPath))
			if !isStrictlyWithinDir(destDirReal, dirTarget) {
				return "", fmt.Errorf("directory entry %q escapes extraction root", f.Name)
			}
			if info, lErr := os.Lstat(dirTarget); lErr == nil && info.Mode()&os.ModeSymlink != 0 {
				return "", fmt.Errorf("refusing to traverse symlink for directory entry %q", f.Name)
			}
			dirPerm := mode.Perm()
			if dirPerm == 0 {
				dirPerm = 0o755
			}
			if err := os.MkdirAll(dirTarget, dirPerm|0o700); err != nil {
				return "", fmt.Errorf("create dir %q: %w", dirTarget, err)
			}

		case mode&os.ModeSymlink != 0:
			if err := extractZipSymlink(f, destDirAbs, destDirReal, targetPath); err != nil {
				return "", err
			}

		default:
			perm := mode.Perm()
			if perm == 0 {
				if isInsideContentsMacOS(f.Name) {
					perm = 0o755
				} else {
					perm = 0o644
				}
			}
			remaining := maxExtractedBytes - totalWritten
			if remaining <= 0 {
				return "", errors.New("update archive exceeds maximum extracted size")
			}
			n, err := extractZipRegularFile(f, destDirAbs, destDirReal, targetPath, perm, remaining)
			if err != nil {
				return "", err
			}
			totalWritten += n
		}
	}

	appPath, err := findExtractedAppBundle(destDirReal, preferredAppName)
	if err != nil {
		return "", err
	}
	if err := verifyMacAppBundle(appPath, preferredExeName); err != nil {
		return "", err
	}
	return appPath, nil
}

func extractZipSymlink(f *zip.File, destDirAbs, destDirReal, targetPath string) error {
	rc, err := f.Open()
	if err != nil {
		return fmt.Errorf("open symlink entry %q: %w", f.Name, err)
	}
	rawLink, readErr := io.ReadAll(io.LimitReader(rc, 4096))
	_ = rc.Close()
	if readErr != nil {
		return fmt.Errorf("read symlink entry %q: %w", f.Name, readErr)
	}

	linkTarget := strings.TrimSpace(string(rawLink))
	if linkTarget == "" || filepath.IsAbs(linkTarget) || strings.HasPrefix(linkTarget, "/") || strings.HasPrefix(linkTarget, "\\") || isDriveQualifiedPath(linkTarget) {
		return fmt.Errorf("unsafe symlink target %q in %q", linkTarget, f.Name)
	}

	parentReal, err := ensureSafeParentDir(destDirAbs, destDirReal, filepath.Dir(targetPath))
	if err != nil {
		return fmt.Errorf("unsafe symlink parent for %q: %w", f.Name, err)
	}
	symlinkPath := filepath.Join(parentReal, filepath.Base(targetPath))
	if !isStrictlyWithinDir(destDirReal, symlinkPath) {
		return fmt.Errorf("symlink %q escapes extraction root", f.Name)
	}
	if _, lErr := os.Lstat(symlinkPath); lErr == nil {
		return fmt.Errorf("refusing to overwrite existing entry with symlink %q", f.Name)
	}

	resolved := filepath.Clean(filepath.Join(parentReal, filepath.FromSlash(linkTarget)))
	if !isStrictlyWithinDir(destDirReal, resolved) {
		return fmt.Errorf("symlink %q escapes extraction root", f.Name)
	}
	resolvedReal, err := resolvePathWithExistingSymlinks(destDirReal, resolved)
	if err != nil || !isStrictlyWithinDir(destDirReal, resolvedReal) {
		return fmt.Errorf("symlink %q escapes extraction root", f.Name)
	}

	if err := os.Symlink(linkTarget, symlinkPath); err != nil {
		return fmt.Errorf("create symlink %q: %w", symlinkPath, err)
	}
	return nil
}

func extractZipRegularFile(f *zip.File, destDirAbs, destDirReal, targetPath string, perm os.FileMode, maxBytes int64) (int64, error) {
	parentReal, err := ensureSafeParentDir(destDirAbs, destDirReal, filepath.Dir(targetPath))
	if err != nil {
		return 0, fmt.Errorf("unsafe parent dir for %q: %w", f.Name, err)
	}
	finalPath := filepath.Join(parentReal, filepath.Base(targetPath))
	if !isStrictlyWithinDir(destDirReal, finalPath) {
		return 0, fmt.Errorf("zip entry %q escapes extraction root", f.Name)
	}
	if info, lErr := os.Lstat(finalPath); lErr == nil && info.Mode()&os.ModeSymlink != 0 {
		return 0, fmt.Errorf("refusing to overwrite symlink %q", f.Name)
	}

	rc, err := f.Open()
	if err != nil {
		return 0, fmt.Errorf("open zip entry %q: %w", f.Name, err)
	}

	out, err := os.OpenFile(finalPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
	if err != nil {
		_ = rc.Close()
		return 0, fmt.Errorf("create extracted file %q: %w", finalPath, err)
	}

	n, copyErr := io.Copy(out, io.LimitReader(rc, maxBytes+1))
	_ = rc.Close()
	if copyErr != nil {
		_ = out.Close()
		return 0, fmt.Errorf("extract zip entry %q: %w", f.Name, copyErr)
	}
	if n > maxBytes {
		_ = out.Close()
		return 0, errors.New("update archive exceeds maximum extracted size")
	}
	if err := out.Chmod(perm); err != nil {
		_ = out.Close()
		return 0, fmt.Errorf("chmod extracted file %q: %w", targetPath, err)
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return 0, fmt.Errorf("sync extracted file %q: %w", targetPath, err)
	}
	if err := out.Close(); err != nil {
		return 0, fmt.Errorf("close extracted file %q: %w", targetPath, err)
	}
	return n, nil
}

func findExtractedAppBundle(destDirAbs, preferredAppName string) (string, error) {
	candidates, err := listAppBundlesInDir(destDirAbs)
	if err != nil {
		return "", err
	}
	if len(candidates) == 0 {
		entries, err := os.ReadDir(destDirAbs)
		if err != nil {
			return "", err
		}
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			nested, err := listAppBundlesInDir(filepath.Join(destDirAbs, entry.Name()))
			if err == nil {
				candidates = append(candidates, nested...)
			}
		}
	}
	if len(candidates) == 0 {
		return "", errors.New("update zip does not contain a valid .app bundle")
	}
	for _, c := range candidates {
		if preferredAppName != "" && strings.EqualFold(filepath.Base(c), preferredAppName) {
			return c, nil
		}
	}
	return candidates[0], nil
}

func listAppBundlesInDir(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, entry := range entries {
		if entry.IsDir() && strings.HasSuffix(strings.ToLower(entry.Name()), ".app") {
			out = append(out, filepath.Join(dir, entry.Name()))
		}
	}
	return out, nil
}

func verifyMacAppBundle(appPath, preferredExeName string) error {
	macOSDir := filepath.Join(appPath, "Contents", "MacOS")
	entries, err := os.ReadDir(macOSDir)
	if err != nil {
		return fmt.Errorf("invalid macOS app bundle (missing Contents/MacOS): %w", err)
	}
	foundBinary := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		binPath := filepath.Join(macOSDir, entry.Name())
		info, err := os.Stat(binPath)
		if err != nil {
			continue
		}
		if preferredExeName != "" && entry.Name() == preferredExeName {
			if info.Mode().Perm()&0o111 == 0 {
				_ = os.Chmod(binPath, 0o755)
			}
			return nil
		}
		foundBinary = true
	}
	if !foundBinary {
		return errors.New("invalid macOS app bundle (Contents/MacOS contains no executable)")
	}
	return nil
}

func extractWindowsExeFromZip(zipPath, destDir, preferredExeName string) (string, error) {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return "", fmt.Errorf("open update zip %q: %w", zipPath, err)
	}
	defer func() { _ = zr.Close() }()

	destDirAbs, err := filepath.Abs(destDir)
	if err != nil {
		return "", fmt.Errorf("resolve stage dir %q: %w", destDir, err)
	}
	destDirReal, err := filepath.EvalSymlinks(destDirAbs)
	if err != nil {
		return "", fmt.Errorf("resolve real stage dir %q: %w", destDirAbs, err)
	}

	var chosen *zip.File
	for _, f := range zr.File {
		if _, err := validateZipEntryPath(destDirAbs, f.Name); err != nil {
			return "", err
		}
		if f.FileInfo().IsDir() || !strings.HasSuffix(strings.ToLower(f.Name), ".exe") {
			continue
		}
		base := path.Base(strings.ReplaceAll(f.Name, "\\", "/"))
		if preferredExeName != "" && strings.EqualFold(base, preferredExeName) {
			chosen = f
			break
		}
		if chosen == nil {
			chosen = f
		}
	}
	if chosen == nil {
		return "", errors.New("update zip does not contain a .exe binary")
	}

	targetName := preferredExeName
	if targetName == "" {
		targetName = path.Base(strings.ReplaceAll(chosen.Name, "\\", "/"))
	}
	targetPath := filepath.Join(destDirReal, targetName)
	if _, err := extractZipRegularFile(chosen, destDirAbs, destDirReal, targetPath, 0o755, maxExtractedBytes); err != nil {
		return "", err
	}
	return targetPath, nil
}

func copyFileToStage(srcPath, destDir string) (string, error) {
	in, err := os.Open(srcPath)
	if err != nil {
		return "", fmt.Errorf("open downloaded update %q: %w", srcPath, err)
	}
	defer func() { _ = in.Close() }()

	out, err := os.CreateTemp(destDir, ".r2sync-new-*.exe")
	if err != nil {
		return "", fmt.Errorf("create staged executable: %w", err)
	}
	tmpPath := out.Name()
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return "", fmt.Errorf("copy staged executable: %w", err)
	}
	if err := out.Chmod(0o755); err != nil {
		_ = out.Close()
		return "", fmt.Errorf("chmod staged executable: %w", err)
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return "", fmt.Errorf("sync staged executable: %w", err)
	}
	if err := out.Close(); err != nil {
		return "", fmt.Errorf("close staged executable: %w", err)
	}
	success = true
	return tmpPath, nil
}

func isInsideContentsMacOS(entryName string) bool {
	norm := strings.ReplaceAll(entryName, "\\", "/")
	return strings.Contains(norm, "/Contents/MacOS/")
}

func isStrictlyWithinDir(rootReal, candidate string) bool {
	prefix := rootReal + string(os.PathSeparator)
	return strings.HasPrefix(filepath.Clean(candidate), prefix)
}

func isWithinOrEqualDir(rootReal, candidate string) bool {
	clean := filepath.Clean(candidate)
	return clean == rootReal || isStrictlyWithinDir(rootReal, clean)
}

func isDriveQualifiedPath(p string) bool {
	slash := strings.ReplaceAll(p, "\\", "/")
	return len(slash) >= 2 && slash[1] == ':' && isASCIIAlpha(slash[0])
}

func resolvePathWithExistingSymlinks(destDirReal, target string) (string, error) {
	cur := filepath.Clean(target)
	var tail []string
	for {
		_, err := os.Lstat(cur)
		if err == nil {
			realCur, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", evalErr
			}
			for i := len(tail) - 1; i >= 0; i-- {
				realCur = filepath.Join(realCur, tail[i])
			}
			return filepath.Clean(realCur), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if cur == destDirReal {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
	return filepath.Clean(target), nil
}

func ensureSafeParentDir(destDirAbs, destDirReal, parentDir string) (string, error) {
	cleanParent := filepath.Clean(parentDir)
	if !isWithinOrEqualDir(destDirAbs, cleanParent) && !isWithinOrEqualDir(destDirReal, cleanParent) {
		return "", fmt.Errorf("parent directory %q escapes extraction root", parentDir)
	}

	cur := cleanParent
	var tail []string
	for {
		_, err := os.Lstat(cur)
		if err == nil {
			realCur, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", fmt.Errorf("resolve symlink ancestor %q: %w", cur, evalErr)
			}
			if !isWithinOrEqualDir(destDirReal, realCur) {
				return "", fmt.Errorf("symlink ancestor %q resolves outside extraction root", cur)
			}
			for i := len(tail) - 1; i >= 0; i-- {
				realCur = filepath.Join(realCur, tail[i])
			}
			realParent := filepath.Clean(realCur)
			if !isWithinOrEqualDir(destDirReal, realParent) {
				return "", fmt.Errorf("parent directory %q resolves outside extraction root", parentDir)
			}
			if err := os.MkdirAll(realParent, 0o755); err != nil {
				return "", fmt.Errorf("create parent dir %q: %w", realParent, err)
			}
			return realParent, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("stat ancestor %q: %w", cur, err)
		}
		if cur == destDirAbs || cur == destDirReal {
			return "", fmt.Errorf("extraction root %q does not exist", destDirReal)
		}
		next := filepath.Dir(cur)
		if next == cur {
			return "", fmt.Errorf("parent directory %q escapes extraction root", parentDir)
		}
		tail = append(tail, filepath.Base(cur))
		cur = next
	}
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}
