#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "==> Preparing Go & Wails build environment"

is_dir_writable() {
  local dir="$1"
  [[ -n "$dir" ]] || return 1
  mkdir -p "$dir" 2>/dev/null || return 1
  local probe="${dir}/.r2sync-write-probe.$$"
  if (: > "$probe") 2>/dev/null; then
    rm -f "$probe" 2>/dev/null || true
    return 0
  fi
  return 1
}

# Preserve GOPATH before any HOME isolation so Wails/Go always resolve the real Go workspace.
if [[ -z "${GOPATH:-}" ]]; then
  GOPATH="$(go env GOPATH 2>/dev/null || true)"
fi
export GOPATH

# Configure GOCACHE cleanly: respect caller override, otherwise verify actual write access (handles macOS sandbox/CI) or fall back to /tmp/go-build.
if [[ -z "${GOCACHE:-}" ]]; then
  DEFAULT_GOCACHE="$(go env GOCACHE 2>/dev/null || true)"
  if is_dir_writable "$DEFAULT_GOCACHE"; then
    GOCACHE="$DEFAULT_GOCACHE"
  else
    GOCACHE="/tmp/go-build"
  fi
fi
export GOCACHE
mkdir -p "${GOCACHE}" 2>/dev/null || true

# Configure GOMODCACHE cleanly: respect caller override, otherwise fall back to pre-populated /tmp/gomodcache when default cache is read-only or missing project modules.
if [[ -z "${GOMODCACHE:-}" ]]; then
  DEFAULT_GOMODCACHE="$(go env GOMODCACHE 2>/dev/null || true)"
  if [[ -d "/tmp/gomodcache/github.com" ]] && { ! is_dir_writable "${DEFAULT_GOMODCACHE}/cache/download" || [[ ! -d "${DEFAULT_GOMODCACHE}/github.com/aws/aws-sdk-go-v2@v1.51.2" ]]; }; then
    GOMODCACHE="/tmp/gomodcache"
  elif [[ -n "$DEFAULT_GOMODCACHE" ]]; then
    GOMODCACHE="$DEFAULT_GOMODCACHE"
  fi
fi
export GOMODCACHE

# Locate Wails v2 CLI in PATH, GOPATH/bin, or /tmp/gobin; install only if absent everywhere.
resolve_wails() {
  if [[ -n "${WAILS_BIN:-}" && -x "${WAILS_BIN}" ]]; then
    printf '%s\n' "${WAILS_BIN}"
    return 0
  fi
  if command -v wails >/dev/null 2>&1; then
    command -v wails
    return 0
  fi
  local gopath_wails
  gopath_wails="$(go env GOPATH)/bin/wails"
  if [[ -x "$gopath_wails" ]]; then
    printf '%s\n' "$gopath_wails"
    return 0
  fi
  if [[ -x "/tmp/gobin/wails" ]]; then
    printf '%s\n' "/tmp/gobin/wails"
    return 0
  fi
  echo "wails CLI not found locally; installing github.com/wailsapp/wails/v2/cmd/wails@v2.11.0..." >&2
  go install github.com/wailsapp/wails/v2/cmd/wails@v2.11.0
  printf '%s\n' "$gopath_wails"
}

WAILS_BIN="$(resolve_wails)"
MACOS_PLATFORM="${MACOS_PLATFORM:-darwin/arm64}"
WINDOWS_PLATFORM="${WINDOWS_PLATFORM:-windows/amd64}"
if [[ -n "${VERSION:-}" ]]; then
  APP_VERSION="${VERSION}"
else
  APP_VERSION="$(git describe --tags --exact-match 2>/dev/null || echo v1.1.0)"
fi
LDFLAGS="-X syncfiles/internal/version.Version=${APP_VERSION}"

MAC_OS="${MACOS_PLATFORM%/*}"
MAC_ARCH="${MACOS_PLATFORM#*/}"
WIN_OS="${WINDOWS_PLATFORM%/*}"
WIN_ARCH="${WINDOWS_PLATFORM#*/}"
RELEASE_DIR="build/release"
MAC_ZIP_NAME="r2sync-${MAC_OS}-${MAC_ARCH}.zip"
WIN_ASSET_NAME="r2sync-${WIN_OS}-${WIN_ARCH}.exe"
MAC_ZIP="${RELEASE_DIR}/${MAC_ZIP_NAME}"
WIN_ASSET="${RELEASE_DIR}/${WIN_ASSET_NAME}"

echo "    Using Go:         $(go version)"
echo "    Using Wails CLI:  ${WAILS_BIN} ($("${WAILS_BIN}" version | head -n 1))"
echo "    App Version:      ${APP_VERSION}"
echo "    GOCACHE:          $(go env GOCACHE)"
echo "    GOMODCACHE:       $(go env GOMODCACHE)"

# Ensure frontend dependencies are installed; if node_modules is already populated, sync Wails's package.json.md5
# so offline/sandbox builds do not trigger unnecessary registry checks.
if [[ ! -d "frontend/node_modules" ]]; then
  echo "==> Installing frontend dependencies"
  pnpm --dir frontend install --frozen-lockfile
elif [[ ! -f "frontend/package.json.md5" ]]; then
  if command -v md5 >/dev/null 2>&1; then
    md5 -q frontend/package.json | tr -d '\r\n' > frontend/package.json.md5
  elif command -v md5sum >/dev/null 2>&1; then
    md5sum frontend/package.json | awk '{printf "%s", $1}' > frontend/package.json.md5
  fi
fi

echo "==> [1/6] Running frontend unit tests (Vitest)"
pnpm --dir frontend test --run

echo "==> [2/6] Building production frontend bundle (TypeScript + Vite)"
pnpm --dir frontend build

echo "==> [3/6] Running Go backend unit & race tests"
go test -count=1 -race ./...

# Isolate HOME for Wails binding generation so executing the temporary wailsbindings binary
# never mutates the user's real ~/Library/Application Support/r2sync directory (and works in read-only HOME sandboxes/CI).
BUILD_HOME="$(mktemp -d "${TMPDIR:-/tmp}/r2sync-wails-home.XXXXXX")"
cleanup() {
  rm -rf "${BUILD_HOME}" 2>/dev/null || true
  rm -f "${ROOT_DIR}"/*-res.syso 2>/dev/null || true
}
trap cleanup EXIT

echo "==> [4/6] Building macOS desktop bundles (darwin/amd64 & ${MACOS_PLATFORM}, version ${APP_VERSION})"
rm -rf "${RELEASE_DIR}"
mkdir -p "${RELEASE_DIR}"

package_mac_zip() {
  local out_zip="$1"
  if command -v ditto >/dev/null 2>&1; then
    ditto -c -k --sequesterRsrc --keepParent "build/bin/r2sync.app" "${out_zip}"
  elif command -v zip >/dev/null 2>&1; then
    (cd build/bin && zip -ry "${ROOT_DIR}/${out_zip}" "r2sync.app")
  else
    echo "ERROR: Neither ditto nor zip is available to package r2sync.app" >&2
    exit 1
  fi
}

MAC_AMD64_ZIP_NAME="r2sync-darwin-amd64.zip"
MAC_AMD64_ZIP="${RELEASE_DIR}/${MAC_AMD64_ZIP_NAME}"
if [[ "${MACOS_PLATFORM}" != "darwin/amd64" ]]; then
  HOME="${BUILD_HOME}" "${WAILS_BIN}" build -clean -s -m -nosyncgomod -trimpath -ldflags "${LDFLAGS}" -platform "darwin/amd64"
  if [[ ! -f "build/bin/r2sync.app/Contents/MacOS/r2sync" ]]; then
    echo "ERROR: Expected darwin/amd64 binary missing" >&2
    exit 1
  fi
  package_mac_zip "${MAC_AMD64_ZIP}"
fi

HOME="${BUILD_HOME}" "${WAILS_BIN}" build -clean -s -m -nosyncgomod -trimpath -ldflags "${LDFLAGS}" -platform "${MACOS_PLATFORM}"

echo "==> [5/6] Building Windows 10 GUI desktop executable (${WINDOWS_PLATFORM}, version ${APP_VERSION})"
# Note: Do NOT pass -clean here so both macOS .app and Windows 10 .exe coexist in build/bin/.
# Production mode automatically sets -H windowsgui (no console window) and -webview2 download embeds the WebView2 bootstrapper logic.
HOME="${BUILD_HOME}" "${WAILS_BIN}" build -s -m -nosyncgomod -trimpath -ldflags "${LDFLAGS}" -webview2 download -platform "${WINDOWS_PLATFORM}"

MAC_BIN="build/bin/r2sync.app/Contents/MacOS/r2sync"
WIN_BIN="build/bin/r2sync.exe"

if [[ ! -f "${MAC_BIN}" ]]; then
  echo "ERROR: Expected macOS binary missing at ${MAC_BIN}" >&2
  exit 1
fi

if [[ ! -f "${WIN_BIN}" ]]; then
  echo "ERROR: Expected Windows 10 executable missing at ${WIN_BIN}" >&2
  exit 1
fi

echo "==> [6/6] Packaging release artifacts and generating checksums.txt"
package_mac_zip "${MAC_ZIP}"
cp "${WIN_BIN}" "${WIN_ASSET}"

RELEASE_ASSETS=()
if [[ -f "${MAC_AMD64_ZIP}" && "${MAC_ZIP_NAME}" != "${MAC_AMD64_ZIP_NAME}" ]]; then
  RELEASE_ASSETS+=("${MAC_AMD64_ZIP_NAME}")
fi
RELEASE_ASSETS+=("${MAC_ZIP_NAME}" "${WIN_ASSET_NAME}")

if command -v shasum >/dev/null 2>&1; then
  (cd "${RELEASE_DIR}" && shasum -a 256 "${RELEASE_ASSETS[@]}" > checksums.txt && shasum -a 256 -c checksums.txt)
elif command -v sha256sum >/dev/null 2>&1; then
  (cd "${RELEASE_DIR}" && sha256sum "${RELEASE_ASSETS[@]}" > checksums.txt && sha256sum -c checksums.txt)
else
  echo "ERROR: Neither shasum nor sha256sum is available to generate checksums.txt" >&2
  exit 1
fi

echo "==> Verifying compiled artifacts"
file "${MAC_BIN}"
file "${WIN_BIN}"
ls -lh "${MAC_BIN}" "${WIN_BIN}" "${MAC_ZIP}" "${WIN_ASSET}" "${RELEASE_DIR}/checksums.txt"
cat "${RELEASE_DIR}/checksums.txt"

echo "==> Build & verification succeeded!"
