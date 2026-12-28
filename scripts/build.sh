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

# Configure GOCACHE cleanly: respect caller override, otherwise verify actual write access (handles macOS sandbox/CI) or fall back to /tmp/go-build.
if [[ -z "${GOCACHE:-}" ]]; then
  DEFAULT_GOCACHE="$(go env GOCACHE 2>/dev/null || true)"
  if is_dir_writable "$DEFAULT_GOCACHE"; then
    export GOCACHE="$DEFAULT_GOCACHE"
  else
    export GOCACHE="/tmp/go-build"
  fi
fi
mkdir -p "${GOCACHE}" 2>/dev/null || true

# Configure GOMODCACHE cleanly: respect caller override, otherwise fall back to pre-populated /tmp/gomodcache when default cache is read-only or missing project modules.
if [[ -z "${GOMODCACHE:-}" ]]; then
  DEFAULT_GOMODCACHE="$(go env GOMODCACHE 2>/dev/null || true)"
  if [[ -d "/tmp/gomodcache/github.com" ]] && { ! is_dir_writable "${DEFAULT_GOMODCACHE}/cache/download" || [[ ! -d "${DEFAULT_GOMODCACHE}/github.com/aws/aws-sdk-go-v2@v1.51.2" ]]; }; then
    export GOMODCACHE="/tmp/gomodcache"
  elif [[ -n "$DEFAULT_GOMODCACHE" ]]; then
    export GOMODCACHE="$DEFAULT_GOMODCACHE"
  fi
fi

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

echo "    Using Go:         $(go version)"
echo "    Using Wails CLI:  ${WAILS_BIN} ($("${WAILS_BIN}" version | head -n 1))"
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

echo "==> [1/5] Running frontend unit tests (Vitest)"
pnpm --dir frontend test --run

echo "==> [2/5] Building production frontend bundle (TypeScript + Vite)"
pnpm --dir frontend build

echo "==> [3/5] Running Go backend unit & race tests"
go test -count=1 -race ./...

# Isolate HOME for Wails binding generation so executing the temporary wailsbindings binary
# never mutates the user's real ~/Library/Application Support/r2sync directory (and works in read-only HOME sandboxes/CI).
BUILD_HOME="$(mktemp -d "${TMPDIR:-/tmp}/r2sync-wails-home.XXXXXX")"
cleanup() {
  rm -rf "${BUILD_HOME}" 2>/dev/null || true
  rm -f "${ROOT_DIR}"/*-res.syso 2>/dev/null || true
}
trap cleanup EXIT

echo "==> [4/5] Building macOS desktop bundle (${MACOS_PLATFORM})"
HOME="${BUILD_HOME}" "${WAILS_BIN}" build -clean -s -m -nosyncgomod -trimpath -platform "${MACOS_PLATFORM}"

echo "==> [5/5] Building Windows 10 GUI desktop executable (${WINDOWS_PLATFORM})"
# Note: Do NOT pass -clean here so both macOS .app and Windows 10 .exe coexist in build/bin/.
# Production mode automatically sets -H windowsgui (no console window) and -webview2 download embeds the WebView2 bootstrapper logic.
HOME="${BUILD_HOME}" "${WAILS_BIN}" build -s -m -nosyncgomod -trimpath -webview2 download -platform "${WINDOWS_PLATFORM}"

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

echo "==> Verifying compiled artifacts"
file "${MAC_BIN}"
file "${WIN_BIN}"
ls -lh "${MAC_BIN}" "${WIN_BIN}"

echo "==> Build & verification succeeded!"
