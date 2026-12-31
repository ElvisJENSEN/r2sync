#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

TAG="${1:-${VERSION:-}}"
GITHUB_REPO="${GITHUB_REPO:-ElvisJENSEN/r2sync}"
RELEASE_DIR="build/release"

if [[ -z "${TAG}" ]]; then
  echo "Usage: bash scripts/release.sh <vMAJOR.MINOR.PATCH>" >&2
  echo "Example: bash scripts/release.sh v1.1.0" >&2
  exit 1
fi

if [[ ! "${TAG}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "ERROR: Invalid SemVer tag '${TAG}' (expected format like v1.1.0)" >&2
  exit 1
fi

resolve_gh() {
  if [[ -n "${GH_BIN:-}" && -x "${GH_BIN}" ]]; then
    printf '%s\n' "${GH_BIN}"
    return 0
  fi
  local agy_plugin_gh="${HOME}/.gemini/config/plugins/github/skills/github/scripts/gh"
  if [[ -x "${agy_plugin_gh}" ]]; then
    printf '%s\n' "${agy_plugin_gh}"
    return 0
  fi
  local agy_bin_gh="${HOME}/.gemini/antigravity/bin/gh"
  if [[ -x "${agy_bin_gh}" ]]; then
    printf '%s\n' "${agy_bin_gh}"
    return 0
  fi
  if command -v gh >/dev/null 2>&1; then
    command -v gh
    return 0
  fi
  echo "ERROR: GitHub CLI (gh) not found. Install gh or enable the Antigravity GitHub plugin." >&2
  exit 1
}

GH_CLI="$(resolve_gh)"

echo "==> Checking GitHub authentication for ${GITHUB_REPO}"
"${GH_CLI}" auth status >/dev/null

EXPECTED_ASSETS=(
  "r2sync-darwin-arm64.zip"
  "r2sync-darwin-amd64.zip"
  "r2sync-windows-amd64.exe"
  "checksums.txt"
)

verify_local_release_dir() {
  [[ -f "${RELEASE_DIR}/checksums.txt" ]] || return 1
  for asset in "${EXPECTED_ASSETS[@]}"; do
    [[ -f "${RELEASE_DIR}/${asset}" ]] || return 1
  done
  if command -v shasum >/dev/null 2>&1; then
    (cd "${RELEASE_DIR}" && shasum -a 256 -c checksums.txt >/dev/null)
  else
    (cd "${RELEASE_DIR}" && sha256sum -c checksums.txt >/dev/null)
  fi
}

if [[ "${SKIP_BUILD:-0}" == "1" ]] && verify_local_release_dir; then
  echo "==> Reusing verified local artifacts in ${RELEASE_DIR} for ${TAG}"
else
  echo "==> [1/4] Building and testing all release binaries locally (${TAG})"
  VERSION="${TAG}" bash scripts/build.sh
fi

verify_local_release_dir || {
  echo "ERROR: Release artifacts in ${RELEASE_DIR} failed verification" >&2
  exit 1
}

git_push_with_auth() {
  if GIT_TERMINAL_PROMPT=0 git push "$@" 2>/dev/null; then
    return 0
  fi
  GIT_TERMINAL_PROMPT=0 git \
    -c 'credential.helper=' \
    -c "credential.helper=!${GH_CLI} auth git-credential" \
    push "$@"
}

echo "==> [2/4] Syncing git branch & tag ${TAG} to origin (${GITHUB_REPO})"
CURRENT_BRANCH="$(git branch --show-current)"
if [[ -n "${CURRENT_BRANCH}" ]]; then
  git_push_with_auth -u origin "${CURRENT_BRANCH}"
fi

if ! git rev-parse -q --verify "refs/tags/${TAG}" >/dev/null; then
  git tag -a "${TAG}" -m "Release ${TAG}"
fi
git_push_with_auth origin "${TAG}"

echo "==> [3/4] Preparing draft GitHub Release ${TAG} on ${GITHUB_REPO}"
if ! "${GH_CLI}" release view "${TAG}" -R "${GITHUB_REPO}" >/dev/null 2>&1; then
  NOTES="${RELEASE_NOTES:-r2sync ${TAG} 跨平台桌面同步工具发布包（macOS Apple Silicon / Intel + Windows 10/11 + SHA-256 校验清单）。}"
  "${GH_CLI}" release create "${TAG}" \
    -R "${GITHUB_REPO}" \
    --draft \
    --title "r2sync ${TAG}" \
    --notes "${NOTES}"
fi

REMOTE_ASSETS_JSON="$("${GH_CLI}" release view "${TAG}" -R "${GITHUB_REPO}" --json assets)"

compute_sha256() {
  local file="$1"
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "${file}" | awk '{print $1}'
  else
    sha256sum "${file}" | awk '{print $1}'
  fi
}

TOTAL_FILES="${#EXPECTED_ASSETS[@]}"
IDX=0
for asset in "${EXPECTED_ASSETS[@]}"; do
  IDX=$((IDX + 1))
  LOCAL_PATH="${RELEASE_DIR}/${asset}"
  LOCAL_SIZE="$(wc -c < "${LOCAL_PATH}" | tr -d '[:space:]')"
  LOCAL_SHA="$(compute_sha256 "${LOCAL_PATH}")"

  ALREADY_OK="0"
  if [[ "${FORCE_UPLOAD:-0}" != "1" ]]; then
    MATCH_CHECK="$(
      printf '%s' "${REMOTE_ASSETS_JSON}" | python3 -c '
import json, sys
name, want_size, want_sha = sys.argv[1], int(sys.argv[2]), sys.argv[3].lower()
data = json.load(sys.stdin)
for a in data.get("assets", []):
    if a.get("name") == name and int(a.get("size", -1)) == want_size:
        digest = (a.get("digest") or "").lower()
        if not digest or digest == "sha256:" + want_sha:
            print("1")
            sys.exit(0)
print("0")
' "${asset}" "${LOCAL_SIZE}" "${LOCAL_SHA}" 2>/dev/null || echo "0"
    )"
    ALREADY_OK="${MATCH_CHECK}"
  fi

  if [[ "${ALREADY_OK}" == "1" ]]; then
    echo "    [${IDX}/${TOTAL_FILES}] Skipping ${asset} (${LOCAL_SIZE} B already uploaded & verified)"
    continue
  fi

  echo "    [${IDX}/${TOTAL_FILES}] Uploading ${asset} (${LOCAL_SIZE} B)..."
  "${GH_CLI}" release upload "${TAG}" "${LOCAL_PATH}" --clobber -R "${GITHUB_REPO}"
done

echo "==> [4/4] Verifying all assets on GitHub Release ${TAG} and publishing live"
"${GH_CLI}" release edit "${TAG}" -R "${GITHUB_REPO}" --draft=false
"${GH_CLI}" release view "${TAG}" -R "${GITHUB_REPO}" --json tagName,url,isDraft,assets

echo "==> Release ${TAG} is LIVE at https://github.com/${GITHUB_REPO}/releases/tag/${TAG}"
