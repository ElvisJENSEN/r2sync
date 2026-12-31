# 自定义传输分片大小 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add user-configurable transfer part size (`自动 16~64 MiB` or custom `5 ~ 512 MiB`) across settings persistence, R2 multipart upload, HTTP Range resumable download, 95% free-tier quota pre-flight accounting, and the compact Settings UI.

**Architecture:** Persist `partSizeMb` (`0` = auto adaptive `16~64 MiB` upload / `64 MiB` download; `5..512` = fixed `MiB` chunk size) in `config.Config`, and share `ResolvePartSizeConfig` + `EffectiveFixedUploadPartSize` between `r2.TransferManager` and `r2.QuotaGuard` so upload part splitting, Range download chunking, and Class A/B pre-flight operation estimates stay 100% consistent (including when custom `64 MiB` is selected). Expose an Auto/Custom toggle, integer `MiB` input, quick preset chips, and strict `5 ~ 512 MiB` validation in `SettingsModal`.

**Tech Stack:** Go 1.25, Wails v2 (`v2.11.0`), React 18, TypeScript, Tailwind CSS v3, Vitest + React Testing Library.

**Spec:** `docs/superpowers/specs/2027-01-01-custom-part-size-design.md`

## Global Constraints

- Binary `MiB` unit strictly (`1 MiB = 1024 * 1024 = 1,048,576` bytes) so the minimum custom value `5 MiB` (`5,242,880` B) never violates Cloudflare R2 / S3 Multipart Upload's `5 MiB` minimum non-tail part limit (`EntityTooSmall`).
- Valid `Config.PartSizeMB` values: `0` (`AutoPartSizeMB`, default) or `5..512` (`MinPartSizeMB = 5`, `MaxPartSizeMB = 512`).
- Zero Cloudflare R2 paid fees: preserve `SafeStorageLimitBytes = 9,500,000,000` (`9.50 GB`), `SafeClassALimitOps = 950,000`, `SafeClassBLimitOps = 9,500,000`, and `DefaultRelaySegmentBytes = 8,000,000,000` (`8.00 GB`) unchanged.
- `TransferManager` and `QuotaGuard` must compute identical upload part counts and download Range chunk counts for every `partSizeMb` (`0` and `5..512`).
- UI validation message in `SettingsModal` when custom mode input is not an integer in `5..512`: `"自定义分片大小需为 5 ~ 512 MiB 的整数（R2 要求最小 5 MiB）"`.
- Compact desktop layout: fit cleanly inside the `440px` minimum window width and `468px` max-width `SettingsModal` without horizontal overflow.

## Review Focus

1. **Custom fixed `64 MiB` (`partSizeMb = 64`) vs Auto (`partSizeMb = 0`):** Because `PartSizeBytes` is also `64 MiB`, a `128 MiB` file at `8` upload threads must shrink to `16 MiB` parts in Auto mode (`0`) yet stay at fixed `64 MiB` (`2` parts) when the user explicitly sets `partSizeMb = 64`, in both `TransferManager` and `QuotaGuard` (pinned in Task 1).
2. **Legacy `v1.0`/`v1.1.0` config migration and out-of-range JSON values:** Omitted `partSizeMb` or negative values must load as `0` (Auto), while hand-edited JSON `1..4` clamps to `5` and `> 512` clamps to `512` (pinned in Task 1).
3. **S3 `10,000`-part ceiling with small fixed part size:** Passing `5 MiB` fixed part size on a `> 50 GiB` payload must raise the effective part size to a `1 MiB`-aligned multiple fitting within `10,000` parts in both `EffectiveFixedUploadPartSize` and `QuotaGuard` rather than failing mid-upload (pinned in Task 1).
4. **Resuming an interrupted `.r2sync.part` download after changing `partSizeMb`:** If a download fails partway under one `partSizeMb` and the user changes `partSizeMb` before retrying, resume offset rounding (`(existing / m.partSize) * m.partSize`) and tail truncation must re-align cleanly without corrupting the final SHA-256 (pinned in Task 2).
5. **Invalid custom inputs (`""`, `"4"`, `"513"`, `"16.5"`, `"-8"`) in `SettingsModal`:** Both「保存设置」and「测试连接并查额度」must reject invalid custom inputs with the exact Chinese error banner without calling `bridge.saveConfig` or `bridge.testConnection` (pinned in Task 3).

---

### Task 1: Config Schema & R2 Custom Part-Size Primitives

**Files:**
- Modify: `internal/config/config.go`
- Test: `internal/config/config_test.go`
- Modify: `internal/r2/types.go`
- Modify: `internal/r2/transfer.go`
- Modify: `internal/r2/quota.go`
- Test: `internal/r2/transfer_test.go`
- Test: `internal/r2/quota_test.go`

**Interfaces:**
- Consumes: existing `config.Config`, `r2.TransferManager`, `r2.QuotaGuard`.
- Produces:
  - `config.AutoPartSizeMB = 0`, `config.MinPartSizeMB = 5`, `config.MaxPartSizeMB = 512`
  - `Config.PartSizeMB int` (`json:"partSizeMb"`)
  - `r2.MinPartSizeMB = config.MinPartSizeMB`, `r2.MaxPartSizeMB = config.MaxPartSizeMB`
  - `r2.ResolvePartSizeConfig(partSizeMB int) (partSizeBytes int64, fixed bool)`
  - `r2.EffectiveFixedUploadPartSize(payloadSize, fixedPartSize int64) int64`
  - `r2.NewTransferManagerForConfig(raw RawS3API, partSizeMB int, concurrency int, onOps OpsCounterFunc) *TransferManager`
  - `(*r2.TransferManager).FixedPartSize() bool`

- [ ] **Step 1: Write failing config & R2 unit tests**

In `internal/config/config_test.go`:
- Update `expectedKeys` in `TestConfigNormalizeAndPersist` to include `"partSizeMb"`.
- Add `TestConfigPartSizeMBNormalizationAndMigration(t *testing.T)` verifying:
  - `DefaultConfig().PartSizeMB == 0`
  - Loading legacy JSON without `"partSizeMb"` yields `PartSizeMB == 0`
  - Normalization table: `-10 -> 0`, `0 -> 0`, `1 -> 5`, `4 -> 5`, `5 -> 5`, `64 -> 64`, `512 -> 512`, `1024 -> 512`
  - `Save` + `Load` round-trip preserves `PartSizeMB: 32` and `PartSizeMB: 0`.

In `internal/r2/transfer_test.go`:
- Add `TestResolvePartSizeConfigAndFixed64MiB(t *testing.T)` verifying:
  - `ResolvePartSizeConfig(0)` returns `(PartSizeBytes, false)`
  - `ResolvePartSizeConfig(-5)` returns `(PartSizeBytes, false)`
  - `ResolvePartSizeConfig(3)` returns `(5*1024*1024, true)`
  - `ResolvePartSizeConfig(64)` returns `(64*1024*1024, true)`
  - `ResolvePartSizeConfig(999)` returns `(512*1024*1024, true)`
  - For a `128 MiB` payload with `concurrency = 8`: `NewTransferManagerForConfig(fake, 0, 8, nil)` uses `16 MiB` (`8` parts), whereas `NewTransferManagerForConfig(fake, 64, 8, nil)` uses fixed `64 MiB` (`2` parts), and `NewTransferManagerForConfig(fake, 5, 4, nil)` on a `12 MiB` file uploads `3` parts (`5 MiB`, `5 MiB`, `2 MiB`) and downloads via `3` `GetRange` calls (`5 MiB`, `5 MiB`, `2 MiB`).
- Add `TestEffectiveFixedUploadPartSize10000PartsClamp(t *testing.T)` verifying:
  - `EffectiveFixedUploadPartSize(60*1024*1024*1024, 5*1024*1024)` returns `7 * 1024 * 1024` (`ceilDiv(60 GiB, 10000)` rounded up to `1 MiB`, keeping part count `<= 10000`), while `EffectiveFixedUploadPartSize(5000, 1024)` returns `1024`.

In `internal/r2/quota_test.go`:
- Add `TestQuotaPreFlightCustomPartSizeMB(t *testing.T)` verifying:
  - For a `128 MiB` upload at `UploadConcurrency = 8`:
    - `cfg.PartSizeMB = 0` estimates `uploadA = 2 + 8 = 10` (+ `4` downstream A = `14` `EstClassADelta`) and `downloadChunks = 2` (`64 MiB` download chunks).
    - `cfg.PartSizeMB = 64` estimates `uploadA = 2 + 2 = 4` (+ `4` downstream A = `8` `EstClassADelta`) and `downloadChunks = 2`.
    - `cfg.PartSizeMB = 16` estimates `uploadA = 2 + 8 = 10` (+ `4` downstream A = `14` `EstClassADelta`) and `downloadChunks = 8` (`16 MiB` download chunks).
  - `PreFlightDownload` with a pending `128 MiB` object estimates `2` range chunks when `cfg.PartSizeMB = 0` or `64`, and `8` range chunks when `cfg.PartSizeMB = 16`.

- [ ] **Step 2: Run Go tests to verify they fail**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/config ./internal/r2`
Expected: FAIL with undefined `PartSizeMB`, `ResolvePartSizeConfig`, `EffectiveFixedUploadPartSize`, and `NewTransferManagerForConfig`.

- [ ] **Step 3: Implement config & R2 custom part-size support**

In `internal/config/config.go`:
- Define `AutoPartSizeMB = 0`, `MinPartSizeMB = 5`, `MaxPartSizeMB = 512`, add `PartSizeMB int` (`json:"partSizeMb"`) to `Config`, and normalize `PartSizeMB` in `Config.Normalized()` (`<= 0 -> 0`, `< MinPartSizeMB -> MinPartSizeMB`, `> MaxPartSizeMB -> MaxPartSizeMB`).

In `internal/r2/types.go`:
- Export `MinPartSizeMB = config.MinPartSizeMB`, `MaxPartSizeMB = config.MaxPartSizeMB`, `ResolvePartSizeConfig(partSizeMB int) (int64, bool)`, and `EffectiveFixedUploadPartSize(payloadSize, fixedPartSize int64) int64`.

In `internal/r2/transfer.go`:
- Add `fixedPartSize bool` field and `FixedPartSize() bool` getter on `TransferManager`.
- In `NewTransferManagerWithConcurrency(raw, partSize, concurrency, onOps)`: keep existing semantics (`fixedPartSize = partSize > 0 && partSize != PartSizeBytes`; normalize `partSize <= 0` to `PartSizeBytes`).
- Add `NewTransferManagerForConfig(raw RawS3API, partSizeMB int, concurrency int, onOps OpsCounterFunc) *TransferManager` using `ResolvePartSizeConfig(partSizeMB)`.
- In `uploadFileRange`: compute `effPartSize` via `EffectiveFixedUploadPartSize(payloadSize, m.partSize)` when `m.fixedPartSize` is true, else `EffectiveUploadPartSize(payloadSize, m.partSize, m.Concurrency())`.

In `internal/r2/quota.go`:
- Add a helper on `QuotaGuard` resolving `(uploadPartSizeFn func(int64) int64, downloadChunkSize int64)` for `norm config.Config`:
  - When `g.partSize > 0 && g.partSize != PartSizeBytes`: byte-level test override (`EffectiveFixedUploadPartSize(segSize, g.partSize)` and `g.partSize`).
  - Otherwise: call `partBytes, fixed := ResolvePartSizeConfig(norm.PartSizeMB)`; if `fixed`, use `EffectiveFixedUploadPartSize(segSize, partBytes)` and `partBytes`; else use `EffectiveUploadPartSize(segSize, PartSizeBytes, norm.UploadConcurrency)` and `PartSizeBytes`.
- Use that helper in `PreFlightUploadSegments`, `PreFlightDownload`, and `helperTM` construction inside `inspectQuota`.

- [ ] **Step 4: Run Go tests for `config` and `r2` to verify they pass**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test -count=1 -race ./internal/config ./internal/r2`
Expected: PASS

- [ ] **Step 5: Commit Task 1**

```bash
git add internal/config/config.go internal/config/config_test.go internal/r2/types.go internal/r2/transfer.go internal/r2/quota.go internal/r2/transfer_test.go internal/r2/quota_test.go
git commit -m "feat(r2): support configurable transfer partSizeMb across config, transfer, and quota guard"
```

---

### Task 2: Sync Engine & Wails App Wiring

**Files:**
- Modify: `internal/syncer/engine.go`
- Test: `internal/syncer/engine_test.go`
- Modify: `internal/app/app.go`
- Test: `internal/app/app_test.go`

**Interfaces:**
- Consumes: `Config.PartSizeMB`, `r2.NewTransferManagerForConfig`, `r2.NewQuotaGuard`.
- Produces:
  - `Engine` honoring `cfg.PartSizeMB` whenever `EngineOptions.PartSize <= 0` (while preserving `EngineOptions.PartSize > 0` byte overrides for existing unit tests).
  - `App.TestConnection(cfg)` honoring draft `cfg.PartSizeMB` and `cfg.UploadConcurrency`.

- [ ] **Step 1: Write failing Engine & App tests**

In `internal/syncer/engine_test.go`:
- Add `TestEngineCustomPartSizeUploadDownloadAndResumeAfterChange(t *testing.T)` (with `EngineOptions{}` leaving `PartSize: 0` so `cfg.PartSizeMB` drives chunking):
  - Upload a `12 MiB` file with `PartSizeMB: 5, UploadConcurrency: 2`; assert `CreateMultipart` + `3` `UploadPart` calls (`5 MiB`, `5 MiB`, `2 MiB`) occurred instead of single-part `PutSingle`.
  - Start downloader with `PartSizeMB: 5`, inject an error on the 2nd `GetRange` call (`offset == 5 MiB`) so `5 MiB` remains in `.r2sync.part`, then call `UpdateConfig` on the downloader changing `PartSizeMB` to `8` (`8 MiB`), re-run `TriggerDownloadCheck`, and verify resume re-aligns cleanly (`offset == 0` since `(5 MiB / 8 MiB) * 8 MiB == 0`, or with `7 MiB` -> `5 MiB` aligned), downloads the file intact, verifies SHA-256, and deletes the R2 object.

In `internal/app/app_test.go`:
- Extend config save/test-connection coverage (`TestAppCustomPartSizeConfigAndTestConnection`) verifying `SaveConfig` with `PartSizeMB: 24` persists and emits `PartSizeMB == 24`, and `TestConnection` succeeds with draft `PartSizeMB: 16`.

- [ ] **Step 2: Run Go tests for `syncer` and `app` to verify they fail**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/syncer ./internal/app`
Expected: FAIL because `Engine` currently forces `opts.PartSize = r2.PartSizeBytes` (`64 MiB`), causing the `12 MiB` file to use `PutSingle` instead of `5 MiB` multipart parts.

- [ ] **Step 3: Wire `PartSizeMB` in `internal/syncer/engine.go` and `internal/app/app.go`**

In `internal/syncer/engine.go`:
- In `normalizeOptions(opts EngineOptions)`: clamp negative `opts.PartSize < 0` to `0`, leaving `0` to mean "derive from `cfg.PartSizeMB`" (do not overwrite `0` with `r2.PartSizeBytes`).
- In `buildClients(cfg config.Config)`:
  - When `overridePartSize > 0`: construct `tm = r2.NewTransferManagerWithConcurrency(raw, overridePartSize, norm.UploadConcurrency, onOps)` and `qg = r2.NewQuotaGuard(raw, tm, analytics, store, overridePartSize)`.
  - When `overridePartSize <= 0`: construct `tm = r2.NewTransferManagerForConfig(raw, norm.PartSizeMB, norm.UploadConcurrency, onOps)` and `qg = r2.NewQuotaGuard(raw, tm, analytics, store, 0)`.

In `internal/app/app.go`:
- In `TestConnection(cfg config.Config)`: construct `tm := r2.NewTransferManagerForConfig(raw, norm.PartSizeMB, norm.UploadConcurrency, ...)` and `qg := r2.NewQuotaGuard(raw, tm, a.analytics, a.store, 0)`.

- [ ] **Step 4: Run Go tests across all packages to verify they pass**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test -count=1 -race ./...`
Expected: PASS across all 7 Go packages (`app`, `config`, `r2`, `state`, `syncer`, `updater`, `version`).

- [ ] **Step 5: Commit Task 2**

```bash
git add internal/syncer/engine.go internal/syncer/engine_test.go internal/app/app.go internal/app/app_test.go
git commit -m "feat(syncer,app): wire custom partSizeMb into sync engine and connection test"
```

---

### Task 3: Frontend Settings UI, Vitest Coverage & Docs

**Files:**
- Modify: `frontend/src/types.ts`
- Modify: `frontend/src/bridge.ts`
- Modify: `frontend/src/components/SettingsModal.tsx`
- Test: `frontend/src/__tests__/App.test.tsx`
- Modify: `README.md`

**Interfaces:**
- Consumes: Go `Config` JSON field `partSizeMb: number`.
- Produces:
  - `Config.partSizeMb: number` (`0` = auto, `5..512` = custom MiB), `MIN_PART_SIZE_MB = 5`, `MAX_PART_SIZE_MB = 512` in `frontend/src/types.ts`
  - `DEFAULT_CONFIG.partSizeMb = 0` in `frontend/src/bridge.ts`
  - Settings UI controls in `frontend/src/components/SettingsModal.tsx`:
    - Mode select `aria-label="传输分片模式"` (`"auto"` -> `自动（默认 16~64 MiB）`, `"custom"` -> `自定义（5~512 MiB）`)
    - Custom integer input `aria-label="自定义分片大小 (MiB)"` (shown when mode is `"custom"`, initialized to `"64"` when switching from `"auto"`)
    - Preset buttons `8`, `16`, `32`, `64`, `128`, `256` MiB in custom mode
    - Validation gating both `handleSave` and `handleTest` with exact message `"自定义分片大小需为 5 ~ 512 MiB 的整数（R2 要求最小 5 MiB）"`

- [ ] **Step 1: Write failing frontend Vitest tests**

In `frontend/src/__tests__/App.test.tsx`:
- Add `partSizeMb: 0` to `setupBridgeMock`'s default `currentConfig`.
- Add test `'configures custom transfer part size via presets, free input, and validates 5~512 MiB range'` verifying:
  1. Opening Settings defaults `传输分片模式` to `"auto"` (`partSizeMb === 0`) and hides `自定义分片大小 (MiB)`.
  2. Switching `传输分片模式` to `"custom"` reveals `自定义分片大小 (MiB)` defaulted to `"64"` plus preset buttons (`8 MiB`, `16 MiB`, `32 MiB`, `64 MiB`, `128 MiB`, `256 MiB`).
  3. Entering invalid values (`""`, `"4"`, `"513"`, `"16.5"`) and clicking either「测试连接并查额度」or「保存设置」renders `"自定义分片大小需为 5 ~ 512 MiB 的整数（R2 要求最小 5 MiB）"` and calls neither `bridge.testConnection` nor `bridge.saveConfig`.
  4. Clicking preset `16 MiB` updates the input to `"16"`, and typing a custom integer `"24"` then clicking「保存设置」calls `bridge.saveConfig` with `partSizeMb: 24`.
  5. Re-opening Settings when `config.partSizeMb === 24` initializes in `"custom"` mode with `"24"`, and switching back to `"auto"` saves `partSizeMb: 0`.

- [ ] **Step 2: Run Vitest to verify the new test fails**

Run: `pnpm --dir frontend test --run`
Expected: FAIL because `传输分片模式` and `partSizeMb` do not exist yet.

- [ ] **Step 3: Implement `partSizeMb` in `types.ts`, `bridge.ts`, `SettingsModal.tsx`, and document in `README.md`**

- Update `frontend/src/types.ts` (`partSizeMb: number` on `Config`; export `MIN_PART_SIZE_MB = 5`, `MAX_PART_SIZE_MB = 512`, `PART_SIZE_PRESETS_MB = [8, 16, 32, 64, 128, 256] as const`).
- Update `frontend/src/bridge.ts` (`partSizeMb: 0` in `DEFAULT_CONFIG`).
- Update `frontend/src/components/SettingsModal.tsx`:
  - Derive/manage `partSizeMode: 'auto' | 'custom'` and `customPartSizeInput: string` synchronized in the `useEffect([open, initialConfig])` hook (`initialConfig.partSizeMb > 0 ? 'custom' : 'auto'` and `initialConfig.partSizeMb > 0 ? String(initialConfig.partSizeMb) : '64'`).
  - Add helper `resolveDraftWithPartSize(): { cfg: Config; error: string | null }` checking `/^\d+$/.test(trimmed)` and `5 <= val && val <= 512` when `partSizeMode === 'custom'`, returning `partSizeMb: 0` when `partSizeMode === 'auto'`.
  - Gate both `handleTest` and `handleSave` on `resolveDraftWithPartSize()`.
  - Render compact section `传输分片大小（上传 / 下载）` below the Prefix & Upload Concurrency grid so controls never wrap awkwardly at `440px` width.
- Update `README.md` features & configuration bullets to document `传输分片大小`（默认自动 `16~64 MiB`，支持自定义 `5~512 MiB`）.

- [ ] **Step 4: Run Vitest, frontend production build, and full Go test suite**

Run: `pnpm --dir frontend test --run && pnpm --dir frontend build && GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test -count=1 -race ./...`
Expected: PASS (all Vitest suites green, `tsc --noEmit && vite build` clean, all 7 Go packages green).

- [ ] **Step 5: Commit Task 3**

```bash
git add frontend/src/types.ts frontend/src/bridge.ts frontend/src/components/SettingsModal.tsx frontend/src/__tests__/App.test.tsx README.md
git commit -m "feat(ui): add customizable transfer part size (auto / 5-512 MiB) in settings"
```
