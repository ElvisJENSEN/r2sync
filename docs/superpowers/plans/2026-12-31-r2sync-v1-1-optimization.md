# Cloudflare R2 跨国文件中转同步工具 v1.1 优化 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在严守 Cloudflare R2 9.50 GB / 95% 月度永久免费额度零费用红线的前提下，为 `r2sync` 增加超 9.50 GB 大文件 8.00 GB 流式分段接力与下载端单临时文件原位拼接、1~16 可配置单文件多连接并发上传线程、全界面版本号显示，以及基于 `ElvisJENSEN/r2sync` GitHub Releases 的版本检测与任务空闲态跨平台自动更新。

**Architecture:** 在现有 Wails v2（Go 1.25 + React/TypeScript/Tailwind）架构基础上，新增 `internal/version`（编译期版本注入与 SemVer 比较）和 `internal/updater`（GitHub Releases 最新版检测、`checksums.txt` SHA-256 强校验、空闲门禁与 macOS `.app` / Win10 `.exe` 原地 `.old` 回滚自替换）；扩展 `internal/config` 与 `internal/state` 支持并发线程数、自动更新配置与多段断点状态；升级 `internal/r2` 与 `internal/syncer` 实现独立 HTTP/1.1 多 TCP 连接池、`16~64 MiB` 自适应分片、原文件 `SectionReader` 流式分段上传、全剩余分段请求数前置预检以及下载端单 `.r2sync.part` 偏移直写拼接。

**Tech Stack:** Go 1.25, Wails v2 (`v2.11.0`), AWS SDK for Go v2 (`service/s3`), `archive/zip`, `net/http`, React 18, TypeScript, Tailwind CSS v3, Vite, Vitest, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-31-r2sync-v1-1-optimization-design.md`

## Global Constraints

- **95% 免费额度红线严格不变（十进制口径）**：`SafeStorageLimitBytes = 9_500_000_000`（`9.50 GB`），`SafeClassALimitOps = 950_000`，`SafeClassBLimitOps = 9_500_000`，所有上传强制 `StorageClass = STANDARD`。任何时刻 R2 桶内最多只驻留 1 个文件的 1 个分段（默认单段上限 `DefaultRelaySegmentBytes = 8_000_000_000`，即 `8.00 GB`）。
- **零双倍本地磁盘占用**：上传端必须通过 `io.NewSectionReader` 原位读取源文件区间，禁止生成本地切片临时文件；下载端必须将每个分段按全局偏移 `segOffset` 直接写入同一个 `<dst>.r2sync.part`，禁止落盘多个分段文件后再二次复制合并。
- **全剩余分段请求额度前置预检**：多段文件在第 `k` 段上传前，存储容量按当前单段 `segSize` 校验 `<= 9.50 GB`，但月度 A/B 类请求必须累加第 `k..N` 全部剩余分段的总消耗校验 `<= 95%` 红线，严禁传到中途因请求额度耗尽卡死。
- **单文件多连接并发上传**：`UploadConcurrency` 范围 `1..16`（默认 `8`）；默认 S3 HTTP Transport 必须禁用 HTTP/2 单连接多路复用（`ForceAttemptHTTP2 = false` 且 `TLSNextProto` 为非 nil 空 map）并按并发数扩展连接池；`EffectiveUploadPartSize` 在 `TransferManager` 与 `QuotaGuard` 中严格同源调用。
- **v1.0 配置平滑迁移与显式开关保留**：不存在配置文件或加载缺少新字段的 v1.0 `config.json` 时，默认 `uploadConcurrency = 8`、`autoUpdate = true`、`githubRepo = "ElvisJENSEN/r2sync"`；但用户显式保存 `"autoUpdate": false` 后重新加载必须保持 `false`。
- **安全自动更新与任务空闲门禁**：GitHub Releases 更新包必须通过 `checksums.txt`（或 Release Asset `digest` `sha256:`）完成 SHA-256 校验，缺失摘要或校验不符一律拒绝替换；同步引擎 `Active == true` 时更新挂起为 `waiting_idle`，仅在空闲时执行 `.old` 备份替换与自动重启。
- **跨平台零 CGO 构建**：所有新增代码必须在 macOS 上纯 Go 编译出 `darwin/arm64` `.app` 与 `windows/amd64` `.exe`（文件句柄在 `os.Rename` / `os.Truncate` / 删除前严格关闭）。

## Review Focus

1. **v1.0 旧 `config.json` 升级默认开启 `autoUpdate` 与用户显式关闭 `autoUpdate: false` 的持久化保持**：反序列化不含 `"autoUpdate"` 键的旧 JSON 必须得到 `AutoUpdate == true`，而保存 `AutoUpdate: false` 后再次 `Load` 或调用 `Normalized()` 绝不能把 `false` 覆盖回 `true`。（由 Task 1 `TestConfigV1MigrationAndExplicitAutoUpdateFalse` 锁定）
2. **多段大文件在第 1 段满足 `<= 9.50 GB` 存储红线，但后续分段累计会突破 95% 月度 A/B 类请求上限**：`PreFlightUploadSegments` 必须在第 1 段启动前汇总 `1..N` 所有分段的上传/预检/下载/轮询请求数并直接触发 `QuotaExceededError` 拦截。（由 Task 2 `TestPreFlightUploadSegmentsBlocksWhenRemainingTotalOpsExceed95Percent` 锁定）
3. **下载端接收第 2/3 段时校验失败回滚，或落盘后删除 R2 前断网重试的幂等性**：第 2 段 SHA-256 不匹配时仅把 `.r2sync.part` 截断回 `segOffset`（完好保留第 1 段字节且不删 R2 第 2 段）；若第 1 段已完成校验写入 `.meta` 但 `DeleteObject` 前中断，重遇第 1 段时核对本地对应区间哈希通过后直接幂等删除 R2 对象，不重下数据。（由 Task 2 `TestDownloadSegmentRollbackAndIdempotentCleanup` 锁定）
4. **上传端在多段接力中途（如第 1/3 段处于 `waiting_remote`）重启，或续传下一段前源文件在本地被修改**：重启后确认第 1 段从 R2 消失后必须自动继续上传第 2/3、3/3 段（绝不能在第 1 段消失时提前标为 `synced`）；若续传前检测到源文件大小或 `mtime` 已变，必须立即报错终止以防拼出损坏文件。（由 Task 3 `TestEngineMultiSegmentResumeAndSourceModifiedGuard` 锁定）
5. **自动更新遇到无校验摘要/错误哈希、同步任务进行中、或替换写入失败回滚**：缺失 SHA-256 或哈希不符必须拒绝应用；`IsBusy() == true` 时下载完必须停在 `waiting_idle` 直至 `NotifyIdle()` 触发；新文件落地失败时必须将 `.old` 回滚恢复原可执行文件。（由 Task 4 `TestUpdaterChecksumGuardIdleGateAndRollback` 锁定）

---

## File Structure

- `internal/version/version.go` & `version_test.go`: 编译期注入版本号（默认 `"v1.1.0"`）、默认仓库 `"ElvisJENSEN/r2sync"`、仓库地址规范化与 SemVer 比较器。
- `internal/config/config.go` & `config_test.go`: 新增 `UploadConcurrency`（`1..16`，默认 `8`）、`AutoUpdate`（默认 `true`）、`GitHubRepo`（默认 `"ElvisJENSEN/r2sync"`）及 v1.0 配置无缝迁移。
- `internal/state/store.go` & `store_test.go`: `FileRecord` 扩展分段持久化游标（`SegmentIndex`、`SegmentTotal`、`SegmentBaseSize`、`SessionID`）。
- `internal/r2/types.go`, `hash.go`, `s3client.go`, `transfer.go`, `quota.go` & 测试: HTTP/1.1 多 TCP 连接池、`EffectiveUploadPartSize`、`ComputeSectionSHA256`、`UploadSection`、单 `.r2sync.part` 分段直写拼接 `DownloadObjectAndCleanup` 与多段全量请求预检 `PreFlightUploadSegments`。
- `internal/syncer/scanner.go`, `engine.go` & `engine_test.go`: 忽略 `.r2seg.` 临时名、`> SegmentSize` 多段顺序接力状态机、跨重启续传与整文件累计进度上报。
- `internal/updater/updater.go`, `apply.go` & `updater_test.go`: GitHub Releases 最新版查询、`checksums.txt` / `digest` SHA-256 校验下载、空闲态等待门禁、macOS `.app` zip 安全解压替换与 Windows `.exe` `.old` 重命名自替换及回滚。
- `internal/app/app.go` & `app_test.go`: 集成 `updater.Manager`、任务空闲联动 `NotifyIdle()`，暴露 `GetVersion`、`GetUpdateStatus`、`CheckForUpdate`、`ApplyUpdate` 及 `update:status` 事件。
- `frontend/src/`: `types.ts`、`bridge.ts`、`App.tsx`（顶栏版本号与动态更新胶囊）、`SettingsModal.tsx`（上传并发线程选择与版本自动更新卡片）、`TaskProgressCard.tsx` & `FileQueueList.tsx`（`分段 k/N` 与 `N 线程` 标签）及 `__tests__/App.test.tsx`。
- `scripts/build.sh`, `.github/workflows/release.yml` & `README.md`: `-ldflags` 版本注入、`build/release/` 标准资产与 `checksums.txt` 生成、Tag 触发 GitHub Actions 自动发版及文档更新。

---

### Task 1: Version Package, v1.1 Config Migration & Multi-Segment State Store

**Files:**
- Create: `internal/version/version.go`
- Create: `internal/version/version_test.go`
- Modify: `internal/config/config.go`
- Modify: `internal/config/config_test.go`
- Modify: `internal/state/store.go`
- Modify: `internal/state/store_test.go`

**Interfaces:**
- Produces:
  - `version.Version` (`var Version = "v1.1.0"`), `version.Commit`, `version.BuildTime`, `version.DefaultGitHubRepo` (`var DefaultGitHubRepo = "ElvisJENSEN/r2sync"`)
  - `version.DisplayVersion() string`
  - `version.CompareSemVer(a, b string) (int, error)`
  - `version.NormalizeGitHubRepo(raw string) string`
  - `config.DefaultUploadConcurrency = 8`, `config.MinUploadConcurrency = 1`, `config.MaxUploadConcurrency = 16`
  - `config.Config` extended with:
    - `UploadConcurrency int` `` `json:"uploadConcurrency"` ``
    - `AutoUpdate bool` `` `json:"autoUpdate"` ``
    - `GitHubRepo string` `` `json:"githubRepo"` ``
  - `config.DefaultConfig() Config`
  - `state.FileRecord` extended with:
    - `SegmentIndex int` `` `json:"segmentIndex,omitempty"` ``
    - `SegmentTotal int` `` `json:"segmentTotal,omitempty"` ``
    - `SegmentBaseSize int64` `` `json:"segmentBaseSize,omitempty"` ``
    - `SessionID string` `` `json:"sessionId,omitempty"` ``

- [ ] **Step 1: Write failing unit tests for `version`, `config` v1.1 migration, and `state` segment fields**

Create `internal/version/version_test.go` testing:
- `TestCompareSemVerAndNormalizeRepo`:
  - `CompareSemVer("v1.2.0", "v1.1.0") == 1`, `CompareSemVer("1.1.0", "v1.1.0") == 0`, `CompareSemVer("v1.1.0-rc.1", "v1.1.0") == -1`, `CompareSemVer("v1.10.0", "v1.2.0") == 1`, invalid string returns error.
  - `NormalizeGitHubRepo("") == "ElvisJENSEN/r2sync"`, `NormalizeGitHubRepo("https://github.com/ElvisJENSEN/r2sync.git/") == "ElvisJENSEN/r2sync"`, `NormalizeGitHubRepo("foo/bar") == "foo/bar"`, malformed `"https://example.com/a"` falls back to `"ElvisJENSEN/r2sync"`.

Extend `internal/config/config_test.go` with `TestConfigV1MigrationAndExplicitAutoUpdateFalse`:
- Unmarshaling a raw v1.0 JSON file lacking `uploadConcurrency`, `autoUpdate`, and `githubRepo` via `Load(path)` returns `UploadConcurrency == 8`, `AutoUpdate == true`, `GitHubRepo == "ElvisJENSEN/r2sync"`.
- `UploadConcurrency` values `0` or `-3` normalize to `8`; `1` stays `1`; `16` stays `16`; `32` clamps to `16`.
- Saving a config with `AutoUpdate: false, UploadConcurrency: 12, GitHubRepo: "https://github.com/ElvisJENSEN/r2sync"` and reloading via `Load(path)` preserves `AutoUpdate == false`, `UploadConcurrency == 12`, and `GitHubRepo == "ElvisJENSEN/r2sync"`.
- Update `expectedKeys` in `TestConfigNormalizeAndPersist` to include `"uploadConcurrency"`, `"autoUpdate"`, `"githubRepo"`.

Extend `internal/state/store_test.go` with `TestStoreMultiSegmentRecordPersistence`:
- Persisting `FileRecord` with `Status: StatusWaitingRemote, SegmentIndex: 2, SegmentTotal: 4, SegmentBaseSize: 8_000_000_000, SessionID: "abcd1234-25000000000-1700000000"` round-trips across `NewStore` reload and clears cleanly when updated to `StatusSynced` with zeroed segment fields.

- [ ] **Step 2: Run tests to verify they fail**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/version ./internal/config ./internal/state -v`
Expected: FAIL (missing `internal/version` package and missing struct fields)

- [ ] **Step 3: Implement `internal/version`, `internal/config`, and `internal/state` updates**

- In `internal/version/version.go`: define linkable `var` globals (`Version = "v1.1.0"`, `Commit = ""`, `BuildTime = ""`, `DefaultGitHubRepo = "ElvisJENSEN/r2sync"`), `DisplayVersion()`, pure-Go `CompareSemVer(a, b string) (int, error)`, and `NormalizeGitHubRepo(raw string) string`.
- In `internal/config/config.go`:
  - Add `DefaultConfig() Config` returning `(Config{AutoUpdate: true, UploadConcurrency: DefaultUploadConcurrency, GitHubRepo: version.DefaultGitHubRepo}).Normalized()`.
  - In `Normalized()`: normalize `UploadConcurrency` (`<= 0` -> `8`, `> 16` -> `16`) and `GitHubRepo` via `version.NormalizeGitHubRepo(c.GitHubRepo)`; leave `c.AutoUpdate` untouched so explicit `false` is preserved.
  - In `Load(path)`: return `DefaultConfig(), nil` on `os.ErrNotExist`; otherwise initialize `cfg := DefaultConfig()` before `json.Unmarshal(raw, &cfg)` and return `cfg.Normalized(), nil`.
- In `internal/state/store.go`: add `SegmentIndex`, `SegmentTotal`, `SegmentBaseSize`, and `SessionID` to `FileRecord`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/version ./internal/config ./internal/state -count=1 -race -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/version internal/config internal/state
git commit -m "feat(config): add version package, v1.1 config migration, and segment state fields"
```

---

### Task 2: R2 Multi-TCP Upload Concurrency, Adaptive Part Sizing, Section Upload/Assembly & Multi-Segment Quota Guard

**Files:**
- Modify: `internal/r2/types.go`
- Modify: `internal/r2/hash.go`
- Modify: `internal/r2/s3client.go`
- Modify: `internal/r2/transfer.go`
- Modify: `internal/r2/quota.go`
- Modify: `internal/r2/transfer_test.go`
- Modify: `internal/r2/quota_test.go`

**Interfaces:**
- Consumes: `config.Config`, `config.DefaultUploadConcurrency`
- Produces:
  - Constants in `r2`: `MinAdaptivePartSizeBytes int64 = 16 * 1024 * 1024`, `DefaultUploadConcurrency = 8`, `MinUploadConcurrency = 1`, `MaxUploadConcurrency = 16`, `DefaultRelaySegmentBytes int64 = 8_000_000_000`
  - `r2.ObjectMeta` extended with `SegmentID string`, `SegmentIndex int`, `SegmentTotal int`, `SegmentOffset int64`, `TotalSize int64`, `TotalSHA256 string`
  - `r2.SegmentUploadSpec` & `r2.DownloadResult`
  - `r2.FormatSegmentRelPath(relPath string, segIndex, segTotal int) string` (`<relPath>.r2seg.<06d>_of_<06d>`)
  - `r2.ParseSegmentRelPath(rawRel string) (logicalRel string, segIndex int, segTotal int, ok bool)`
  - `r2.EffectiveUploadPartSize(payloadSize, basePartSize int64, concurrency int) int64`
  - `r2.ComputeSectionSHA256(ctx context.Context, path string, offset, length int64, onProgress func(done, total int64)) (string, error)`
  - `r2.NewTransferManagerWithConcurrency(raw RawS3API, partSize int64, concurrency int, onOps OpsCounterFunc) *TransferManager`
  - `(m *TransferManager) Concurrency() int`
  - `(m *TransferManager) UploadSection(ctx context.Context, localPath, key string, spec SegmentUploadSpec, onProgress func(ProgressEvent)) error`
  - `(m *TransferManager) DownloadObjectAndCleanup(ctx context.Context, obj ObjectMeta, syncRoot string, onProgress func(ProgressEvent)) (DownloadResult, error)`
  - `(g *QuotaGuard) PreFlightUploadSegments(ctx context.Context, cfg config.Config, currentSegSize int64, remainingSegSizes []int64) (QuotaSnapshot, error)`

- [ ] **Step 1: Write failing tests for HTTP/1.1 multi-TCP transport, adaptive part size, concurrent section upload, direct-to-part segment concatenation, and multi-segment pre-flight quota checks**

Extend `internal/r2/transfer_test.go` (updating `fakeRawS3.HeadObject` and `ListObjects` to parse segment key/metadata identically to `S3Client`) with:
- `TestNewR2HTTPTransportDisablesHTTP2AndScalesPool`: verifies `newR2HTTPTransport(12)` sets `ForceAttemptHTTP2 == false`, `TLSNextProto != nil && len(TLSNextProto) == 0`, and `MaxConnsPerHost >= 24`, `MaxIdleConnsPerHost >= 24`.
- `TestEffectiveUploadPartSize`:
  - Custom test `basePartSize = 1024` returns `1024` unchanged.
  - At `basePartSize = PartSizeBytes` (`64 MiB`): `500_000_000` B with `concurrency = 16` steps down to `30 MiB ~ 32 MiB` (`>= 16 MiB`, producing `16` parts so all 16 workers run); `8_000_000_000` B with `concurrency = 16` stays `64 MiB`; `10_000_000` B (`< 16 MiB`) stays `64 MiB` (single `PutSingle`).
- `TestUploadConcurrencyScaling`: uses `NewTransferManagerWithConcurrency(fake, 1024, 8, nil)` on a `16 * 1024` B file with a barrier/atomic in-flight counter in `uploadPartHook` proving up to `8` `UploadPart` calls execute concurrently.
- `TestSegmentedUploadAndDirectToPartAssembly`: creates a single `3200` B source file, splits logically into 3 segments (`1200`, `1200`, `800` B, zero local slice files created), uploads and downloads/cleans up segment 1 -> segment 2 -> segment 3 sequentially via `UploadSection` and `DownloadObjectAndCleanup`:
  - After segments 1 and 2: `res.Finalized == false`, R2 segment object is deleted (`0` bytes in R2), `<dst>.r2sync.part` size equals `1200` then `2400`, final `<dst>` does not exist yet.
  - After segment 3: `res.Finalized == true`, `<dst>` exists with exact `3200` B content, matching whole-file SHA-256 and `OrigMtime`, `.r2sync.part` and `.r2sync.part.meta` are removed, and R2 bucket is empty.
- `TestDownloadSegmentRollbackAndIdempotentCleanup`:
  - Corrupts segment 2 bytes on R2: verifies `DownloadObjectAndCleanup` fails checksum, truncates `.r2sync.part` back to segment 1's `1200` B (preserving segment 1 intact!), and does **not** delete segment 2 on R2.
  - Simulates crash right before `DeleteObject` on segment 1 (`.r2sync.part` has valid `1200` B and `.meta` has `CompletedSegments: 1`, while segment 1 still exists on R2): re-running `DownloadObjectAndCleanup` on segment 1 verifies existing bytes without re-downloading ranges and deletes segment 1 from R2.

Extend `internal/r2/quota_test.go` with:
- `TestPreFlightUploadSegmentsBlocksWhenRemainingTotalOpsExceed95Percent`:
  - Simulates a 3-segment `20.00 GB` file (`[8 GB, 8 GB, 4 GB]`): verifies storage delta checks `8.00 GB <= 9.50 GB` (passes storage!), while Class A delta sums all 3 segments (`~320+` ops); when `UsedClassAOps = SafeClassALimitOps - 200` (where segment 1 alone would fit in 200 ops, but all 3 segments exceed 200 ops), `PreFlightUploadSegments` rejects upfront at segment 1 with `*QuotaExceededError`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/r2 -v`
Expected: FAIL

- [ ] **Step 3: Implement `internal/r2` concurrency, section streaming, direct-to-part assembly, and multi-segment pre-flight**

- In `internal/r2/types.go`: add constants, `ObjectMeta` segment fields, `SegmentUploadSpec`, `DownloadResult`, `FormatSegmentRelPath`, `ParseSegmentRelPath`, and `EffectiveUploadPartSize`.
- In `internal/r2/hash.go`: add `ComputeSectionSHA256` using `io.NewSectionReader` and the shared `1 MiB` streaming buffer.
- In `internal/r2/s3client.go`: implement `newR2HTTPTransport(cfg.UploadConcurrency)` and wire it into `newS3ClientWithEndpoint` when `httpClient == nil`; update `HeadObject` and `ListObjects` to populate logical `RelPath` and segment metadata (`seg-id`, `seg-index`, `seg-total`, `seg-offset`, `total-size`, `total-sha256`).
- In `internal/r2/transfer.go`:
  - Add `concurrency` field to `TransferManager` (`NewTransferManagerWithConcurrency`), using `EffectiveUploadPartSize(payloadSize, m.partSize, m.concurrency)` and `m.concurrency` workers in the shared section/file upload implementation (`UploadFile` and `UploadSection`).
  - Implement `DownloadObjectAndCleanup` supporting both single objects and segmented assembly into `<dst>.r2sync.part` at `obj.SegmentOffset` with extended `partMeta` (`Mode`, `SessionID`, `TotalSHA256`, `TotalSize`, `OrigMtime`, `SegmentTotal`, `CompletedSegments`, `CurrentSegIndex`, `CurrentSegOffset`, `CurrentSegSize`, `CurrentSegSHA256`), closing file handles before hash verification, truncation, or `os.Rename`. Keep `DownloadAndCleanup` delegating to `DownloadObjectAndCleanup`.
- In `internal/r2/quota.go`:
  - Normalize `RelayPendingObjects` in `inspectQuota` via `ParseSegmentRelPath` so logical `RelPath` and `SegmentIndex`/`SegmentTotal` are always populated.
  - Implement `PreFlightUploadSegments(ctx, cfg, currentSegSize, remainingSegSizes)` using `EffectiveUploadPartSize(s, g.partSize, norm.UploadConcurrency)` for each remaining segment `s` (adding `2` Class A and `1` Class B per subsequent segment pre-flight check when `len(remainingSegSizes) > 1`), and have `PreFlightUpload(ctx, cfg, fileSize)` delegate to `PreFlightUploadSegments(ctx, cfg, fileSize, []int64{fileSize})`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/r2 -count=1 -race -v`
Expected: PASS (all existing v1.0 and new v1.1 R2 tests pass)

- [ ] **Step 5: Commit**

```bash
git add internal/r2
git commit -m "feat(r2): add multi-TCP upload concurrency, adaptive parts, and segmented relay assembly"
```

---

### Task 3: Syncer Engine Multi-Segment Sequential Relay, Crash Recovery & Segmented Progress

**Files:**
- Modify: `internal/syncer/scanner.go`
- Modify: `internal/syncer/engine.go`
- Modify: `internal/syncer/engine_test.go`

**Interfaces:**
- Consumes: `config.Config`, `state.FileRecord` segment fields, `r2.NewTransferManagerWithConcurrency`, `r2.UploadSection`, `r2.DownloadObjectAndCleanup`, `r2.PreFlightUploadSegments`, `r2.FormatSegmentRelPath`, `r2.ParseSegmentRelPath`, `r2.ComputeSectionSHA256`
- Produces:
  - `syncer.EngineOptions` extended with `SegmentSize int64` (default `r2.DefaultRelaySegmentBytes` = `8_000_000_000`)
  - `syncer.TaskProgress` extended with:
    - `SegmentIndex int` `` `json:"segmentIndex"` ``
    - `SegmentTotal int` `` `json:"segmentTotal"` ``
    - `UploadThreads int` `` `json:"uploadThreads"` ``

- [ ] **Step 1: Write failing end-to-end engine tests for >SegmentSize multi-segment relay, crash resume, and mid-transfer source modification protection**

Extend `internal/syncer/engine_test.go` with:
- `TestEngineOversizedFileMultiSegmentEndToEndRelay`:
  - Configures uploader Engine and downloader Engine sharing `fakeRawS3` with `PartSize: 1024` and `SegmentSize: 2500` on a `6000` B file (`3` segments: `2500`, `2500`, `1000` B) and `UploadConcurrency: 6`.
  - Asserts that at every instant during the transfer, total bytes stored in `fakeRawS3` never exceed `2500` B (+ small ledger JSON), downloader automatically pulls and deletes segment 1 -> uploader sends segment 2 -> downloader pulls and deletes segment 2 -> uploader sends segment 3 -> downloader pulls, verifies whole-file SHA-256, writes final `6000` B file, deletes segment 3, records **1** final `DownloadRecord` (`Size == 6000`), and uploader transitions to `StatusSynced`.
  - Verifies emitted `TaskProgress` snapshots carry `SegmentIndex` (`1..3`), `SegmentTotal == 3`, `UploadThreads == 6`, and cumulative `BytesTotal == 6000`.
- `TestEngineMultiSegmentResumeAndSourceModifiedGuard`:
  - Part A (crash resume): stops uploader Engine while segment `1/3` is in `StatusWaitingRemote`; downloader finishes & deletes segment `1/3` while uploader is offline; restarting a new uploader Engine on the same `state.Store` detects segment `1/3` is gone from R2 and automatically uploads segment `2/3` and `3/3` without re-uploading segment `1/3` and without prematurely marking `synced` after segment 1.
  - Part B (source modified mid-relay): modifies the local source file before segment `2/3` starts; asserts uploader transitions to `PhaseError` and refuses to upload mismatched segment `2/3`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/syncer -v`
Expected: FAIL

- [ ] **Step 3: Implement multi-segment sequential relay & resume in `internal/syncer`**

- In `internal/syncer/scanner.go`: update `IsIgnoredFileName` so any file matching `r2.ParseSegmentRelPath` (`.r2seg.NNNNNN_of_MMMMMM`) is ignored locally.
- In `internal/syncer/engine.go`:
  - Default `opts.SegmentSize` to `r2.DefaultRelaySegmentBytes` (`8_000_000_000`) in `normalizeOptions`.
  - Include `cfg.UploadConcurrency` in `rawCacheKey(cfg)` and pass `norm.UploadConcurrency` to `r2.NewTransferManagerWithConcurrency` in `buildClients`.
  - Extract a unified `relayMultiSegmentFile(ctx, taskID, cfg, tm, qg, relPath, startSegIdx, resumedRec)` helper used both for fresh `fileSize > segmentSize` uploads (`startSegIdx = 1`) and when step `(a)` in `runUploadWorker` finishes `waitUntilRemoteDeleted` on a `StatusWaitingRemote` record where `wrec.SegmentTotal > 1 && wrec.SegmentIndex < wrec.SegmentTotal` (`startSegIdx = wrec.SegmentIndex + 1`).
  - Also guard step `(b)` pending-drain recovery: only mark a `StatusWaitingRemote` store record `StatusSynced` after draining an R2 object if `rec.SegmentTotal <= 1 || rec.SegmentIndex >= rec.SegmentTotal`.
  - In `executeDownloadCheck`: switch to `tm.DownloadObjectAndCleanup`, report whole-file cumulative `BytesDone = obj.SegmentOffset + ev.BytesDone` / `BytesTotal = obj.TotalSize` and `SegmentIndex` / `SegmentTotal` when `obj.SegmentTotal >= 2`, and record `store.AddDownloadHistory` only when `res.Finalized == true`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/syncer -count=1 -race -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/syncer
git commit -m "feat(syncer): add oversized file multi-segment sequential relay and crash recovery"
```

---

### Task 4: GitHub Releases Auto-Updater, Idle-Wait Self-Replacement & Wails App Bindings

**Files:**
- Create: `internal/updater/updater.go`
- Create: `internal/updater/apply.go`
- Create: `internal/updater/updater_test.go`
- Modify: `internal/app/app.go`
- Modify: `internal/app/app_test.go`

**Interfaces:**
- Consumes: `version.DisplayVersion`, `version.CompareSemVer`, `version.NormalizeGitHubRepo`, `config.Config`, `syncer.Engine`
- Produces:
  - `updater.UpdateState` (`"idle"`, `"checking"`, `"up_to_date"`, `"available"`, `"downloading"`, `"waiting_idle"`, `"applying"`, `"manual_required"`, `"error"`)
  - `updater.UpdateStatus` (`State`, `CurrentVersion`, `LatestVersion`, `ReleaseURL`, `ReleaseNotes`, `AssetName`, `DownloadedBytes`, `TotalBytes`, `Message`, `CheckedAt`)
  - `updater.ManagerOptions` & `updater.NewManager(cfg config.Config, opts ManagerOptions) *Manager`
  - `(m *Manager) Start()`, `(m *Manager) Close()`, `(m *Manager) UpdateConfig(cfg config.Config)`, `(m *Manager) Status() UpdateStatus`, `(m *Manager) CheckNow(ctx context.Context) (UpdateStatus, error)`, `(m *Manager) DownloadAndApply(ctx context.Context) (UpdateStatus, error)`, `(m *Manager) NotifyIdle()`
  - `app.EventUpdateStatus = "update:status"`
  - Wails-bound `App` methods:
    - `(a *App) GetVersion() string`
    - `(a *App) GetUpdateStatus() updater.UpdateStatus`
    - `(a *App) CheckForUpdate() (updater.UpdateStatus, error)`
    - `(a *App) ApplyUpdate() (updater.UpdateStatus, error)`

- [ ] **Step 1: Write failing tests for GitHub Release detection, SHA-256 verification, idle-wait gating, macOS `.app` zip & Win10 `.exe` atomic swap + rollback, and `App` bindings**

Create `internal/updater/updater_test.go` using `httptest.NewServer` (no external network calls) testing:
- `TestUpdaterDetectsNewerReleaseAndSkipsSameOrPrerelease`: verifies `v1.1.0` -> `v1.2.0` detected for `darwin/arm64` (`r2sync-darwin-arm64.zip`) and `windows/amd64` (`r2sync-windows-amd64.exe`), while `v1.1.0` or `prerelease: true` reports `StateUpToDate`.
- `TestUpdaterChecksumGuardIdleGateAndRollback`:
  1. Release without `checksums.txt` and without `digest` (or tampered asset bytes) transitions to `StateError` and leaves local binary untouched.
  2. When `IsBusy()` returns `true` and `AutoUpdate == true`, background check downloads & verifies the asset and parks in `StateWaitingIdle` without calling `OnRestart`; once `IsBusy()` becomes `false` and `NotifyIdle()` is called, it swaps the binary/bundle and invokes `OnRestart` with the updated target path.
  3. Tests macOS `.app` zip extraction (`r2sync.app/Contents/MacOS/r2sync` mode `0755`, Zip-Slip `../evil` entry rejected!) + `.old` swap, Windows `.exe` -> `.exe.old` rename swap + `CleanupStaleBackups`, and simulated write failure rollback restoring `.old` back to the original path.
  4. Read-only parent directory transitions to `StateManualRequired` cleanly without deleting the running app.

Extend `internal/app/app_test.go` with `TestAppVersionAndUpdateBindings`:
- Verifies `GetVersion()` returns `"v1.1.0"`, `CheckForUpdate()` / `ApplyUpdate()` emit `EventUpdateStatus` against an injected `httptest.Server`, and finishing an active `App` sync task automatically unblocks a `waiting_idle` update via `NotifyIdle()`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/updater ./internal/app -v`
Expected: FAIL

- [ ] **Step 3: Implement `internal/updater` and wire into `internal/app`**

- In `internal/updater/updater.go`:
  - Query `GET <apiBaseURL>/repos/<owner>/<repo>/releases/latest` (default `https://api.github.com`, 15s response header timeout, `User-Agent: r2sync/<version>`).
  - Match platform asset (`r2sync-<goos>-<goarch>.zip` on darwin; `r2sync-windows-<goarch>.exe` or `.zip` on windows), resolve expected SHA-256 from `checksums.txt` asset (or `asset.Digest` `"sha256:<hex>"`), stream-download to `<cacheDir>/updates/<tag>/<assetName>`, verify SHA-256, and coordinate `waiting_idle` -> `applying` mutex state machine.
  - Background loop: when `AutoUpdate == true`, run initial check after `InitialDelay` (default `5 * time.Second`) and every `CheckInterval` (default `6 * time.Hour`).
- In `internal/updater/apply.go`:
  - Implement `CleanupStaleBackups`, Zip-Slip-safe `extractMacAppBundleFromZip` (preserving `0755` permissions), writable-parent check (`StateManualRequired` on read-only directories / `/Volumes/`), atomic `.old` rename swap + rollback on error for both macOS `.app` bundles and Windows `.exe` executables, and default platform relauncher (`open -n <appPath>` via detached background `sh -c 'sleep 1; open -n "$1"'` on macOS; detached `exec.Command(exePath)` on Windows) followed by graceful quit callback.
- In `internal/app/app.go`:
  - Add `UpdaterOptions *updater.ManagerOptions` and `EnableBackgroundUpdater bool` to `app.Options` (`NewApp()` sets `EnableBackgroundUpdater: true`; `NewHeadlessApp` leaves it `false` unless `UpdaterOptions` is provided).
  - Wire `OnProgress` idle transition (`!p.Active`) to `a.updater.NotifyIdle()`, forward `SaveConfig` to `a.updater.UpdateConfig(updated)`, stop updater in `Shutdown`, and bind `GetVersion`, `GetUpdateStatus`, `CheckForUpdate`, `ApplyUpdate`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `GOMODCACHE=/tmp/gomodcache GOCACHE=/tmp/go-build go test ./internal/updater ./internal/app -count=1 -race -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/updater internal/app
git commit -m "feat(updater): add GitHub Releases auto-updater with SHA-256 verification and idle gate"
```

---

### Task 5: Frontend Version Display, Upload Concurrency Setting, Segmented Progress & Auto-Update UI

**Files:**
- Modify: `frontend/src/types.ts`
- Modify: `frontend/src/bridge.ts`
- Modify: `frontend/src/App.tsx`
- Modify: `frontend/src/components/SettingsModal.tsx`
- Modify: `frontend/src/components/TaskProgressCard.tsx`
- Modify: `frontend/src/components/FileQueueList.tsx`
- Modify: `frontend/src/__tests__/App.test.tsx`

**Interfaces:**
- Consumes: Wails `App` methods (`GetVersion`, `GetUpdateStatus`, `CheckForUpdate`, `ApplyUpdate`, `GetConfig`, `SaveConfig`) and events (`task:progress`, `update:status`, `config:updated`)
- Produces:
  - Updated TypeScript `Config`, `TaskProgress`, `ObjectMeta`, `UpdateState`, `UpdateStatus`, `AppBridge`
  - Top header version & live update status pill in `App.tsx`
  - Upload concurrency (`1 ~ 16`, default `8`) & GitHub Releases auto-update controls in `SettingsModal.tsx`
  - `分段 k/N` and `N 线程` progress pills in `TaskProgressCard.tsx` and segmented pending badge in `FileQueueList.tsx`

- [ ] **Step 1: Write failing Vitest component tests for version badge, concurrency setting, segmented progress pills, and auto-update UI**

Extend `frontend/src/__tests__/App.test.tsx` with:
- `renders current version badge and updates uploadConcurrency and autoUpdate settings`: verifies `v1.1.0` renders in the main header and inside Settings; changing upload concurrency to `12` threads and toggling auto-update calls `bridge.saveConfig` with `uploadConcurrency: 12`.
- `displays multi-segment badge and upload thread count on TaskProgressCard`: emits `task:progress` with `phase: 'uploading', segmentIndex: 2, segmentTotal: 3, uploadThreads: 12, bytesDone: 10_000_000_000, bytesTotal: 20_000_000_000` and asserts `分段 2/3`, `12 线程`, and `50%` whole-file progress render clearly.
- `handles GitHub release update status pills and manual update check/apply in Settings`: emits `update:status` (`available` and `waiting_idle`) verifying the top-bar update pill and Settings manual `立即检查更新` / `立即更新` actions invoke `bridge.checkForUpdate()` and `bridge.applyUpdate()`.

- [ ] **Step 2: Run frontend tests to verify they fail**

Run: `pnpm --dir frontend test --run`
Expected: FAIL

- [ ] **Step 3: Implement frontend types, Wails bridge bindings, and UI components**

- Update `frontend/src/types.ts` and `frontend/src/bridge.ts` (`DEFAULT_CONFIG` with `uploadConcurrency: 8`, `autoUpdate: true`, `githubRepo: 'ElvisJENSEN/r2sync'`; `DEFAULT_PROGRESS` with `segmentIndex: 0`, `segmentTotal: 0`, `uploadThreads: 0`; `DEFAULT_UPDATE_STATUS`; `getVersion`, `getUpdateStatus`, `checkForUpdate`, `applyUpdate`).
- Update `frontend/src/App.tsx`: fetch `getVersion()` and `getUpdateStatus()` on bootstrap, subscribe to `'update:status'`, and render the compact version pill (`v1.1.0`) + clickable update indicator pill in the top header without breaking the `500 × 640` compact layout.
- Update `frontend/src/components/SettingsModal.tsx`: add **单文件上传并发线程数** (`1 ~ 16` 线程选择，标注默认 `8 线程（推荐）`) and **版本与自动更新** section (showing current version, `GitHub 仓库` input defaulting to `ElvisJENSEN/r2sync`, `自动检测并自动更新` switch, `立即检查更新` button, and live update progress/apply action).
- Update `frontend/src/components/TaskProgressCard.tsx` and `frontend/src/components/FileQueueList.tsx`: show `分段 ${segmentIndex}/${segmentTotal}` badge when `segmentTotal >= 2` and `${uploadThreads} 线程` badge when uploading.

- [ ] **Step 4: Run frontend tests and production Vite build to verify they pass**

Run: `pnpm --dir frontend test --run && pnpm --dir frontend build`
Expected: PASS (all Vitest tests pass and TypeScript + Vite production bundle compiles cleanly)

- [ ] **Step 5: Commit**

```bash
git add frontend
git commit -m "feat(ui): add version badge, upload concurrency control, segmented progress, and updater UI"
```

---

### Task 6: Versioned Release Packaging (`checksums.txt`), GitHub Actions Workflow & Documentation

**Files:**
- Modify: `scripts/build.sh`
- Create: `.github/workflows/release.yml`
- Modify: `README.md`

**Interfaces:**
- Consumes: `syncfiles/internal/version.Version` (`-ldflags`), `updater` asset naming convention (`r2sync-darwin-arm64.zip`, `r2sync-darwin-amd64.zip`, `r2sync-windows-amd64.exe`, `checksums.txt`)
- Produces:
  - `build/bin/r2sync.app` & `build/bin/r2sync.exe` (injected with `APP_VERSION`)
  - `build/release/r2sync-darwin-arm64.zip`, `build/release/r2sync-windows-amd64.exe`, `build/release/checksums.txt`
  - `.github/workflows/release.yml` automated tag release workflow for `ElvisJENSEN/r2sync`

- [ ] **Step 1: Update `scripts/build.sh` to inject version `-ldflags` and produce standardized `build/release/` assets + `checksums.txt`**

Update `scripts/build.sh`:
- Resolve `APP_VERSION="${VERSION:-$(git describe --tags --exact-match 2>/dev/null || echo v1.1.0)}"` and pass `-ldflags "-X syncfiles/internal/version.Version=${APP_VERSION}"` to both `wails build` invocations.
- Assemble `build/release/`:
  - Package `build/bin/r2sync.app` into `build/release/r2sync-darwin-arm64.zip` (using `ditto -c -k --sequesterRsrc --keepParent` on macOS or `zip -ry` fallback so `r2sync.app/Contents/MacOS/r2sync` sits at the zip root with `0755` mode preserved).
  - Copy `build/bin/r2sync.exe` to `build/release/r2sync-windows-amd64.exe`.
  - Generate `build/release/checksums.txt` in `build/release/` using `shasum -a 256` / `sha256sum` over `r2sync-*.zip` and `r2sync-*.exe`, and verify checksums immediately.

- [ ] **Step 2: Create `.github/workflows/release.yml` and update `README.md`**

- Create `.github/workflows/release.yml`: triggered on `push.tags: ['v*']` and `workflow_dispatch`; runs on `macos-latest`, sets up Go `1.25` and Node `22` + `pnpm`, installs Wails `v2.11.0`, runs `pnpm --dir frontend test --run` and `go test -count=1 -race ./...`, builds `darwin/arm64` (`.zip`), `darwin/amd64` (`.zip`), and `windows/amd64` (`.exe`) with `-ldflags "-X syncfiles/internal/version.Version=${GITHUB_REF_NAME}"`, generates `checksums.txt`, and publishes to GitHub Releases via `softprops/action-gh-release@v2` (`permissions: contents: write`).
- Update `README.md` to document:
  - 超 9.50 GB 大文件自动 8.00 GB 分段接力与下载端单文件直写拼接机制；
  - 单文件上传并发线程数设置（`1 ~ 16` 线程，独立 TCP 连接池）；
  - 版本显示与 `ElvisJENSEN/r2sync` GitHub Releases 自动更新及 `git tag v1.x.x && git push origin v1.x.x` 自动发版流程。

- [ ] **Step 3: Run full end-to-end build & release artifact verification**

Run: `bash scripts/build.sh && unzip -l build/release/r2sync-darwin-arm64.zip | head -n 15 && cat build/release/checksums.txt`
Expected:
- Vitest passes, Vite build passes, `go test -count=1 -race ./...` passes across all packages (`config`, `state`, `version`, `r2`, `syncer`, `updater`, `app`).
- `build/bin/r2sync.app/Contents/MacOS/r2sync` (`Mach-O 64-bit executable arm64`) and `build/bin/r2sync.exe` (`PE32+ executable (GUI) x86-64`) exist.
- `build/release/r2sync-darwin-arm64.zip`, `build/release/r2sync-windows-amd64.exe`, and `build/release/checksums.txt` exist with valid 64-char SHA-256 digests and `r2sync.app/Contents/MacOS/r2sync` inside the zip.

- [ ] **Step 4: Commit**

```bash
git add scripts/build.sh .github/workflows/release.yml README.md
git commit -m "chore(release): add versioned release packaging, checksums, and GitHub Actions workflow"
```
