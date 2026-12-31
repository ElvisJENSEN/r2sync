# Cloudflare R2 跨国文件中转同步工具 v1.1 优化设计文档

日期：2026-12-31  
基线设计：`docs/superpowers/specs/2026-12-28-r2-file-sync-design.md`

---

## 1. 背景与目标（Intent & Why）

在 v1.0 实测跨国大文件中转同步后，暴露出四项核心体验与能力瓶颈：
1. **单文件超 9.50 GB 无法同步**：v1.0 为严守 Cloudflare R2 每月 `10.00 GB`（十进制）免费存储上限，将 `9.50 GB`（`9,500,000,000` B）设为单对象硬拦截红线，导致超过 `9.50 GB` 的超大文件（如 `10 GB ~ 50 GB+` 备份包或视频素材）被直接拒绝。
2. **单文件跨国上传带宽未跑满**：v1.0 硬编码单文件仅 `3` 个分片并发，且复用默认单条 HTTP/2 TCP 连接，在高延迟、偶发丢包的国际链路上容易受单连接拥塞窗口拖累，用户无法根据本地上行带宽调整并发线程数。
3. **缺少直观版本号标识**：双端（macOS 与 Windows 10）部署在异地机器上时，界面无法一眼确认当前运行版本。
4. **异地升级维护成本高**：每次优化发版后需要人工去异地电脑替换程序，亟需基于 `https://github.com/ElvisJENSEN/r2sync` 的 GitHub Releases 自动版本检测与无人值守自动更新能力。

本次 v1.1 设计旨在**绝不突破 Cloudflare R2 永久免费额度（9.50 GB 存储 / 95 万次 A 类 / 950 万次 B 类硬红线不变）**的前提下，一次性解决上述四项问题。

---

## 2. 目标、非目标与反目标

### 目标（Goals）
1. **超 9.50 GB 大文件流式分段接力与原位拼接**：大文件自动按固定段上限（`8.00 GB`）流式切片接力——上传第 1 段 → 下载端接收校验并写入本地临时文件 → 立即删除 R2 上的第 1 段释放空间 → 上传端确认 R2 删除后再传第 2 段 → 全部段收齐后校验整文件 SHA-256 并原子重命名落盘。全程 R2 桶内占用始终 `<= 8.00 GB`，本地零双倍磁盘拷贝。
2. **可配置单文件并发上传线程数（1 ~ 16）**：在设置界面增加「单文件上传并发线程数」（默认 `8` 线程），底层采用独立 HTTP/1.1 TCP 连接池与自适应分片大小（`16 MiB ~ 64 MiB`），跑满跨国上传带宽，且免费额度预检与实际分片请求数 100% 精确对齐。
3. **全界面版本号展示**：主窗口顶栏与设置弹窗清晰展示当前版本号（如 `v1.1.0`）。
4. **GitHub Releases 自动检测与空闲态自动自更新**：默认绑定公开仓库 `ElvisJENSEN/r2sync`（支持在设置中查看/修改仓库路径、开关自动更新、手动立即检查）；发现新版本后后台自动下载对应平台安装包并校验 SHA-256，在当前同步任务空闲时自动替换本地 macOS `.app` 或 Windows 10 `.exe` 并重启生效；附带 GitHub Actions 自动构建发版工作流。

### 非目标（Non-Goals）
- **不做多文件并行上传，也不做同一文件的多段同时驻留 R2**：任何时刻 R2 中最多只驻留 **1 个文件的 1 个分段（`<= 8.00 GB`）**，严防多段叠加突破 `9.50 GB` 免费存储红线。
- **不支持私有 GitHub 仓库鉴权更新**：`https://github.com/ElvisJENSEN/r2sync` 为公开 Releases 分发，不引入 GitHub PAT 密钥管理复杂度。
- **不引入外部第三方安装器框架（如 Squirrel / Sparkle / MSI）**：保持纯 Go 单二进制 / `.app` 轻量自替换架构，零 CGO 依赖。

### 反目标（Anti-Goals — 即使功能跑通也算失败的情况）
- **双倍本地磁盘峰值占用**：上传端绝不能先在本地磁盘切出 `8 GB × N` 的临时切片文件；下载端绝不能先存多个分段文件再复制合并出一份完整文件（传 30 GB 文件在下载端最多只能占 30 GB 磁盘空间）。
- **半途耗尽月度请求额度**：超大文件不能只按第 1 段估算请求数就开始传、传到第 3 段才因月度 A/B 类请求触及 95% 红线而卡死；必须在第 1 段启动前预检**所有剩余分段的总 A/B 类请求消耗**。
- **自更新打断正在进行的同步传输**：后台下载完新版本后，若当前正在上传、等待异地接收或下载文件，绝不能强行杀进程重启导致已传分片作废。
- **未经哈希校验执行自更新覆盖**：若 GitHub Release 缺少校验摘要或下载包 SHA-256 不匹配，绝不能覆盖本地可执行文件。

---

## 3. 核心约束（Constraints）

1. **Cloudflare R2 95% 免费额度红线严格不变**（十进制字节）：
   - 标准存储硬上限：`SafeStorageLimitBytes = 9,500,000,000` B（`9.50 GB`）
   - 月度 A 类请求硬上限：`SafeClassALimitOps = 950,000` 次
   - 月度 B 类请求硬上限：`SafeClassBLimitOps = 9,500,000` 次
   - 强制 `StorageClass = STANDARD`
2. **向后兼容 v1.0 配置与状态文件**：
   - 升级自 v1.0 的 `config.json` 缺少新字段时，必须平滑填充安全默认值：`uploadConcurrency = 8`、`autoUpdate = true`、`githubRepo = "ElvisJENSEN/r2sync"`。
   - `<= 8.00 GB` 的常规文件完全沿用 v1.0 单对象 Key（`<prefix>files/<relPath>`）与元数据结构。
3. **双平台交叉编译约束**：所有新增代码必须在 macOS（`darwin/arm64`）上通过纯 Go 原生编译出 macOS `.app` 与 Windows 10 `windows/amd64` GUI `.exe`（无 CGO）。

---

## 4. 方案对比与选型（Approaches）

在架构评审中对比了以下两种实现方案：

### 方案一：流式原位分段接力 + 单临时文件直写拼接 + 任务空闲态原子自更新【已选定】
- **做法**：
  - 上传端对 `> 8.00 GB` 文件通过 `io.NewSectionReader` 按段偏移（`0..8GB`, `8GB..16GB`...）原位流式读取并通过多连接并发分片上传；每段传完后轮询等待下载端删除该段 R2 对象，再传下一段。
  - 下载端直接将每段按其全局字节偏移写入同一个 `<目标文件>.r2sync.part` 临时文件，在 `.r2sync.part.meta` 中记录已完成段序号与会话 ID；每段写完立即校验该段 SHA-256 并从 R2 删除该段对象；最后一段完成后校验整文件 SHA-256 并直接 `os.Rename` 为目标文件。
  - 自更新服务后台拉取 GitHub Release 资产并校验 `checksums.txt`，若同步引擎正忙则标记为「待空闲应用」，一旦当前同步队列完成进入空闲态，自动执行跨平台二进制替换并拉起新版进程。
- **优势**：上传端 0 额外磁盘占用，下载端 0 双倍合并磁盘占用，断网/重启可从已完成段的下一段无缝续传，自动更新绝不浪费在途传输额度。
- **取舍**：需扩展本地 `state.FileRecord` 与下载端 `.r2sync.part.meta` 以持久化分段会话进度。

### 方案二：落盘独立分段临时文件再复制合并 + 下载完新版立即重启
- **做法**：下载端把每段存为 `.001`、`.002` 独立文件，收齐后再顺序读取合并写出最终文件；更新包下载完立即中断任务重启。
- **放弃原因**：合并 20 GB 文件峰值需 40 GB 磁盘且多花一遍全盘 I/O；强制立即重启会打断大文件传输并浪费 R2 请求额度。

**用户已确认选定方案一**，并指定 GitHub 仓库为 `https://github.com/ElvisJENSEN/r2sync`。

---

## 5. 详细系统设计

### 5.1 单文件可配置并发上传线程与多连接带宽优化

1. **配置项扩展（`config.Config`）**：
   - 新增 `UploadConcurrency int`（`json:"uploadConcurrency"`）：允许范围 `1 ~ 16`，默认值为 **`8`**。
   - 归一化规则（`Normalized()`）：当 `UploadConcurrency <= 0`（含 v1.0 旧配置文件未设置该字段时）设为 `8`；当 `> 16` 时钳制为 `16`。
2. **独立 HTTP/1.1 TCP 连接池（避免单条 HTTP/2 连接丢包全局降速）**：
   - 在 `r2.NewS3Client(cfg)` 构建默认 HTTP 客户端时，克隆 `http.DefaultTransport` 并显式禁用 HTTP/2 多路复用：
     - `ForceAttemptHTTP2 = false`
     - `TLSNextProto = make(map[string]func(string, *tls.Conn) http.RoundTripper)`（非 nil 空表，禁用 TLS ALPN `h2` 协商）
     - `MaxConnsPerHost = max(32, cfg.UploadConcurrency * 2)`
     - `MaxIdleConnsPerHost = max(16, cfg.UploadConcurrency * 2)`
     - `MaxIdleConns = max(32, cfg.UploadConcurrency * 2)`
   - `syncer.Engine` 的 `rawCacheKey(cfg)` 纳入 `UploadConcurrency`，修改并发线程数保存后自动重建连接池，无需重启软件（修改并发线程数不中断当前在途任务，对下一个上传分段/文件立即生效）。
3. **自适应分片大小算法（`r2.EffectiveUploadPartSize`）**：
   - 基准分片大小：`basePartSize = 64 MiB`（`67,108,864` B）；自适应下限：`minAdaptivePartSize = 16 MiB`（`16,777,216` B，远高于 S3/R2 的 `5 MiB` 最小分片限制）。
   - 对于单次上传载荷字节数 `payloadSize`（单对象整文件大小或单个分段大小）与并发数 `concurrency`（`1..16`）：
     - 若 `EngineOptions.PartSize` 被测试显式覆盖为非默认值（`!= 64 MiB`），直接使用该测试指定的 `PartSize`，保证现有小分片单元测试确定性。
     - 生产默认（`basePartSize == 64 MiB`）下：
       - 若 `concurrency <= 1` 或 `payloadSize <= 16 MiB`：保持 `64 MiB`（因此 `<= 16 MiB` 文件或单线程下 `<= 64 MiB` 文件直接走 1 次 `PutSingle`）。
       - 若 `concurrency > 1` 且 `payloadSize > 16 MiB`：计算理想分片 `ideal = ceil(payloadSize / concurrency)` 并向上取整到 `1 MiB` 整数倍，钳制在 `[16 MiB, 64 MiB]` 之间（同时确保总分片数 `<= 10,000`）。
       - 效果：`500 MB` 文件在 `16` 线程下自动按 `32 MiB` 切为 `16` 片，16 条连接全部满载并行；`8.00 GB` 分段按 `64 MiB` 切为 `120` 片，高并发跑满带宽的同时仅消耗约 122 次 A 类请求。
   - **预检与执行严格同源**：`TransferManager` 上传与 `QuotaGuard` 预检调用同一个 `EffectiveUploadPartSize(payloadSize, basePartSize, concurrency)` 函数，确保预估 A 类操作次数与实际分片数分毫不差。

---

### 5.2 超 9.50 GB 大文件分段接力上传与下载端原位拼接

#### 5.2.1 分段判定与固定段边界
- **默认单段上限**：`DefaultRelaySegmentBytes = 8_000_000_000`（十进制 **`8.00 GB`**；`EngineOptions.SegmentSize` 可在单元测试中覆盖为小尺寸如 `512 KiB` 以快速完整验证多段接力闭环）。
- **判定规则**：
  - 当 `fileSize <= SegmentSize`（生产环境下 `<= 8.00 GB`）：走原有 **单对象接力路径**，R2 Key 为 `<prefix>files/<relPath>`。
  - 当 `fileSize > SegmentSize`（生产环境下 `> 8.00 GB`，覆盖所有 `> 9.50 GB` 文件）：自动进入 **多段顺序接力路径**，总段数 `totalSegments = ceil(fileSize / SegmentSize)`（`>= 2`），第 `k` 段（`1 <= k <= totalSegments`）的全局字节偏移为 `segOffset = (k - 1) * SegmentSize`，段长度为 `segSize = min(SegmentSize, fileSize - segOffset)`。
  - 采用固定 `8.00 GB` 段边界的原因：无论上传端或下载端中途崩溃重启多少次，段偏移量与段总数完全确定不变，且单段 `8.00 GB` 距离 `9.50 GB` 安全红线留有 `1.50 GB` 充足余量。

#### 5.2.2 R2 分段对象命名与元数据协议
- **分段对象 R2 Key 格式**：
  `<prefix>files/<relPath>.r2seg.<6位零填充段序号>_of_<6位零填充总段数>`  
  示例：`sync-relay/files/backup/db.tar.zst.r2seg.000001_of_000003`
- **本地扫描过滤**：`syncer.ScanDirectory` 与 `SettlingWatcher` 除忽略 `*.r2sync.part` / `*.r2sync.part.meta` 外，同步忽略 `*.r2seg.*` 命名模式，防止异常残留临时文件被误扫入上传列表。
- **分段对象 S3 User Metadata（`x-amz-meta-*`）**：
  | 元数据键 | 含义 |
  | :--- | :--- |
  | `sha256` | **当前分段**字节区间 `[segOffset, segOffset+segSize)` 的 SHA-256（十六进制小写） |
  | `size` | **当前分段**字节数 `segSize` |
  | `mtime` | 源文件原始修改时间戳 `mtimeUnix`（秒） |
  | `seg-id` | 本次大文件传输唯一会话 ID：`<totalSha256前16位>-<totalSize>-<mtimeUnix>` |
  | `seg-index` | 当前分段序号 `k`（1-based，如 `"1"`） |
  | `seg-total` | 总分段数 `N`（`>= 2`，如 `"3"`） |
  | `seg-offset` | 当前分段在整文件中的起始字节偏移 `segOffset` |
  | `total-size` | 整文件总字节数 `fileSize` |
  | `total-sha256` | **整文件** SHA-256（十六进制小写） |

  `r2.ObjectMeta` 结构体同步扩展解析上述可选分段元数据字段（对于普通单对象，`SegmentTotal == 0`）。

#### 5.2.3 多段文件的免费额度预检规则（`QuotaGuard`）
- 在上传第 `k` 段（`1 <= k <= N`）前执行 `PreFlightUploadSegment(ctx, cfg, segSize, remainingSegSizes)`：
  1. 清理桶内超 2 小时残留未完成 Multipart Uploads。
  2. **存储红线检查（按单段驻留核算）**：检查 `UsedStorageBytes + segSize <= 9,500,000,000`（`9.50 GB`）。因为上一段已被下载端删除后才会上传下一段，R2 桶内任何时刻只存在当前这一段。
  3. **月度 A/B 类请求红线检查（按剩余全部段总和核算）**：累加从第 `k` 段到第 `N` 段所有剩余分段所需的上传分片 A 类请求、预检与账本同步请求、下载端 Range 读取 B 类请求及 `HeadObject` 轮询预留请求；若 `UsedClassAOps + estRemainingA > 950,000` 或 `UsedClassBOps + estRemainingB > 9,500,000`，立即触发 95% 风险拦截熔断，绝不在中途卡死。

#### 5.2.4 上传端多段顺序接力与断点续接闭环
1. **整文件哈希计算（仅第 1 段前执行一次）**：
   - 流式计算源文件整文件 `totalSHA256`，生成确定性 `sessionID`（若从本地持久化状态恢复第 `k > 1` 段，且核对本地源文件 `size == SyncedSize && mtime == SyncedMtime && SHA256 != ""`，直接复用已持久化的 `totalSHA256`，省去重复全盘哈希；若发现源文件在分段传输中途被修改或删除，立即报错中止，严防前后段内容错位）。
2. **逐段流式上传与接力等待（`k = startSeg .. N`）**：
   - **流式计算当前段哈希**：通过 `io.NewSectionReader(file, segOffset, segSize)` 流式计算第 `k` 段的 `segSHA256`（0 临时文件）。
   - **流式并发上传当前段**：新增 `TransferManager.UploadSection`（与 `UploadFile` 共用同一套多并发分片引擎，仅数据源限定为原文件的 `[segOffset, segOffset+segSize)` 区间），按 `cfg.UploadConcurrency` 并发上传至 `<segKey>`。
   - **持久化分段在途状态**：`state.FileRecord` 新增可选字段 `SegmentIndex int`、`SegmentTotal int`、`SegmentBaseSize int64`、`SessionID string`。第 `k` 段上传完成后写入：
     `Status = StatusWaitingRemote`, `RemoteKey = segKey`, `SegmentIndex = k`, `SegmentTotal = N`, `SegmentBaseSize = SegmentSize`, `SessionID = sessionID`, `SyncedSize = totalSize`, `SyncedMtime = mtimeUnix`, `SHA256 = totalSHA256`，并同步远端账本。
   - **等待下载端接收校验并删除当前段**：调用 `waitUntilRemoteDeleted` 轮询 `HeadObject(segKey)` 直至返回 `404 Not Found`。
   - **自动推进或完成**：
     - 若 `k < N`：第 `k` 段已从 R2 清理完毕，循环进入第 `k + 1` 段的预检与上传！
     - 若 `k == N`：最后一段已从 R2 清理完毕，将 `state.FileRecord` 更新为 `Status = StatusSynced`（清空在途段游标），该超大文件端到端接力完成，队列继续处理下一个文件。
   - **崩溃/重启恢复（`runUploadWorker` 步骤 a）**：若软件在第 `k` 段（`k < N`）处于 `StatusWaitingRemote` 时重启，启动后自动等待第 `k` 段从 R2 消失，随后**直接从第 `k + 1` 段继续上传至第 `N` 段**，绝不重传已完成的前 `k` 段，也绝不在 `k < N` 时误标为已完成。

#### 5.2.5 下载端分段校验、单临时文件直写拼接与清理闭环
1. **识别分段对象**：
   - 下载端按对象 Key 字典序/时间序处理待接收对象（同一时刻上传端只会放入一个分段对象）。`HeadObject` 读取完整元数据后，若 `obj.SegmentTotal >= 2`（或匹配 `.r2seg.` Key），进入分段接收拼接流程，还原目标逻辑相对路径 `logicalRelPath`（剥离 `.r2seg.000001_of_000003` 后缀）。
2. **单临时文件直写与 `.r2sync.part.meta` 扩展**：
   - 目标路径仍为 `<syncDir>/<logicalRelPath>`，临时文件为 `<dstPath>.r2sync.part`，元数据记录为 `<dstPath>.r2sync.part.meta`。
   - `.r2sync.part.meta` 扩展字段：`SessionID`、`TotalSHA256`、`TotalSize`、`OrigMtime`、`SegmentTotal`、`CompletedSegments`（已校验落盘的连续最大段号 `0..N`）、以及当前正在下载段的 `CurrentSegIndex` / `CurrentSegSHA256` / `CurrentSegOffset` / `CurrentSegSize`。
3. **会话一致性与幂等续传保护**：
   - 若 `obj.SegmentIndex == 1` 且本地 `.meta` 无记录或 `SessionID != obj.SessionID`：新建/截断 `<dstPath>.r2sync.part` 为 0 字节，初始化新会话 `.meta`（`CompletedSegments = 0`）。
   - 若 `obj.SegmentIndex <= meta.CompletedSegments` 且 `meta.SessionID == obj.SessionID`（例如前一次刚落盘校验完该段、尚未成功调用 R2 `DeleteObject` 就断网重启）：校验本地 `.part` 中 `[segOffset, segOffset+segSize)` 的 SHA-256 与 `obj.SHA256` 一致后，无需重下数据，直接补发 `DeleteObject` 清理 R2。
   - 若 `obj.SegmentIndex > meta.CompletedSegments + 1`（或 `obj.SegmentIndex > 1` 但本地 `SessionID` 不匹配）：拒绝删除 R2 对象并报错提示缺少前置分段，确保绝不拼出损坏文件。
4. **段内 64 MiB Range 断点续传直写偏移区间**：
   - 对远端分段对象的 `[0, segSize)`，支持基于本地 `.part` 已写长度 `(existingFileSize - segOffset)` 按 `64 MiB` 对齐续传，所有字节直接写入 `<dstPath>.r2sync.part` 的 `[segOffset + rangeStart, ...)` 偏移处并 `Sync()`。
5. **分段校验 → 删 R2 分段 → 末段整文件终检落盘**：
   - 流式校验 `<dstPath>.r2sync.part` 在区间 `[segOffset, segOffset+segSize)` 的 SHA-256 是否等于分段 `obj.SHA256`：
     - **分段校验失败**：将 `<dstPath>.r2sync.part` 截断回 `segOffset`（完好保留前 `k-1` 段已下载数据！），**不删除** R2 分段对象，返回错误供下次重试。
     - **分段校验通过且 `k < N`（非末段）**：更新 `.meta` 中 `CompletedSegments = k` 并落盘 → **立即调用 `DeleteObject` 删除 R2 上的第 `k` 段对象**（释放 R2 空间，通知上传端发第 `k+1` 段）。此时保留 `.r2sync.part` 与 `.meta` 等待下一段，暂不写入下载完成历史。
     - **分段校验通过且 `k == N`（末段收齐）**：关闭 `.r2sync.part` 句柄 → 流式校验 `<dstPath>.r2sync.part` **全文件 `[0, totalSize)`** 的 SHA-256 是否等于 `totalSHA256`：
       - 若整文件校验失败：删除损坏的 `.part` 与 `.meta`，不删 R2 末段并报错。
       - 若整文件校验通过：原子重命名 `os.Rename(partPath, dstPath)` → 恢复 `OrigMtime` → 删除 `.r2sync.part.meta` → **调用 `DeleteObject` 删除 R2 末段对象** → 写入 `state.DownloadRecord`（记录完整文件名、`totalSize` 与 `totalSHA256`）。

#### 5.2.6 进度卡片分段与并发展示（`TaskProgress` & UI）
- `syncer.TaskProgress` 新增结构化字段：
  - `SegmentIndex int`（`json:"segmentIndex"`，多段时为 `1..N`，单对象时为 `0`）
  - `SegmentTotal int`（`json:"segmentTotal"`，多段时为 `N >= 2`，单对象时为 `0`）
  - `UploadThreads int`（`json:"uploadThreads"`，上传阶段展示当前并发线程数）
- 当 `SegmentTotal >= 2` 时：
  - `BytesDone` 与 `BytesTotal` 汇报**整文件累计总进度**（即 `segOffset + currentSegBytesDone` / `totalFileSize`），让用户直观看到整个超大文件的真实完成百分比与速率；
  - 进度卡片同时显示醒目分段胶囊标签：`分段 2/3`（以及上传时的 `8 线程` 胶囊），状态文案清晰指示如 `正在并发上传分段 2/3 至 Cloudflare R2...` / `分段 2/3 已上传，等待下载端接收拼接并清理 R2...` / `正在接收并拼接分段 2/3...`。

---

### 5.3 版本号管理与界面显示

1. **版本信息包（`internal/version`）**：
   - 定义编译期可经 `-ldflags "-X ..."` 注入的变量：
     - `Version = "v1.1.0"`（默认当前发布版本号，构建脚本支持从 Git Tag 或环境变量 `VERSION` 覆盖注入）
     - `Commit = ""`
     - `BuildTime = ""`
     - `DefaultGitHubRepo = "ElvisJENSEN/r2sync"`
   - 提供纯 Go 语义化版本解析与比较函数 `CompareSemVer(a, b string) (int, error)`（兼容可选 `v` 前缀，按 `MAJOR.MINOR.PATCH` 数值比较，预发布标签排在正式版之前）。
2. **UI 版本号显示位置**：
   - **主窗口顶栏**：在角色切换胶囊与右上角「设置」按钮之间展示紧凑版本号徽标（如 `v1.1.0`）；当检测到新版本或正在后台下载/等待空闲重启更新时，该徽标升级为可点击的动态更新状态胶囊（如 `更新中 v1.2.0 (65%)` / `新版 v1.2.0 待重启`）。
   - **设置弹窗**：顶部或独立的「版本与自动更新」分组卡片中展示 `当前版本：v1.1.0`、GitHub 仓库链接 `ElvisJENSEN/r2sync`、自动更新开关及手动检查按钮。

---

### 5.4 基于 GitHub Releases 的更新检测与自动更新（`internal/updater`）

#### 5.4.1 配置项与向后兼容默认值
- `config.Config` 新增：
  - `AutoUpdate bool`（`json:"autoUpdate"`）：默认开启（**`true`**）。为确保缺少 `"autoUpdate"` 键的空 JSON 或 v1.0 旧 `config.json` 加载后默认为 `true`，同时允许用户显式关闭并持久化 `"autoUpdate": false`，`config.Load` 在反序列化前先预置 `cfg.AutoUpdate = true`（以及默认空结构体 `DefaultConfig()` 返回 `AutoUpdate: true`）。
  - `GitHubRepo string`（`json:"githubRepo"`）：支持输入 `ElvisJENSEN/r2sync` 或完整 URL `https://github.com/ElvisJENSEN/r2sync`，`Normalized()` 自动提取规范化为 `owner/repo` 格式；为空时默认填充 `ElvisJENSEN/r2sync`。

#### 5.4.2 标准发版资产约定与自动化构建工作流
- 每次发版在 `https://github.com/ElvisJENSEN/r2sync/releases` 包含以下标准命名资产：
  1. `r2sync-darwin-arm64.zip`：打包 `r2sync.app`（保留 `Contents/MacOS/r2sync` 的 `0755` 可执行权限与 Apple Silicon ad-hoc 代码签名）
  2. `r2sync-darwin-amd64.zip`（可选，Intel Mac 构建时提供）
  3. `r2sync-windows-amd64.exe`：Windows 10 / 11 64 位单文件 GUI 可执行程序
  4. `checksums.txt`：标准 SHA-256 校验清单（每行 `<64位sha256>  <文件名>`）
- **工程交付物**：
  - 更新 `scripts/build.sh`：注入 `-ldflags "-X syncfiles/internal/version.Version=${VERSION}"`，在输出 `build/bin/r2sync.app` 与 `build/bin/r2sync.exe` 的同时，在 `build/release/` 下生成标准发布包 `r2sync-darwin-arm64.zip`、`r2sync-windows-amd64.exe` 与 `checksums.txt`。
  - 新增 `.github/workflows/release.yml`：当推送 `v*` 标签到 `ElvisJENSEN/r2sync` 时，GitHub Actions 自动运行前后端单测、构建 macOS 与 Windows 10 产物、生成 `checksums.txt` 并自动创建 GitHub Release 上传全部资产。

#### 5.4.3 更新检测、校验下载与空闲态自动替换状态机
`updater.Manager` 维护实时状态并通过 Wails 事件 `update:status` 推送至前端：
`idle` → `checking` → `up_to_date` / `available` → `downloading` → `waiting_idle` → `applying`（或 `error` / `manual_required`）。

1. **触发时机**：
   - **启动与定时自动检测**：当 `cfg.AutoUpdate == true` 时，应用启动 5 秒后首次后台静默检测，此后每 **6 小时**自动检测一次。
   - **手动检测**：用户在设置页点击「立即检查更新」触发 `App.CheckForUpdate()`；若发现新版本且自动更新已开启则立即开始下载，若自动更新未开启则展示新版本号与「立即下载并更新」按钮。
2. **GitHub Releases API 查询与资产匹配**：
   - 请求 `GET https://api.github.com/repos/<owner>/<repo>/releases/latest`（带 15 秒连接/响应头超时与 `User-Agent: r2sync/<Version>`）。
   - 跳过 `draft == true` 或 `prerelease == true` 的版本；调用 `CompareSemVer(release.TagName, version.Version)`，仅当远端版本严格大于当前版本时判定为有新版本。
   - 根据当前运行平台 `runtime.GOOS` 与 `runtime.GOARCH` 匹配资产（如 `r2sync-darwin-arm64.zip` 或 `r2sync-windows-amd64.exe`；Windows 同时兼容 `.exe` 或 `.zip`）。
   - 解析校验摘要：优先下载并解析同 Release 下的 `checksums.txt` 查找目标资产 SHA-256；若未附带 `checksums.txt`，回退读取 GitHub API 资产对象的 `digest` 字段（`sha256:<hex>`）；**若两者均缺失则拒绝自动更新并报错**，严守安全底线。
3. **后台流式下载与 SHA-256 强校验**：
   - 下载至用户缓存目录下的临时目录（`os.UserCacheDir()/r2sync/updates/<tag>/`），实时上报 `downloadedBytes / totalBytes` 进度。
   - 下载完成后流式计算文件 SHA-256 并与期望值比对；不匹配则立即删除下载文件并置为 `error`。
4. **空闲态安全门禁（Idle-Wait Gate）**：
   - 校验通过后查询 `syncer.Engine` 是否处于活跃任务中（`progress.Active == true`）：
     - **当前空闲**：立即进入 `applying` 执行原地替换并自动重启（自动模式下无需人工确认；手动点击「立即应用更新」时亦同）。
     - **当前正在同步/等待接力**：状态置为 `waiting_idle`（界面显示 `新版本 vX.Y.Z 已就绪，当前同步完成后自动重启更新`）；一旦 `Engine` 当前队列全部完成回到 `Active == false`，自动触发替换并重启！
5. **跨平台原地自替换与自动重启（零外部依赖）**：
   - **启动清理**：每次应用启动时自动尝试清理上次更新残留的 `<exe>.old`、`<app>.old` 及过期更新缓存目录。
   - **Windows 10（`windows/amd64`）**：
     - 获取当前运行程序真实路径 `exePath`（`os.Executable()` + `filepath.EvalSymlinks`）。
     - 利用 Windows 文件系统允许重命名运行中 `.exe` 的特性：先清理旧 `<exePath>.old` → 将运行中的 `<exePath>` 重命名为 `<exePath>.old` → 将校验通过的新 `.exe` 移动/复制到 `<exePath>`（若写入失败立即将 `<exePath>.old` 重命名回滚！）→ 启动新 `<exePath>` 独立进程 → 优雅退出当前进程。
   - **macOS（`darwin/arm64` / `darwin/amd64`）**：
     - 由当前可执行路径定位外层 `.app` 包根目录（`.../r2sync.app`）。
     - 检查 `.app` 所在父目录是否可写（若用户直接双击挂载的只读 `.dmg` `/Volumes/...` 运行或无目录写权限，则状态置为 `manual_required`，提示“当前应用位于只读目录，请拖入可写目录或前往 Release 页面手动更新”，绝不破坏系统状态）。
     - 使用纯 Go `archive/zip` 安全解压 `r2sync-darwin-<arch>.zip` 到临时目录（严格校验防 Zip-Slip 路径穿越，保留文件权限位确保 `Contents/MacOS/r2sync` 为 `0755`）。
     - 原子替换：清理残留 `r2sync.app.old` → `os.Rename(appPath, appPath+".old")` → `os.Rename(extractedAppPath, appPath)`（失败则立即把 `.old` 回滚回 `appPath`；成功后最佳努力删除 `.old`）→ 启动独立后台命令延迟拉起新应用（`open -n <appPath>`）→ 触发当前应用优雅退出。

---

## 6. 留给实现者自行决定的工程细节（Left to the Builder）

- `SettingsModal.tsx` 内部表单排版细节（在保持 `500 × 640` 紧凑主窗口与弹窗可滚动布局的前提下，合理组织 R2 凭证、上传并发线程滑块/选择器与版本自动更新卡片）。
- `internal/updater` 单元测试的本地 `httptest.Server` 模拟方式（通过注入自定义 API BaseURL 与可执行文件替换钩子，在不真实退出 `go test` 进程的前提下 100% 覆盖检测、下载、哈希校验失败拦截、空闲等待门禁与 `.old` 替换回滚逻辑）。
- GitHub API 请求失败（如离线或达到匿名 API 限流）时的静默退避策略（自动后台检测失败仅在设置页更新状态栏显示上次检测失败原因，不弹打断式错误框干扰文件同步主流程）。
