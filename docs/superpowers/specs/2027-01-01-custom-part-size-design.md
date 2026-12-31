# 自定义传输分片大小设计说明

**日期：** 2027-01-01  
**状态：** 已确认

## 1. 背景与意图

跨国网络链路在不同地区与时段表现差异明显：高丢包/易断流环境下需要更小的分片以降低单分片失败重传代价，而高带宽稳定链路下则需要更大的固定分片以减少 HTTP/S3 请求往返开销。当前 `r2sync` 的分片大小在代码内固定（上传 `16 ~ 64 MiB` 按并发自适应，下载固定 `64 MiB`），用户无法在设置界面自行调节。

## 2. 目标、非目标与反目标

- **目标：**
  - 在设置界面新增「传输分片大小」配置，支持 **自动（默认，`16 ~ 64 MiB` 按并发线程数自适应，下载 `64 MiB`）** 与 **自定义（`5 ~ 512 MiB` 整数 + 常用快捷值 `8 / 16 / 32 / 64 / 128 / 256 MiB`）**。
  - 自定义分片大小统一作用于 **S3 Multipart 上传分片**、**HTTP Range 下载分块与断点续传** 以及 **95% 免费额度 A/B 类请求数预检**（含设置页「测试连接并查额度」）。
  - 兼容既有 `v1.0` / `v1.1.0` 配置文件，缺省自动平滑迁移为「自动（`partSizeMb = 0`）」。
- **非目标：**
  - 不开放超大文件在 R2 中转的 `8.00 GB`（`8,000,000,000` B）单段接力上限配置。
  - 不拆分上传与下载为两个独立分片配置项，避免增加紧凑设置界面的理解负担。
- **反目标：**
  - 绝不允许发出小于 `5 MiB`（`5 × 1024 × 1024` B）的非尾部分片导致 Cloudflare R2 返回 `EntityTooSmall` 报错。
  - 绝不允许实际分片数与 `QuotaGuard` 预检估算不一致而绕过 95% 免费额度红线。

## 3. 关键约束

1. **Cloudflare R2 / S3 Multipart 协议限制：** 除最后一个分片外，单分片最小 `5 MiB`（`5,242,880` 字节，二进制 `MiB`），单对象最多 `10,000` 个分片。
2. **零付费红线：** 保持 `9.50 GB` 标准存储、`950,000` 次/月 A 类请求、`9,500,000` 次/月 B 类请求硬拦截不变。
3. **紧凑桌面窗口尺寸：** 主窗口最小宽度 `440 × 540`、设置弹窗最大宽度 `468px`，控件与错误提示不溢出。

## 4. 方案对比与选型

1. **方案 A（已选）：单字段 `partSizeMb`（`0` = 自动，`5 ~ 512` = 自定义固定 `MiB`）统一驱动上传、下载与额度预检**
   - *优点：* 配置结构最简（旧配置零字段天然反序列化为 `0` 即自动模式），UI 提供「自动 / 自定义」切换 + 自由数字输入 + 快捷预设按钮，兼顾易用性与完全自定义能力；`TransferManager` 与 `QuotaGuard` 共享同一套分片解析函数，请求数预检 100% 精确。
   - *权衡：* 需要显式区分「自动模式（`0`）」与「自定义固定 `64 MiB`（`64`）」，不能再用 `partSize == 64 MiB` 隐式判断是否启用自适应。
2. **方案 B：仅提供固定下拉档位（如 `8 / 16 / 32 / 64 / 128 MiB`），不支持自由输入**
   - *放弃原因：* 不满足用户“可以自定义”的明确诉求（例如用户希望输入 `5`、`10`、`24`、`100`、`512` 等任意整数值）。
3. **方案 C：分别为上传分片、下载 Range 分块、超大文件接力分段设置三个独立输入项**
   - *放弃原因：* 概念容易混淆，且开放 `8.00 GB` 接力分段大小容易误触 `9.50 GB` 免费存储安全红线。

## 5. 具体设计决策

- **配置层（`internal/config`）：**
  - `Config` 新增 `PartSizeMB int`（JSON 键 `partSizeMb`），常量 `AutoPartSizeMB = 0`、`MinPartSizeMB = 5`、`MaxPartSizeMB = 512`。
  - `DefaultConfig()` 中 `PartSizeMB = 0`。
  - `Normalized()` 规则：`PartSizeMB <= 0` 归一为 `0`（自动）；`1 <= PartSizeMB < 5` 钳制为 `5`；`PartSizeMB > 512` 钳制为 `512`。
- **R2 传输与额度预检层（`internal/r2`）：**
  - 新增 `ResolvePartSizeConfig(partSizeMB int) (partSizeBytes int64, fixed bool)`：
    - `partSizeMB <= 0` 返回 `(64 MiB, false)`；
    - `partSizeMB > 0` 按 `[5, 512]` 钳制后返回 `(int64(mb) * 1024 * 1024, true)`。
  - 新增 `EffectiveFixedUploadPartSize(payloadSize, fixedPartSize int64) int64`：在固定分片模式下（包括用户显式自定义 `64 MiB`），直接使用 `fixedPartSize`；仅当 `ceil(payloadSize / fixedPartSize) > 10,000` 时按 `1 MiB` 对齐上调至满足 `10,000` 分片上限的最小值。
  - 新增 `NewTransferManagerForConfig(raw, partSizeMB, concurrency, onOps)`，记录 `fixedPartSize` 标志：
    - 上传时：`fixedPartSize == true` 调用 `EffectiveFixedUploadPartSize`，`fixedPartSize == false` 调用既有 `EffectiveUploadPartSize`（`16 ~ 64 MiB` 自适应）。
    - 下载时：HTTP Range 请求块大小与断点对齐步长均使用 `m.partSize`（切换分片大小后续传按新 `m.partSize` 向下取整截断对齐，保证字节连续与最终 SHA-256 校验通过）。
  - `QuotaGuard` 在 `PreFlightUploadSegments` 与 `PreFlightDownload` 中与 `TransferManager` 采用完全一致的分片解析逻辑（保留单元测试显式传入非默认字节级 `partSize` 时的覆盖能力）。
- **引擎与应用绑定层（`internal/syncer`、`internal/app`）：**
  - `EngineOptions.PartSize` 未显式指定（`<= 0`）时保持 `0`，由 `Engine.buildClients(cfg)` 读取 `cfg.PartSizeMB` 构建 `TransferManager` 与 `QuotaGuard`；单元测试显式指定 `EngineOptions.PartSize > 0` 时优先使用测试覆盖值。
  - `App.TestConnection(cfg)` 同步传入草稿配置的 `PartSizeMB` 与 `UploadConcurrency`。
- **前端设置界面（`frontend/`）：**
  - `Config` 类型与 `DEFAULT_CONFIG` 增加 `partSizeMb: 0`。
  - `SettingsModal` 新增「传输分片大小（上传 / 下载）」：
    - 模式选择：`自动（默认 16~64 MiB）` / `自定义（5~512 MiB）`。
    - 自定义模式下展示 `MiB` 整数输入框（从自动切换到自定义时默认填入 `64`）及快捷预设按钮 `8 / 16 / 32 / 64 / 128 / 256 MiB`。
    - 表单校验：自定义模式下若输入非 `5 ~ 512` 整数，点击「保存设置」或「测试连接并查额度」均直接提示 `"自定义分片大小需为 5 ~ 512 MiB 的整数（R2 要求最小 5 MiB）"` 并阻止提交。
