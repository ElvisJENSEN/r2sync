# R2 跨国文件中转同步 (r2sync)

基于 **Cloudflare R2 永久免费额度** 构建的轻量级桌面文件中转同步工具（支持 **macOS** 与 **Windows 10 / 11**）。采用紧凑单窗口设计（`500 × 640`），专为跨国、跨地大文件点对点安全接力传输打造：**单文件端到端接力上传、超 9.50 GB 大文件 8.00 GB 流式分段接力与原位拼接、1~16 线程独立 TCP 多连接并发上传、可自定义传输分片大小（默认自动 16~64 MiB / 自定义 5~512 MiB）、全文件 SHA-256 校验、接收后自动删除云端对象、版本展示与 GitHub Releases 自动更新、超免费额度硬拦截零账单风险**。

---

## 一、功能概览与免费额度零费用保障

### 1. 95% 免费额度硬拦截红线（十进制计费口径）

Cloudflare R2 标准存储（`STANDARD`）提供每月永久免费额度。本工具严格按 Cloudflare 官方十进制计费口径，在免费上限的 **95%** 处设立硬拦截红线，预留 5% 安全缓冲：

| 计费维度 | Cloudflare R2 官方免费额度 | 本工具硬拦截上限（95% 红线） | 拦截策略 |
| --- | --- | --- | --- |
| **存储容量** | `10 GB / 月` (`10,000,000,000` B) | **`9.50 GB`** (`9,500,000,000` B) | 上传前预估（当前全桶占用 + 本次文件体积）超限即拒绝执行 |
| **A 类操作**（写入/列举/分片） | `100 万次 / 月` (`1,000,000`) | **`95 万次 / 月`** (`950,000`) | 预估本次上传所需 `PutObject` / `UploadPart` 等请求后超限即拦截 |
| **B 类操作**（读取/元数据查询） | `1,000 万次 / 月` (`10,000,000`) | **`950 万次 / 月`** (`9,500,000`) | 轮询或下载前预估 `HeadObject` / `GetObject` 超限即拦截 |

- **强制标准存储类型**：所有上传请求显式锁定 `StorageClass = STANDARD`，严禁使用有最低存储期限与数据取回费用的 `STANDARD_IA`（低频访问存储）。
- **风险弹窗与自动熔断**：一旦预检发现操作可能触碰任一红线，工具立即弹出红色风险拦截弹窗拒绝执行，并**自动关闭“新文件自动上传”与“自动轮询接收”开关**，防止后台继续消耗请求次数。
- **幽灵分片自动清理**：预检时自动扫描并清理桶内超过 2 小时未完成的残留分片上传（`AbortMultipartUpload`），防止异常中断的隐藏分片白占免费存储额度。

### 2. 自适应 / 自定义流式分片、多连接并发上传（1 ~ 16 线程）与断点续传

- **可配置单文件并发上传线程数**：在 **设置** 弹窗中可按本地上行带宽选择 **`1 ~ 16` 线程**（默认推荐 **`8` 线程**，升级自 v1.0 的旧 `config.json` 会自动平滑填入默认值 `8`）。
- **可自定义传输分片大小（上传 / 下载统一生效）**：在 **设置** 中支持切换 **自动（默认 `16~64 MiB` 按并发自适应，下载 `64 MiB`）** 与 **自定义（`5 ~ 512 MiB` 整数自由输入 + `8 / 16 / 32 / 64 / 128 / 256 MiB` 快捷预设）**。分片大小统一采用二进制 `MiB`（`1 MiB = 1,048,576` B，满足 Cloudflare R2 / S3 Multipart 最小 `5 MiB` 分片协议限制），并在上传分片、HTTP `Range` 下载分块与 `QuotaGuard` 95% 免费额度 A/B 类请求数预检之间 100% 同源计算（旧版 `config.json` 缺省自动平滑迁移为 `自动`）。
- **独立 HTTP/1.1 多 TCP 连接池**：底层 S3 传输层显式禁用 HTTP/2 单连接多路复用（`ForceAttemptHTTP2 = false` 且 `TLSNextProto` 为非 nil 空 map），按并发数扩展独立 TCP 连接池，减少高延迟、偶发丢包国际链路上的队头阻塞。
- **同源分片上传与超 10,000 分片自动对齐**：自动模式下按文件大小与并发线程数在 `16 MiB ~ 64 MiB` 区间内计算有效分片大小，自定义模式下固定使用所选 `MiB` 分片（仅当超大负载将超过 S3 `10,000` 分片上限时自动按 `1 MiB` 对齐上调）：体积 `<=` 有效分片大小时单次 `PutObject` 直传；超出时通过多连接并发流式 `UploadPart` 上传，中途失败或手动取消立即调用 `AbortMultipartUpload` 释放云端分片。
- **HTTP Range 分块断点续传下载**：下载端按当前配置的传输分片大小（默认 `64 MiB` 或自定义 `5 ~ 512 MiB`）通过 HTTP `Range` 分块顺序写入临时文件 `<文件名>.r2sync.part`，并在 `<文件名>.r2sync.part.meta` 中绑定远端对象的目标 `SHA-256` 与总字节数。网络闪断、中途调整分片大小或重启应用后均可自动对齐已落盘字节无缝续传；若上传端重新发送了同名但内容不同的新文件，下载端会自动识别哈希变化并丢弃旧残片从 0 重下。

### 3. 单文件端到端接力模式与超 9.50 GB 大文件分段接力

为确保超大文件（包括超过 `9.50 GB` 的单个文件或总体积超过 `10 GB` 的一批文件）在不突破 R2 免费容量的前提下顺畅中转，工具采用**单文件接力状态机**：

1. **同一时刻只传 1 个文件（且最多驻留 1 个分段）**：`<= 8.00 GB` 的常规文件沿用单对象 Key 直接接力；上传端从勾选队列取出第 1 个文件计算 SHA-256 并上传至 R2。
2. **等待异地接收**：上传完成后进入 `等待异地接收` 阶段（前 10 分钟每 15 秒轮询一次 `HeadObject`，10 分钟后降频为每 60 秒一次，极省 B 类额度）。在此期间若重启上传端应用，启动队列时会自动识别云端待接收对象并直接恢复等待，绝不重复上传。
3. **SHA-256 强校验与阅后即焚**：异地下载端拉取完毕后，对本地 `.r2sync.part` 执行全文件 SHA-256 校验；校验完全一致后原子重命名为正式文件（若校验失败则保留本地原文件完好且不删云端对象），随后**自动调用 `DeleteObject` 删除 R2 上的中转对象**。
4. **自动接力下一段 / 下一文件**：上传端轮询检测到 R2 对象返回 `404`（已被下载端安全取走并清理），自动推进下一分段或将该文件标记为 `已同步` 并启动队列中的下一个文件。

#### 超 9.50 GB 大文件自动 8.00 GB 分段接力机制

- **流式切片，零双倍本地磁盘占用**：当单文件体积超过 `8.00 GB`（`8,000,000,000` B，默认分段上限）时，上传端自动按 `8.00 GB` 切分为 `分段 1/N .. N/N`（对象名带 `.r2seg.<idx>_of_<total>` 后缀，扫描器会自动忽略该临时名），直接通过 `io.NewSectionReader` 原位读取源文件区间上传，**绝不在本地生成切片临时文件**。
- **全剩余分段请求额度前置预检**：第 `k` 段上传前，存储容量按当前单段大小校验 `<= 9.50 GB`，同时会累加第 `k..N` **全部剩余分段**的上传、预检、下载与轮询 A/B 类请求消耗；若累计值将突破 95% 月度上限，在第 1 段启动前即触发拦截弹窗，避免传到中途耗尽额度。
- **下载端单临时文件偏移直写拼接**：下载端按每段全局偏移 `segOffset` 直接写入同一个 `<文件名>.r2sync.part`，**不落盘多个分段文件、不做二次复制合并**。若第 `k` 段校验失败，仅将 `.r2sync.part` 截断回 `segOffset`（保留已校验的前序分段且不删 R2 对象）；若已完成校验写入 `.meta` 但在 `DeleteObject` 前中断，重试时会核对本地对应区间哈希后直接幂等删除云端对象。全部 `N` 段收齐并通过整文件 SHA-256 校验后原子重命名为正式文件。
- **跨重启续传与源文件变更保护**：处于 `waiting_remote` 的多段文件重启后会自动继续推进后续分段（不会因第 1 段消失就误标为 `已同步`）；续传下一段前若检测到本地源文件大小或修改时间已发生变化，立即报错终止以防拼出损坏文件。

### 4. 绝不主动二次同步 + 支持手动二次同步

- **默认防重传保护**：任何已记录为 `已同步`（即使后续本地文件被修改、状态显示为 `本地有更新`）或 `等待异地接收` 的文件，在目录扫描与文件夹自动监听时**默认不勾选、绝不自动二次上传**，彻底避免循环同步耗尽额度。
- **手动二次同步**：当确实需要重传某个文件或同步修改后的同名新版本时，只需在上传端列表中**手动勾选该文件**并点击右下角 **开始上传**，即可安全发起二次同步。

### 5. 版本号显示与 GitHub Releases 自动更新

- **全界面版本标识**：主窗口顶栏与设置弹窗实时展示编译期注入的当前版本号（如 `v1.1.0`），并在上传进度与队列中展示 `分段 k/N` 与 `N 线程` 状态标签。
- **GitHub Releases 自动检测与强校验下载**：默认绑定公开仓库 `ElvisJENSEN/r2sync`（可在 **设置** 中切换 **自动更新** 开关、修改仓库路径或点击手动立即检查；从 v1.0 升级的旧配置默认开启 `autoUpdate = true`，用户显式关闭保存为 `false` 后重启仍会保持 `false`）。发现新版本后自动匹配当前平台资产（`r2sync-darwin-arm64.zip`、`r2sync-darwin-amd64.zip`、`r2sync-windows-amd64.exe`），并通过 Release 的 `checksums.txt`（或 Asset `digest`）执行 **SHA-256 强校验**；缺失摘要或哈希不匹配一律拒绝替换。
- **任务空闲门禁与 `.old` 回滚自替换**：同步引擎处于传输或等待接收态时，下载校验完成的更新包会挂起在 `waiting_idle` 状态，绝不中断当前任务；待任务完全空闲后，自动将原 macOS `.app` 或 Windows 10 `.exe` 备份为 `.old` 并执行原子替换与自动重启（写入失败时自动从 `.old` 回滚恢复）。

---

## 二、Cloudflare R2 配置指南

上传端与下载端连接到同一个 Cloudflare R2 存储桶（Bucket）与相同的前缀（默认 `sync-relay/`）。请按以下步骤在 Cloudflare 控制台准备 4 项凭证：

### 第 1 步：创建 R2 存储桶与获取 Account ID

1. 登录 [Cloudflare Dashboard](https://dash.cloudflare.com/)，在左侧导航栏进入 **R2 Object Storage（R2 对象存储）** -> **Overview（概览）**。
2. 页面右上角（或浏览器 URL `https://dash.cloudflare.com/<Account_ID>/r2/...`）即可复制您的 **Account ID**（32 位十六进制字符串）。
3. 点击 **Create bucket（创建存储桶）**，输入存储桶名称（例如 `relay-bucket`），默认存储类型保持 **Standard（标准）** 即可。

### 第 2 步：创建 R2 S3 API 访问密钥（Access Key ID & Secret Access Key）

1. 回到 **R2 Object Storage -> Overview** 页面右上角，点击 **Manage R2 API Tokens（管理 R2 API 令牌）**。
2. 点击 **Create API token（创建 API 令牌）**（推荐创建 Account API Token 或 User API Token）：
   - **Permissions（权限）**：选择 **Object Read & Write（对象读和写）**（需包含上传、读取、列举与删除对象权限）。
   - **Specify bucket(s)（指定存储桶）**：可限定为刚才创建的 `relay-bucket`（或所有存储桶）。
3. 创建完成后，页面会显示用于 S3 客户端的：
   - **Access Key ID**（对应设置中的 `R2 Access Key ID`）
   - **Secret Access Key**（对应设置中的 `R2 Secret Access Key`，仅展示一次，请妥善保存）

### 第 3 步：创建带 `Account Analytics: Read` 权限的 Cloudflare API Token（强烈推荐）

为了实时查询 Cloudflare 账号当月**全局真实累计**的 A/B 类请求次数与全桶存储容量（含其他工具或历史操作产生的用量），建议配置只读分析令牌：

1. 打开 Cloudflare 控制台右上角头像 -> **Profile（我的个人资料）** -> **API Tokens（API 令牌）**（或进入 **Manage Account -> Account API Tokens**）。
2. 点击 **Create Token（创建令牌）** -> 拉到底部选择 **Create Custom Token（创建自定义令牌）**。
3. 在 **Permissions（权限）** 中配置一行只读权限：
   - 第 1 列选择：**Account（账户）**
   - 第 2 列选择：**Account Analytics（账户分析）**
   - 第 3 列选择：**Read（读取）**
4. 在 **Account Resources（账户资源）** 中选择您的当前账户，点击 **Continue to summary** -> **Create Token**。
5. 复制生成的 Bearer Token 填入工具设置的 **Cloudflare API Token** 中。

> **说明**：若暂时留空 `Cloudflare API Token`，工具会回退为通过 S3 `ListObjectsV2` 统计桶容量并结合本地月度请求账本（UTC `YYYY-MM`）进行风控；但在多设备共用同一 R2 账号时，配置该只读 Token 才能获得 100% 精确的账号级全局额度保护。

---

## 三、上传端与下载端（macOS / Windows 10）双端配合使用步骤

> **Windows 10 运行环境提示**：Windows 10 端采用微软官方 WebView2 渲染界面（绝大多数新近更新的 Windows 10 / 11 已内置）。若首次在精简版或早期 Windows 10 上启动提示缺少 WebView2 Runtime，应用内置的引导器会自动提示下载安装 Microsoft Edge WebView2 Runtime。

### 1. 发送方：配置与使用「上传端」

1. 启动 `r2sync`，点击右上角 **设置**：
   - **当前端角色**：选择 **上传端（发送至 R2）**。
   - **本地同步目录**：点击 **浏览** 选择需要发送文件的本地文件夹（支持子目录结构，Windows `\` 路径会自动标准化为 `/` 对象键）。
   - 填入 **Account ID**、**Bucket Name**、**R2 Access Key ID**、**R2 Secret Access Key**、**中转对象前缀**（默认 `sync-relay/`）与 **Cloudflare API Token**，按需调整 **单文件上传并发线程数**（`1 ~ 16`，默认 `8`）、**传输分片大小**（默认自动 `16~64 MiB`，支持自定义 `5~512 MiB`）及 **自动更新** 仓库（默认 `ElvisJENSEN/r2sync`）。
2. 点击左下角 **测试连接并查额度**，确认提示“连接正常！当前免费额度占用：…”后，点击 **保存设置**。
3. **手动选择上传**：
   - 主界面会自动扫描同步目录，所有从未同步过的 `待上传` 文件默认自动勾选；`已同步`、`本地有更新`、`写入中...` 与 `等待异地接收` 文件默认不勾选。
   - 确认勾选列表后，点击右下角 **开始上传 (N)**，进度卡片将实时展示 `1. 校验哈希 -> 2. 上传 R2 -> 3. 等待接收 -> 4. 已清理完成` 四阶段进度与实时传输速率。
4. **开启新文件自动上传（可选）**：
   - 打开顶部 **新文件自动上传** 开关后，往同步目录拷入或保存新文件时，监听器会等待该文件**连续 3 秒大小与修改时间不再变化**（写入稳定防抖）后自动排入接力上传队列。
5. **手动二次同步**：
   - 若某个 `已同步` 或 `本地有更新` 的文件需要重新传给对方，手动勾选该文件前的复选框，再点击 **开始上传** 即可。

### 2. 接收方：配置与使用「下载端」

1. 在异地电脑（macOS 或 Windows 10）启动 `r2sync`，点击右上角 **设置**：
   - **当前端角色**：选择 **下载端（接收并清理 R2）**。
   - **本地同步目录**：选择用于存放接收文件的本地文件夹（内置严格目录穿越防护，绝不写入同步目录之外）。
   - 填入与上传端**完全一致**的 `Account ID`、`Bucket Name`、`R2 Access Key ID`、`R2 Secret Access Key`、`Prefix`（如 `sync-relay/`）及 `Cloudflare API Token`，并可按接收端网络状况选择 **传输分片大小**（默认自动 `64 MiB`，支持自定义 `5~512 MiB`）。
2. 点击 **测试连接并查额度** 验证通过后点击 **保存设置**。
3. **手动或自动接收**：
   - **手动拉取**：点击右下角 **立即检查并拉取**，下载端会列出 R2 中待接收文件，依次按所选分片大小（默认 `64 MiB` 或自定义 `5~512 MiB`）分块下载、校验全文件 SHA-256、原子落盘至对应子目录，并自动从 R2 删除已接收对象。
   - **自动轮询接收**：打开顶部 **自动轮询接收** 开关，可在右侧选择轮询间隔（**30秒** / **60秒** / **5分钟**，默认 `60秒`，每天仅消耗约 1,440 次 A 类列举请求，不到月免费额度的 5%）。
4. 下载完成后，文件会出现在下方的 **最近已接收并从 R2 清理** 历史记录中，点击左下角目录路径即可一键在 Finder / Windows 资源管理器中打开接收文件夹。

### 3. 本地配置与状态文件位置

所有配置与同步账本均采用无 CGO 原子写盘持久化在系统标准用户配置目录下（`config.json` 权限锁定为 `0600`）：

- **macOS**：`~/Library/Application Support/r2sync/`（含 `config.json` 与 `state.json`）
- **Windows 10 / 11**：`%AppData%\r2sync\`（即 `C:\Users\<用户名>\AppData\Roaming\r2sync\`）

---

## 四、本地开发测试与跨平台打包

### 1. 开发环境要求

- **Go**：`1.25+`（核心库纯 Go 实现、零 CGO SQLite 依赖，无需安装 `mingw-w64` 即可在 macOS 上直接交叉编译 Windows 10 GUI 可执行文件）
- **Node.js & pnpm**：Node.js `20+`，`pnpm 9+/10+`
- **Wails CLI**：`v2.11.0`（`go install github.com/wailsapp/wails/v2/cmd/wails@v2.11.0`）
- **macOS 系统依赖**：Xcode Command Line Tools（用于编译 macOS 原生 WebKit 壳层）

### 2. 本地开发与单项测试

```bash
# 安装前端依赖
pnpm --dir frontend install

# 运行前端组件与交互单元测试 (Vitest)
pnpm --dir frontend test --run

# 运行 Go 后端全量单元测试（开启竞态检测 -race）
go test -count=1 -race ./...

# 启动本地热重载桌面开发模式
wails dev
```

### 3. 一键跨平台测试与生产打包（macOS + Windows 10）

执行仓库内置的跨平台构建脚本，将依次运行前端测试、Vite 生产构建、Go 竞态单元测试，通过 `-ldflags "-X syncfiles/internal/version.Version=${APP_VERSION}"` 注入版本号（优先取 `VERSION` 环境变量，其次当前精确 Git Tag，默认 `v1.1.0`），并生成标准化发布产物与 `checksums.txt`：

```bash
bash scripts/build.sh
# 指定自定义版本号打包示例：
VERSION=v1.1.1 bash scripts/build.sh
```

打包完成后，产物分别输出在 `build/bin/` 与 `build/release/` 目录下：

- **原生构建产物（`build/bin/`）**：
  - `build/bin/r2sync.app`（内部可执行文件 `build/bin/r2sync.app/Contents/MacOS/r2sync`，默认 `darwin/arm64`，可通过 `MACOS_PLATFORM=darwin/amd64` 或 `MACOS_PLATFORM=darwin/universal` 切换）
  - `build/bin/r2sync.exe`（`PE32+ executable (GUI) x86-64`，启用 `-H windowsgui` 无黑框控制台窗口、内置高分屏 Per-Monitor DPI v2 Manifest 与 WebView2 自动引导支持）
- **标准 Release 发布资产（`build/release/`）**：
  - `build/release/r2sync-darwin-arm64.zip`（macOS Apple Silicon，根目录直接包含 `r2sync.app/`，保留 `0755` 执行权限）
  - `build/release/r2sync-darwin-amd64.zip`（macOS Intel，根目录直接包含 `r2sync.app/`，保留 `0755` 执行权限）
  - `build/release/r2sync-windows-amd64.exe`（Windows 10 / 11 64 位单文件 GUI 程序）
  - `build/release/checksums.txt`（标准 `shasum -a 256` / `sha256sum` 格式，仅含纯文件名供客户端自动更新强校验）

### 4. 本地一键编译并发布新版本到 GitHub Releases（`ElvisJENSEN/r2sync`）

为避免云端 GitHub Actions macOS 节点排队与冷编译耗时，项目采用**本地高速交叉编译 + 断点幂等上传发布**流程（由 `scripts/release.sh` 一键完成）：

```bash
bash scripts/release.sh v1.1.0
# 例如后续发布新版本：
bash scripts/release.sh v1.2.0
```

执行 `bash scripts/release.sh v1.x.x` 将在本机自动依次完成：

1. 调用 `VERSION=v1.x.x bash scripts/build.sh` 运行前后端全量测试，并在本机约 30 秒内交叉编译打包 `r2sync-darwin-arm64.zip`、`r2sync-darwin-amd64.zip`、`r2sync-windows-amd64.exe` 与 `checksums.txt`；
2. 自动推送当前分支与 `v1.x.x` Git 标签至 `ElvisJENSEN/r2sync`；
3. 先在 GitHub Releases 创建 **Draft（草稿）** 版本并逐个上传资产（内置已上传文件大小与 SHA-256 比对跳过机制，跨境网络偶发中断重跑命令即可断点续传未完成的单个安装包）；
4. 全部 4 个资产上传核验齐全后自动切换为正式版（`--draft=false`）对外生效，避免双端客户端在上传中途读到不完整的 Release。
