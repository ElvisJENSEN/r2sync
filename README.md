# R2 跨国文件中转同步 (r2sync)

基于 **Cloudflare R2 永久免费额度** 构建的轻量级桌面文件中转同步工具（支持 **macOS** 与 **Windows 10 / 11**）。采用紧凑单窗口设计（`500 × 640`），专为跨国、跨地大文件点对点安全接力传输打造：**单文件端到端接力上传、64 MiB 分片与断点续传、全文件 SHA-256 校验、接收后自动删除云端对象、超免费额度硬拦截零账单风险**。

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

### 2. 64 MiB 流式分片与断点续传

- **低内存大文件上传**：文件 `<= 64 MiB` 时单次 `PutObject` 直传；`> 64 MiB` 时按 **`64 MiB`（`67,108,864` B）** 切分，最多 3 并发流式 `UploadPart` 上传（内存占用恒定），中途失败或手动取消立即调用 `AbortMultipartUpload` 释放云端分片。
- **64 MiB Range 断点续传下载**：下载端按 `64 MiB` HTTP `Range` 分块顺序写入临时文件 `<文件名>.r2sync.part`，并在 `<文件名>.r2sync.part.meta` 中绑定远端对象的目标 `SHA-256` 与总字节数。网络闪断或重启应用后可从已落盘字节处无缝续传；若上传端重新发送了同名但内容不同的新文件，下载端会自动识别哈希变化并丢弃旧残片从 0 重下。

### 3. 单文件端到端接力模式（下载校验后即焚）

为确保超大文件（甚至总体积超过 10 GB 的一批文件）在不超过 R2 免费容量的前提下顺畅中转，工具采用**单文件接力状态机**：

1. **同一时刻只传 1 个文件**：上传端从勾选队列中取出第 1 个文件计算 SHA-256 并上传至 R2。
2. **等待异地接收**：上传完成后不会立即上传第 2 个文件，而是进入 `等待异地接收` 阶段（前 10 分钟每 15 秒轮询一次 `HeadObject`，10 分钟后降频为每 60 秒一次，极省 B 类额度）。在此期间若重启上传端应用，启动队列时会自动识别云端待接收对象并直接恢复等待，绝不重复上传。
3. **SHA-256 强校验与阅后即焚**：异地下载端拉取完毕后，对本地 `.r2sync.part` 执行全文件 SHA-256 校验；校验完全一致后原子重命名为正式文件（若校验失败则保留本地原文件完好且不删云端对象），随后**自动调用 `DeleteObject` 删除 R2 上的中转对象**。
4. **自动接力下一文件**：上传端轮询检测到 R2 对象返回 `404`（已被下载端安全取走并清理），立即将该文件标记为 `已同步`，并自动启动队列中的下一个文件。

### 4. 绝不主动二次同步 + 支持手动二次同步

- **默认防重传保护**：任何已记录为 `已同步`（即使后续本地文件被修改、状态显示为 `本地有更新`）或 `等待异地接收` 的文件，在目录扫描与文件夹自动监听时**默认不勾选、绝不自动二次上传**，彻底避免循环同步耗尽额度。
- **手动二次同步**：当确实需要重传某个文件或同步修改后的同名新版本时，只需在上传端列表中**手动勾选该文件**并点击右下角 **开始上传**，即可安全发起二次同步。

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
   - 填入 **Account ID**、**Bucket Name**、**R2 Access Key ID**、**R2 Secret Access Key**、**中转对象前缀**（默认 `sync-relay/`）与 **Cloudflare API Token**。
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
   - 填入与上传端**完全一致**的 `Account ID`、`Bucket Name`、`R2 Access Key ID`、`R2 Secret Access Key`、`Prefix`（如 `sync-relay/`）及 `Cloudflare API Token`。
2. 点击 **测试连接并查额度** 验证通过后点击 **保存设置**。
3. **手动或自动接收**：
   - **手动拉取**：点击右下角 **立即检查并拉取**，下载端会列出 R2 中待接收文件，依次按 64 MiB 分块下载、校验全文件 SHA-256、原子落盘至对应子目录，并自动从 R2 删除已接收对象。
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

执行仓库内置的跨平台构建脚本，将依次运行前端测试、Go 竞态单元测试，并打包 **macOS (`.app`)** 与 **Windows 10 (`windows/amd64` GUI `.exe`)** 双端生产产物：

```bash
bash scripts/build.sh
```

打包完成后，双端产物同时输出在 `build/bin/` 目录下：

- **macOS 应用包**：`build/bin/r2sync.app`（内部可执行文件 `build/bin/r2sync.app/Contents/MacOS/r2sync`，默认 `darwin/arm64`，可通过 `MACOS_PLATFORM=darwin/universal bash scripts/build.sh` 构建通用二进制）
- **Windows 10 桌面端**：`build/bin/r2sync.exe`（`PE32+ executable (GUI) x86-64`，启用 `-H windowsgui` 无黑框控制台窗口、内置高分屏 Per-Monitor DPI v2 Manifest 与 WebView2 自动引导支持）
