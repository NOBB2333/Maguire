# 07 · 高级反爬、签名时机、TLS 指纹与容器部署备忘

> 本文记录已对齐的企业级演进设计与技术选型备忘，不重复改动主 `README.md`。当前 **V1 默认链路**保持「HTTP → Node.js 24+ 补环境 → Microsoft.Playwright（Chromium）」，以下能力按业务实际触发条件分阶段启用。

---

## 一、Post-Admission 签名时机铁律（为什么必须“拿到许可后再算签名”）

### 1. 正确的企业级执行顺序

```text
Worker 领到任务 (Task + 初始入参)
  → 构造 RequestTarget（只含目标域名/来源/授权范围，此时不算签名）
  → 进入 ResourceGovernor 全局/商户/域名/Spider 限速队列排队 (Admission)
  → 拿到发送许可 (Permit) 的那一毫秒
  → 执行 Post-Admission 回调计算时间戳/nonce/签名   <-- 签名必须在这里！
  → 立即发包到目标站点
```

**为什么不能“进方法第 1 行就先算好签名，再调 `SendAsync`”？**
- 当目标域名或 Spider 正处于限速排队（例如 `0.5 req/s`，前面排了 10 个任务）时，`SendAsync` 会在框架的限速器里等待 10–20 秒才真正发包。
- 很多站点规定 `timestamp + nonce + sign` 有效期仅 **3–5 秒**；提前算好的签名等到真正发出时已经过期。
- 同样，发生重试（Retry）时也必须重新进入 `Admission → 算新签名 → 发包`，不能复用旧签名的 `nonce`。

### 2. 当前状态与 V2 `SendSignedAsync` 规划

- **已实现（同步 C# 签名）**：`ISpiderClient.SendAsync(target, Action<RequestBuilder> configureAfterAdmission, ct)` 已在 `RequestExecutor` 拿到 HTTP Permit 后才执行回调。
- **V2 待实现（异步 Node.js 签名 `SendSignedAsync`）**：
  - 签名：`ValueTask<SpiderResponse> SendSignedAsync(RequestTarget target, Func<RequestBuilder, CancellationToken, ValueTask> configureAfterAdmissionAsync, CancellationToken ct = default)`。
  - **关键设计约束（避免复发 P1-02 死锁）**：
    1. 不在持有一个 HTTP `MaxConcurrency=1` Permit 的同时再去阻塞申请另一个会抢同一配额池的 JS Permit；必须采用**联合准入**或**独立 JS 准入阶段 + 超时熔断（建议 ≤500ms）**。
    2. 回调内禁止嵌套发起 HTTP 请求（fail-closed 报错）。
    3. 每次重试都重新回调算签名与 `nonce`。

---

## 二、TLS / JA4 / HTTP2 指纹伪装外挂 `ITransport`（按目标站点引入）

### 1. 它解决什么问题

- 修改 `User-Agent` / 请求头只改变 HTTP 应用层字段；
- 目标站强风控在 **HTTPS 握手阶段** 会提取 **TLS 指纹（JA3/JA4）与 HTTP/2 SETTINGS 帧序**。如果补环境脚本声称自己是 Chrome，而发包用的是 .NET `SocketsHttpHandler`，两端特征不一致会被直接拦截。

### 2. 推荐接入方式（不手搓 TLS，不破坏底座管控）

- 在 `adapters/` 下新增可选外挂适配器 `Maguire.Transport.Impersonate`（注册 `transportId = "impersonate"`）。
- 底层由宿主统一托管常驻 Sidecar（Rust `rquest` / Go `CycleTLS` / `libcurl-impersonate`），通过本地 Unix Domain Socket（Linux/macOS）或 Named Pipe（Windows）长连接通信，**绝不允许 `.spider` 包自己带原生 `.so`/`.dll` 发包**（否则绕过全局限流、SSRF 拦截、180 天抓包审计，并导致 ALC 无法热卸载）。
- 同一个 `ISpiderSession` 强绑定**身份四件套**：出口代理 IP + Cookie Jar + TLS Profile（如 `chrome_131_win11`）+ JS 补环境设备指纹种子。

---

## 三、`Microsoft.Playwright` vs `Patchright.NET` 选型与平滑切换

| 维度 | `Microsoft.Playwright`（当前默认） | `Patchright.NET` |
|---|---|---|
| 维护方 | 微软官方团队，与 Chromium 发版同步 | 社区移植（跟踪上游 `patchright`），NuGet 发版偶有滞后 |
| 浏览器范围 | Chromium / Firefox / WebKit | **仅 Chromium**（补丁针对 CDP/Chromium 泄漏） |
| 抗自动化检测 | 标准特征（`navigator.webdriver` / CDP 痕迹易被强风控识别） | 移除 `Runtime.enable` 等常见自动化标记，过常规 Turnstile/滑块更稳 |
| API 兼容性 | 基准标准 | **高（Drop-in 替代定位）**，选择器/Page/Context API 基本兼容，仅底层 CDP 细节偶有版本差异 |

**建议策略**：
- **现阶段继续使用 `Microsoft.Playwright`（已显式开启 `ChromiumSandbox = true`）**，仅维护 Chromium，不必装 Firefox / WebKit。
- **未来需要切换时成本极低**：业务 `.spider` 包只依赖 `transportId = "playwright"` 和 `ISpiderClient`，底层替换只需新增一个实现 `IPlaywrightBrowserProvider` 的适配包（或在 `Maguire.Transport.Playwright` 中替换 NuGet 包），不会波及上层爬虫包与配额代理层。

### 本地开发 vs 生产浏览器版本（及共享实例机制）

- `Microsoft.Playwright` 默认绑定精确 Chromium revision（当前 `1.66.0` → `1259`）。
- **已支持显式指定可执行文件**：`Maguire.Host` 提供 `--playwright-executable` / `MAGUIRE_PLAYWRIGHT_EXECUTABLE` / `Playwright:ExecutablePath`（在 `HostConfigurationLoader.cs` 与 `HostWiring.cs` 接入 `PlaywrightTransportOptions.ExecutablePath`）。本地开发可直接指向已安装的 `Google Chrome for Testing` 或系统 `/usr/bin/google-chrome`，无需为单个插件重复装全套浏览器；生产环境仍推荐固定单一 Chromium revision。
- **单实例共享（不是每个任务开一个浏览器）**：每个 `Maguire.Host` 进程仅懒启动 **1 个共享 `IBrowser` 主进程**（`ChromiumPlaywrightBrowserProvider`），并发任务与不同爬虫包各自创建轻量的隔离 **`IBrowserContext`**（独立 Cookie/存储/出口代理凭据，阻断下载、ServiceWorker 与 WebSocket）。运行期间可通过 `/v1/resources/snapshot` 的 `totalBrowserProcessCount` 与 `browserSessions` 核实；本机 macOS（`chromium-1254`）与 NucBox Linux（`/usr/bin/google-chrome`）均已实测跨 `browser-snapshot` / `browser-dynamic-probe` 双包并发通过且每节点仅 1 个浏览器主进程。

---

## 四、统一部署与轻量容器运行时（Docker Desktop 替代：Kiri）

- **统一的是 `Maguire.Framework` 多机 Worker 节点**（`Maguire.Platform` 控制面通常只需部署 1 套）。
- 现阶段所有 Worker 节点采用相同环境（.NET 11 + Node 24+ + 按需 Chromium）最省心；等节点规模达到十几台且浏览器内存开销明显时，再拆分「纯 HTTP 节点」与「高内存浏览器节点」并引入能力感知分片路由。
- **本地开发不想开 Docker Desktop？** 可直接使用 Rust 编写的 **Kiri**（兼容标准 `docker` / `docker compose` API，常驻内存 ~15MB、空闲 60s 自动休眠），用来拉起 PostgreSQL / Redis 真实联调容器，无需常驻高内存虚拟机。

---

## 五、OpenAPI 客户限流与 Redis / PG 双轨策略

- **`Maguire.Framework` 集群并发令牌协调**：已有完整 `Maguire.Coordination.Redis` 适配器（基于 Lua 原子脚本、Redis 服务端 `TIME` 与 `FLUSHDB` 冻结恢复），可选启用；中小规模用 PostgreSQL 即可，高并发多 Worker 节点时切到 Redis。
- **`Maguire.Platform` 外部 OpenAPI 客户 RPM 限流**：当前默认采用 PostgreSQL `mg_quota_usage`（`period_kind = "rpm"`）原子条件更新，**多副本部署同样严格一致，且零额外组件依赖**。
- 当外部 OpenAPI 流量增长到数据库分钟桶行竞争影响 P95/P99 延迟时，启用可选的 Redis Lua 固定分钟桶限流器（`RedisMaguireRpmLimiter` / `IMaguireRpmLimiter`，与 PostgreSQL `mg_quota_usage` 严格同语义；日/月计费配额与调用明细仍以 PostgreSQL 为权威账本），未启用 Redis 时自动无缝回落至 PostgreSQL。

---

## 六、关键架构问答实录（已拍板口径）

### 1. 多跳依赖抓取（如高考「学校 → 分数 → 专业」）如何编排？
- **禁止**手动把几千个学校导出来塞进一个大 JSON 再注入。
- 正确模式是 **Frontier 多跳任务扇出（Task Fan-out）**：父操作拉取学校列表后，边调用 `EmitResultAsync(school)` 入库，边在循环内调用 `ctx.EmitOperationAsync("scores.fetch", new { schoolId, name })` 直接将子任务持久写入队列；子任务再按需继续扇出 `majors.fetch`。全异步、分布式并发、断点续传、单条失败独立重试。

### 2. HTTP 200 假成功 / 滑块页由谁判定？
- 很多网站拦爬虫故意返回 `HTTP 200 OK`，正文却是滑块验证页、Cloudflare 质询 HTML、登录跳转或错误文案。
- **已拍板口径**：各站点返回千奇百怪，**框架层不内置通用正文判定/业务熔断器**，由各个业务 `.spider` 包在解析层自行校验并决定重试、降速或丢弃。

### 3. OS 级不可信脚本沙箱（gVisor / 每插件独立容器）有没有必要？
- **内部工程师写包 + 审核发布**：不需要重型隔离，现有 Node 24+ 子进程 + Permission Model + `ChromiumSandbox = true` + 常规资源限制即可。
- 仅当未来业务转型为“允许外部陌生用户上传任意 C#/JS 代码到平台执行”时，才必须引入 gVisor / Firecracker / 独立容器隔离。

### 4. Spider 中文显示名（`DisplayName`）全链路规范
- C# 类特性：`[Spider("weather-forecast", DisplayName = "天气预报采集")]`（源生成器写入 `SpiderDefinition.Metadata["displayName"]`，零破坏兼容旧包）。
- 包清单：`spider.json` 的 `spiders[]` 支持可选 `"displayName"`；`/v1/spiders` 返回按 `spiderId` 映射的 `spiderDisplayNames`（支持单包多 Spider，缺失时从已加载元数据回退读取）。
- Platform 控制台通过共享 `useSpiderDisplayNames` 缓存并统一主显中文名、副显等宽 `spiderId`（未填写时回退显示 `spiderId`）。

### 5. 本地 `gold-quote` / `weather` 报 `198.18.x.x is blocked by EndpointSecurityPolicy` 怎么解？
- 本机代理软件（Clash/Mihomo/Surge 等）的 **TUN Fake-IP 模式** 将公网域名解析进了 RFC 6890 保留网段 `198.18.0.0/15`，触发了框架 SSRF 防护。
- 将目标域名加入代理软件的 `fake-ip-filter` 直连白名单，或关闭 TUN 改用显式 HTTP 代理端口即可；**禁止全局关闭 `EndpointSecurityPolicy`**。

### 6. Kiri 轻量容器拉镜像遇到 `docker-credential-desktop` 报错
- 若本机残留旧 Docker Desktop 的 `~/.docker/config.json`，临时传入 `DOCKER_HOST=unix:///Users/wong/.kiri/run/docker.sock` 与空配置的 `DOCKER_CONFIG=/tmp/kiri-nocreds` 即可拉取公共镜像跑真 Redis / PG16 集成测试。
