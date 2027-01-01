# Node.js 补环境与 JS 沙箱实战指南（`Maguire.JsSandbox.Node`）

> **适用版本**：`.NET 11`｜**SDK**：`Maguire.Sdk 1.2.0`｜**Node 运行时要求**：**`Node.js >= 24`（24 LTS+）**｜**设计档案**：[ADR-0018](../docs/adr/ADR-0018-node-js-sandbox-adapter.md)  
> 本章给出 **当前到底做到什么程度**、**如何写和测两种 `.spider` 包**、**为什么 `Playwright` 也应纳入同一套能力标记**，以及 **V1 的真实边界**。

---

## 一、当前落地进度全景（实事求是）

| 能力模块 | 状态 | 落点 / 证据 |
|---|---|---|
| **独立第 31 个工程 `Maguire.JsSandbox.Node`** | 已完成 | `adapters/Maguire.JsSandbox.Node/`（零外部 NuGet 依赖，纯 BCL + Node 内置管道） |
| **Node.js >= 24 启动探测与 `--permission` 握手** | 已完成 | `NodeJsSandbox.ProbeNodeRuntime`（校验 `major >= 24` + 真实 Runner 空 stdin 握手） |
| **单次隔离 Node 子进程 + 4B 大端 JSON 管道** | 已完成 | `NodeProcessWorker.cs` + `JsFrameCodec.cs`（`BoundedMemoryStream` 限额）+ `runner/maguire-js-runner.mjs` |
| **环境变量清洗 + `--max-old-space-size` + `--allow-fs-read`** | 已完成 | 不透传数据库/API Key/主密钥；`realpathSync` + canonical 路径 fail-closed；禁 `*`/`?` |
| **`manifestVersion: 2` + `requiredCapabilities` + `jsBundles`** | 已完成 | `SpiderPackageManifest.cs` + `SpiderPackageJsValidator.cs`（打包自动写 `sha256`，旧宿主拒载） |
| **Worker 能力过滤与 `GET /v1/capabilities`** | 已完成 | `CollectibleAlcPluginLoader.ListExecutableLoaded()` / `AcquireExecutionLease`；开启时 `/v1/capabilities` 动态返回 `"js-sandbox"` |
| **SDK `context.Js.EvaluateAsync` + 满载合作等待** | 已完成 | `SpiderJsClient.cs`（`Busy` 自动退避等待，继承 Attempt `CancellationToken`） |
| **ALC ↔ JS 生命周期原子化与残留定时器回收** | 已完成 | `_lifecycleGate` 先注册 JS 再发布 ALC 槽位；并发 `UnloadAsync` 等待同一 `UnloadCompletion`；`setInterval` 100ms 宽限后强杀并确认退出 |
| **2 个合成 JS 挑战 `.spider` 示例包** | 已完成 | `Maguire.Platform/samples/Maguire.Spiders.JsPureSign` 与 `JsDomChallenge` |
| **单元测试 / 契约测试 / 故障测试 / E2E** | 已完成 | `tests/Maguire.Tests.Unit/JsSandbox/NodeJsSandboxTests.cs`（Unit 314 / Contract 16 / Fault 64 + SQLite E2E） |
| **`Maguire.Platform` 前端展示 `requiredCapabilities` / JS 槽位** | **已完成** | `views/spiders/index.vue`（能力徽标 + JS Bundle 清单）、`RuntimesPanel.vue` 与 `views/cluster/index.vue`（Node 24+ 实时槽位与 Playwright 状态卡片） |
| **`Playwright` 强制能力标记（`transport.playwright.v1`）** | **已完成** | `RuntimeCapabilityNames.PlaywrightV1` + `HostCapabilityProvider` 启动非阻塞探测 Chromium 并接入 `ListExecutableLoaded()` / `AcquireExecutionLease` / `/v1/capabilities` |
| **`maguire dev` / `test` 接入 `NodeJsSandbox` 与 `js/` 热重载** | **已完成** | `SpiderDevHostOptions.JsSandbox` + `IncrementalWatchReloader` 监听 `js/**/*.{js,cjs,mjs,json}` + CLI `--enable-js-sandbox` |
| **`SendSignedAsync`（准入后异步签名）** | **V2 规划** | 针对短 TTL / 一次性 nonce 重试重签 |
| **异构集群能力感知分片路由** | **V2 规划** | V1 要求参与 JS 任务的同构分片 Host 均安装 Node 24+ 并开启 `--enable-js-sandbox` |
| **OS 级强隔离（netns 禁网 / cgroup v2 / JobObject）** | **部署层责任** | Node `--permission` 不限制出站网络和原生 Buffer，不可信脚本必须在容器/OS 层隔离 |

---

## 二、为什么只用 Node.js 24+（而不是 `isolated-vm` / QuickJS / Deno）

- **不选 `isolated-vm`**：维护停滞、与 V8 ABI 强耦合，宿主内崩溃或 OOM 会连带拖垮同进程其他任务。
- **不选 QuickJS / Deno**：多套 JS 引擎增加打包与调试成本，真实生态（CommonJS/ESM、npm 打包器、补环境工具）基本围绕 Node。
- **只选标准 `Node.js 24 LTS+`**：
  - 开发机装 Node + npm，复杂依赖在 `js-src/` 打包为无 `node_modules` 的单文件 `bundle.cjs`；
  - 采集服务器只需装一个 `node >= 24`，**不需要在服务器上 `npm install`**；
  - 每次调用跑在独立短命子进程里（实测端到端冷启动 ~100–210 ms），退出即释放内存，零状态污染。

---

## 三、两种标准 `.spider` 开发模式（带真实示例）

### 场景 A：零构建纯 JS（无 `npm`、无打包器）

示例：`Maguire.Platform/samples/Maguire.Spiders.JsPureSign`

```text
Maguire.Spiders.JsPureSign/
├── JsPureSignSpider.cs          # 调用 context.Js.EvaluateAsync<JsSignPayload>("sign", ...)
├── spider.json                  # manifestVersion: 2 + requiredCapabilities: ["js.node.v1"]
├── js/sign/
│   ├── env.js                   # 轻量全局环境桩（Object.defineProperty 定义 navigator 等）
│   └── sign.js                  # CommonJS 导出 module.exports.sign
├── schemas/{config.json, datasets.json}
└── docs/README.md
```

关键 `spider.json` 片段：

```json
{
  "manifestVersion": 2,
  "requiredCapabilities": ["js.node.v1"],
  "jsBundles": [
    {
      "id": "sign",
      "root": "js/sign",
      "entry": "js/sign/sign.js",
      "export": "sign",
      "format": "commonjs",
      "envProfile": "js.node.v1",
      "timeoutMs": 500,
      "memoryLimitMb": 128
    }
  ]
}
```

> **Node 24/25 小坑提示**：`globalThis.navigator` 是只读 getter，环境桩必须用 `Object.defineProperty(globalThis, "navigator", { value: ..., configurable: true, writable: true })` 覆盖，不能直接 `globalThis.navigator = ...`。

### 场景 B：本地 `js-src/` 打包成零 `node_modules` 单文件

示例：`Maguire.Platform/samples/Maguire.Spiders.JsDomChallenge`

```text
Maguire.Spiders.JsDomChallenge/
├── JsDomChallengeSpider.cs
├── spider.json
├── js-src/                      # 开发机本地构建（不打进 .spider！）
│   ├── package.json
│   ├── build.mjs                # 打包输出到 ../js/challenge/bundle.cjs
│   └── src/dom-shim.js          # EventTarget->Node->Element->HTMLElement->HTMLCanvasElement + WeakMap [native code]
├── js/challenge/
│   └── bundle.cjs               # 打包产物（打进 .spider，禁止包含 node_modules/）
├── schemas/{config.json, datasets.json}
└── docs/README.md
```

---

## 四、Playwright 是否也应该在包上显式声明能力？

**结论：应该，而且应复用同一套 `manifestVersion: 2` + `requiredCapabilities` 契约，而不是另起一套字段。**

现状与统一方案（**已完成**）：
- `spider.json` 里的 `capabilities`（V1 字段）仅作**说明性信息**，不阻止无能力节点抢单。
- `manifestVersion: 2` 的 `requiredCapabilities` 是**强制能力门禁**，现已统一支持：
  - `js.node.v1`：需要可用 Node.js 24+ 沙箱（由 `NodeJsSandbox` 握手探测后发布）
  - `transport.playwright.v1`：需要可用 Chromium 二进制（由 `HostCapabilityProvider` 在后台非阻塞调用 `PlaywrightBrowserTransport.ProbeBrowserAvailabilityAsync` 后缓存发布，并同步上报进 `GET /v1/capabilities` 与 `CollectibleAlcPluginLoader.ListExecutableLoaded()` / `AcquireExecutionLease`）
  - `http` / `downloader`：纯 BCL 内置能力，默认所有 Worker 均具备

---

## 五、直接可执行的验证与测试命令

### 1. 运行 JS 沙箱单元测试（含 8 并发争抢 2 槽、死循环超时、`setInterval` 残留、symlink 逃逸、权限拒绝）

```bash
cd Maguire.Framework
dotnet test tests/Maguire.Tests.Unit/Maguire.Tests.Unit.csproj -c Release --filter "FullyQualifiedName~NodeJsSandboxTests"
```

### 2. 启动带 Node 沙箱的 `Maguire.Host`

```bash
# CLI 参数
dotnet host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll \
  --role All --storage Postgres --connection "<PG_CONN>" \
  --enable-js-sandbox \
  ...

# 或环境变量
MAGUIRE_JS_SANDBOX_ENABLED=true
```

检查能力是否已启用（`features` 中包含 `"js-sandbox"`）：

```bash
curl -H "Authorization: Bearer <API_KEY>" http://127.0.0.1:5080/v1/capabilities
```

### 3. 打包 `.spider`（会自动校验 `js/`、拒绝 `node_modules/` 与 symlink、自动计算并写入 `sha256`）

```bash
dotnet host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll pack \
  --project ../Maguire.Platform/samples/Maguire.Spiders.JsPureSign/Maguire.Spiders.JsPureSign.csproj \
  -c Release --output ../Maguire.Platform/samples/dist

dotnet host/Maguire.Host/bin/Release/net11.0/Maguire.Host.dll pack \
  --project ../Maguire.Platform/samples/Maguire.Spiders.JsDomChallenge/Maguire.Spiders.JsDomChallenge.csproj \
  -c Release --output ../Maguire.Platform/samples/dist
```

### 4. 上传激活并调用示例包

```bash
# 上传并激活
curl -X POST http://127.0.0.1:5080/v1/spiders \
  -H "Authorization: Bearer <API_KEY>" -H "Content-Type: application/json" \
  -d '{"sourcePath":"/abs/path/maguire.samples.js-pure-sign-1.0.0.spider","activate":true}'

# 单次调用 js-pure-sign
curl -X POST http://127.0.0.1:5080/v1/spiders/js-pure-sign/operations/sign.verify/invoke \
  -H "Authorization: Bearer <API_KEY>" -H "Content-Type: application/json" \
  -d '{"input":{"path":"/api/v1/items","nonce":"demo1","timestampMs":1700000000000},"waitTimeoutMs":5000}'

# 单次调用 js-dom-challenge
curl -X POST http://127.0.0.1:5080/v1/spiders/js-dom-challenge/operations/challenge.verify/invoke \
  -H "Authorization: Bearer <API_KEY>" -H "Content-Type: application/json" \
  -d '{"input":{"nonce":"dom1","timestampMs":1700000000000},"waitTimeoutMs":5000}'
```

---

## 六、安全与生产部署边界（必读）

1. **绝不传真实 `Cookie` / `HttpOnly` 凭据进 JS**，也绝不持有全局 HTTP 配额槽位去等待 JS 进程。
2. **V1 仅用于同构集群 + 可信/已审核脚本**：
   - 所有参与 JS 任务分片的 Worker Host 必须统一安装 Node 24+ 并开启 `--enable-js-sandbox`。
   - Node 的 `--permission` 只是纵深防御，**不阻止出站 socket 或原生 Buffer 分配**；若执行外部不可信脚本，必须在容器/OS 层落实禁网（netns）、内存硬顶（cgroup v2 / JobObject）、低权限用户与父死子灭。
3. **本示例包仅做合成算法与内存 DOM 自检**，不包含任何针对第三方商业站点的绕过脚本。
