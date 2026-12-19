# 02 · Downloader、RequestExecutor 与状态化 HTTP

## 1. 职责与所有权

Downloader 属于 Worker 的框架基础设施，不属于每个 Spider Package；由 Maguire.Transport.Http 管理 HttpClient 与 SocketsHttpHandler/连接组，Maguire.Runtime 承担固定 RequestExecutor，Maguire.Assets 管理文件资产。ITransport 只是一份契约，具体实现只有框架标准实现与插件特殊实现两类；Playwright、Downloader 库适配属于标准可选 provider。禁止每个 Spider 自建默认连接池、重写 HTTP/TLS、将请求转发到中央 MQ 后再默认回传完整 Response。

```mermaid
flowchart LR
  S[Spider operation] -->|Request or local call| E[RequestExecutor]
  E --> G[Resource governor and session]
  G --> B[Explicit request builder]
  B --> T[Selected transport]
  T --> H[HttpClient / Browser / Special SDK]
  H --> X[Authorized data source]
  T -->|owned response| S
  S -->|result| P[Pipeline]
  S -->|new task| F[Frontier]
```

## 2. 公共请求描述

Method 支持 GET/POST/PUT/PATCH/DELETE/HEAD/自定义；URI、header/query、body(JSON/form/multipart/bytes/reopenable stream/ref)、session ref、source、响应模式(auto/buffer/stream/asset)、timeout/deadline、idempotency/retry policy、transport ID。任意合法 POST 响应可为 JSON 或几 GB 二进制文件；不按 method×MIME 创建 Downloader 子类。流请求体不可重复读时不得自动重试；持久任务用可重新打开的引用或业务输入重建。

```csharp
public interface ITransport
{
    ValueTask<SpiderResponse> SendAsync(PreparedRequest request,
        TransportContext context, CancellationToken ct);
}
```

概念接口：ISpiderClient.SendAsync(RequestSpec,ct)；对于短期签名，SendAsync(RequestTarget, Action<RequestBuilder>,ct)。RequestTarget 先声明授权 source、允许 URI/origin 范围、session、transport，才能资源准入。Action 只能在当前进程当前 Attempt 内存中调用，不进入任务存储。普通业务方法可做异步前置 HTTP，但不能在持有本请求许可时等待嵌套 HTTP；延迟 builder 默认同步，仅构造，不发网络。复杂异步准备在此前完成，必要时重新验证有效期。

## 3. 固定请求执行顺序

1. 校验当前租约、授权目标、deadline、取消及输入；为目标选择 Session/出口/transport。2. 等待实际 request concurrency/rate 许可与必要字节预算（不持有其他请求许可等待）。3. 调用本次显式 builder，或使用现成 RequestSpec；业务显式计算签名，序列化最终签名所需字节，禁止随后改签名覆盖字段；确认实际目标仍匹配已获许可。4. 发送，默认 ResponseHeadersRead；每次物理请求计量，包括重试、合法重定向、Range；并发许可覆盖发送至 body 结束/释放，速率 token 在发送前消费且不因失败退款。参见 08。5. 更新同一授权 Session，返回 owned response，记录脱敏 trace、耗时与错误。6. body 读完/Dispose/取消后释放网络及字节资源，CPU/存储许可只在对应阶段持有；异常路径也释放。7. 可安全重试时重新获取许可、重新构造请求；否则交 Operation 重试或终止。重定向逐跳检查，签名请求默认不自动转发敏感 Header；需要重签时业务显式处理。

不能用 middleware Order 或注入链改变此顺序。轻量全局 Observer 在固定 Request 边界记录等待、发送及 body 生命周期；不修改请求、不持有 response owner；日志/计时固定在边界，不能记录明文 token/签名/敏感 body。业务签名与解密在 Spider 普通方法中；框架不实现网站加密。

## 4. 会话与连接组

连接组键取决于 endpoint/协议、授权作用域、代理/出口身份、TLS 客户端身份、隔离策略，不一律每租户每请求创建 HttpClient。共享 handler 时不得共享不同客户的 CookieContainer；可禁用自动 cookie 并由隔离 SessionManager 显式应用，或按授权会话独占 handler。会话状态按 03 管理；资源计量覆盖代理池、源站配额；禁止以代理或节点扩大绕过源许可。代理信息不下发给不需要的客户端。会话无效要重建或显式失败。

## 5. 内容与资产

小 body 明确上限内 buffer；大 body 流式读取，响应所有权单一；读完才释放下载许可，不能只收到 headers 就释放。AssetRequest 是远程请求；AssetContent 是现有内容，不必再下载。Range 仅服务端支持且表示稳定时使用；POST 文件默认不推断可 Range，重试/续传需业务协议支持。禁止整文件进内存或每阶段复制。S3/Local 由 AssetEngine 调用并记录可恢复引用。见总体第9/10/12章。

## 6. 自定义传输

插件可注册 ITransport（如厂商 SDK），执行前必须声明授权 source、资源消耗及内部子请求预算；支持取消、deadline、响应所有权和错误分类；不得绕过准入。受信插件为开发契约，ALC 非沙箱；不可信插件独立进程/网络限制。自定义实现无法报告内部请求或限制并发时不准进入生产共享资源池。标准实现不因某网站有特殊签名而新增 Transport。

### 复合多请求传输的单主许可移交契约（设计补充）

分段下载器（Range 分片）与浏览器（主文档 + 子资源 + 30x）在单次 `ITransport.SendAsync` 内会发起多个物理 HTTP 请求。为避免 `MaxConcurrency = 1` 时与外层 `RequestExecutor` 的主许可发生自死锁或双重计数：
- `TransportContext` 必须携带真实归属上下文（`TenantId`、`SolutionId`、`SpiderId`、`RunId`）及单次**所有权移交**回调（`TryTakePreAcquiredPrimaryPermit`），不得以非拥有型标记代替所有权移交，也不得硬编码默认租户归属。
- 首条物理请求接管主许可并在响应体结束/释放时立即归还；后续每个分片、子资源与重定向请求均须按顺序独立向 `IResourceGovernor` 重新准入与归还。
- 阶段许可（`Browser` / `Storage` / `File`）与 HTTP 并发许可使用相互独立的计量空间，禁止互相挤占或死锁（见 `08-CONCURRENCY-OPTIONS.md` §4.2）。
- 浏览器、分段下载器与 Webhook 等出站传输均须在连接建立阶段钉扎已校验 IP（防 DNS 重绑定 TOCTOU），拒绝空 DNS、IPv6 ULA（`fc00::/7`）与未授权重定向跳。

## 7. 验收 D02/D04

模拟源校验三个请求独立 headers/method/body/签名、签名过期与重试；POST 大文件 checksum、无 Range 回退、取消/断开/超时释放许可、连接复用与 Cookie 隔离；恶意改变 source 拒绝；所有请求计量与模拟源计数一致；比较原生 HttpClient 与固定执行器 P10，禁止为跑分移除真实限制。
