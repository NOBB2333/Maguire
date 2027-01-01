---
name: maguire-anti-bot-and-js
description: 为 Maguire 选择采集层级（HTTP / Node.js 24+ 补环境 / Playwright Chromium）、编写带 JS 逆向签名的 .spider 包、设计 Post-Admission 签名或评估 TLS/JA4 指纹伪装与 Patchright 替代方案时使用。
---

# Maguire 三层采集与反爬工程规范

参考完整设计文档：[DOC-Maguire/06-JS-SANDBOX-AND-NODE.md](../../../DOC-Maguire/06-JS-SANDBOX-AND-NODE.md)、[DOC-Maguire/07-ADVANCED-ANTI-BOT-AND-SIGNING.md](../../../DOC-Maguire/07-ADVANCED-ANTI-BOT-AND-SIGNING.md)、[ADR-0018](../../../docs/adr/ADR-0018-node-js-sandbox-adapter.md)。

## 1. 三层采集选型决策树

1. **纯 HTTP（`transportId = "http"`）**：普通 JSON API、静态 HTML、CDN 资源优先走这一层；高密度、最低成本。
2. **HTTP + Node.js 24+ 补环境（`js.node.v1`）**：需要执行扣出来的混淆 JS（签名、Token、轻量 DOM 挑战）时使用。
   - `.spider` 包里只放纯文本 `.js`/`.cjs` 脚本并声明 `manifestVersion: 2`、`requiredCapabilities: ["js.node.v1"]`、`jsBundles[]`；**禁止打包 `node_modules`**，**禁止在插件里 `Process.Start("node")`**。
   - C# 通过 `context.Js.EvaluateAsync<T>(bundleId, input, ct)` 调用宿主常驻沙箱池，自动受 `IResourceGovernor` 的 `ResourceStageKind.JsSandbox` 与 `Spider`/`Run` `maxConcurrency` 管控。
3. **真浏览器 Playwright（`transportId = "playwright"` / `"browser"`）**：必须完整渲染 DOM、Canvas/WebGL 或复杂交互时使用。
   - 仅维护 **Chromium**（无需 Firefox/WebKit）；`ChromiumSandbox = true` 已默认开启。
   - 所有子资源流量强制经 `PlaywrightEgressProxy` 统一计费、限流与 SSRF 拦截。

## 2. 签名时机铁律（Post-Admission Signing）

```text
构造 RequestTarget → 进入限速队列排队 (Admission) → 拿到许可那一毫秒 → 计算时间戳/nonce/签名 → 立刻发包
```

- **同步 C# 签名**：必须使用 `context.Http.SendAsync(target, builder => { /* 限速放行后才执行 */ }, ct)`。
- **异步 Node 签名**：严禁在持有未结束流式 HTTP 响应许可（未 EOF / 未 `Dispose`）时再调 `context.Js`（运行时会立即 fail-closed 抛 `Unsupported` 防死锁）。遇短效签名排队过期再按 `07-ADVANCED-ANTI-BOT-AND-SIGNING.md` 实施 V2 `SendSignedAsync`。
- **HTTP 200 假成功 / 滑块判定**：由各业务爬虫自行在解析层判断（框架不硬编码特定网站的正文规则）。

## 3. 插件禁用红线与远期扩展

- **禁止**在 `.spider` 包里自带原生 TLS 指纹 `.so`/`.dll` 发包库（绕过全局限流、抓包审计，并导致 ALC 无法热卸载）。
- 强 TLS/JA4/HTTP2 指纹站点后续通过宿主级 `adapters/Maguire.Transport.Impersonate` Sidecar（UDS/Named Pipe）扩展，并在 `ISpiderSession` 强绑定「代理 IP + Cookie Jar + TLS Profile + 补环境指纹种子」。
- **Playwright vs Patchright**：默认用微软官方 `Microsoft.Playwright`；仅当单个目标站点明确拦截标准 CDP 特征时，再通过新增 `IPlaywrightBrowserProvider` 适配切换 `Patchright.NET`（Drop-in API 兼容、仅 Chromium）。
