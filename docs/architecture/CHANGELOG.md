# 架构演进变更记录与证据范围

Maguire（马奎尔）基于历史迭代文档包逐项修订，完整继承底层与业务设计基线，不是另起炉灶。本文档包为唯一执行基线；旧版本不再单独作为规范。

| 事项 | 上一版设计 | Maguire 当前基线 |
|---|---|---|
| 项目命名 | Crawler V7 | Maguire（马奎尔），去掉版本号后缀；工程、程序集与公开 SDK 统一以 `Maguire.*` / `Spider*` 命名 |
| Middleware | 删除通用链，固定观测 | 保留轻量全局执行观测（Observer），仅 Run/Task Attempt/Request 三个执行边界；不提供 next、顺序链、插件加载或业务拦截 |
| 观测身份 | 基础日志/指标 | 明确 Tenant/Solution/Spider/Version/Run/Task/Attempt/Request/Worker 关联；区分墙钟总耗时、排队/资源等待、执行时间 |
| 日志 | ILogger/OTel | ILogger + LoggerMessage 基线；Serilog 指定唯一正式 provider，通过有界缓冲、脱敏、卸载、性能测试后锁定版本与 sink；OTel 标准观测 |
| 全局限流 | 资源引擎、跨节点 grant | 明确全局、租户、Solution、Spider、Run 的层级硬上限及 Source/Domain/IP/Worker 横切约束；并发许可与速率 token 分离 |
| 多维控制 | CPU/字节/磁盘等预算 | 分阶段许可获取、持有、释放及嵌套调用/流式重叠语义；补充等待原因和动态降额协议 |
| 图示 | 文档内简图 | 完整架构、层级配额、阶段资源三张 SVG/PNG 与可编辑 DOT 源码 |
| 验收 | D01–D10 | D04 改为无业务 Middleware；D08 强化资源授权故障验证；新增 D11 观测与日志门禁 |
| 工程 | 30+6 | 不变；Observer 在 Runtime/Observability，provider 装配在 Hosting，Resource Engine 在 Scheduling，禁止新增重复工程 |
| 规范盲区回补（2026-12-19） | 原初版设计未细化跨组件边界与双仓运维契约 | 依据 Codex R1–R9 与 `ADR-0008`–`ADR-0015` 提炼 10 项架构级遗漏回补至 `TECHNICAL-SPEC.md` 及 `docs/design/01,02,03,05,08,09,10`（排除纯实现失误）：单主许可移交与 Stage 分桶、Outbox 多订阅+`claim_epoch`+权威租户源、`SecretRef` Vault 托管与可信回调 Origin、重试多源保守交集、四元围栏+ABA+锁后时钟重验、规范资源作用域键语法、页级格式版本头与不可变对象原子指针发布、Platform Webhook/Migration/UTC 微秒精度/严格 JSON/部署预留契约、插件噪声与双端限额对齐、确定性双仓打包/MTP 过滤/fail-closed 轮询/MQ 缺 ID 直进 DLQ/Host 配置优先级与 gRPC 数据面口径 |

## 继续保留的决定

标准 C# Spider Project、DLL Package、Manifest 仅描述；不做无代码 Spider、插件市场、强制签名绑定；业务显式签名与解密；实际准入后构造临时签名；任务保存业务输入与稳定执行 ID；Downloader 属于 Worker，Result/Pipeline 独立分支。旧版本完整排空允许必要派生；云端专用开发 Worker 复用 SSH/IDE；Natasha 优先候选、ALC 基线、McMaster 对照；动态插件 JIT，AOT 不强制。Framework 30 工程、Platform 独立 6 工程、七大引擎、三级 Frontier、所有 WP00–WP11 与原有 F/W/P/R 编号保留；原版/修复版 DotnetSpider/最简等价/本框架对比，不以微基准冒充业务收益。

## 证据及未验证事项

直接读取了历史设计文档及随附 first-principles Skill；其原始附属参考文件未恢复。DotnetSpider 固定 SHA 审核沿用历史记录，本次未复核全部源码。本基线核对 Serilog/Hosting/Async sink、.NET ALC/AOT、PG/Npgsql、HTTP、Cronos、RabbitMQ、部分解析和存储候选上游资料（见技术栈审核）；Serilog 版本、兼容性、缓冲模式及性能仍须实测。MinIO 公开上游仓库归档，降为既有部署/对照候选。所有运行时、插件、网络、集群及性能测试 NOT_RUN；本文档包不是实现。图示数值为解释用示例，不是实测或生产推荐值。D11 中性能阈值是挑战值，观测隔离与数据正确性为硬门槛。
