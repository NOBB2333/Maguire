# 11 · 全局执行观测、日志与性能测量

**状态：建设规范，未实现。** 对应 D11、R14、P10、P14。详见 [04 Middleware 裁决](04-MIDDLEWARE-DECISION.md)。此模块不拥有任务状态、网络许可或业务调用权。

## 1. 技术裁决与工程位置

MUST：统一 `Microsoft.Extensions.Logging.ILogger`、`LoggerMessageAttribute`（热路径的固定日志模板）、`System.Diagnostics.ActivitySource`、`System.Diagnostics.Metrics.Meter`、OpenTelemetry .NET；正式 Host 使用 Serilog 作为唯一默认 provider（所有者指定）；标准 provider 仅用于对照/开发诊断，不作为另一套产品日志栈。业务 Spider 不直接引用日志 provider。`Maguire.Runtime/Observability` 实现固定观测，`Maguire.Hosting` 装配输出/OTel provider，其他工程使用 Abstractions 中最小观测契约或 BCL/标准 ILogger；不改变原有 ProjectReference 矩阵。不新增 Middleware、Logging、Telemetry csproj。

MUST：Serilog、Serilog.Extensions.Hosting，按需 Serilog.Sinks.Console / Serilog.Sinks.File / Serilog.Sinks.Async（仅通过有界语义验收的输出路径）。不强制 Seq、ELK 或额外日志后端；部署已有采集器可复用。ZLogger、ZeroLog、NLog 与标准 provider 仅用于隔离对照，不进入生产白名单；不得擅自改换 Serilog。Serilog 特有 API 不进入 SDK；禁止把特有 API 跑分冒充标准 ILogger 路径。选择依据是成熟结构化字段、宿主集成、日志输出生态和维护成本，不是已经证明最快。版本、许可、兼容性、缓冲模式、维护状态、实际输出语义由 WP00 锁定。OpenTelemetry 是观测协议及工具链，不替代持久业务状态。默认不引入额外商业日志存储；现有 OTLP Collector/日志基础设施可接入。

上游依据（用于验证而不是已通过测试）：[Microsoft 高性能日志](https://learn.microsoft.com/dotnet/core/extensions/logging/high-performance-logging)、[LoggerMessage 源生成](https://learn.microsoft.com/dotnet/core/extensions/logger-message-generator)、[Serilog](https://github.com/serilog/serilog)、[Hosting 集成](https://github.com/serilog/serilog-extensions-hosting)、[Async sink](https://github.com/serilog/serilog-sinks-async)、[Async sink 源码](https://github.com/serilog/serilog-sinks-async/blob/dev/src/Serilog.Sinks.Async/Sinks/Async/BackgroundWorkerSink.cs)、[OpenTelemetry .NET](https://opentelemetry.io/docs/languages/dotnet/)、[Trace 与日志关联](https://opentelemetry.io/docs/languages/dotnet/logs/correlation/)。Serilog.Sinks.Async 上游说明默认满队列时丢弃且提供 DroppedMessagesCount；这仅证明条数有界，不证明字节或完整内存有界。MUST 验证固定版本的缓冲、丢弃与关闭行为。默认不设 blockWhenFull=true；若普通诊断丢弃，计数并独立限频告警。

## 2. 观测边界与接口

固定执行器负责计时与状态提交；Observer 只接收不可变快照。以下是语义示例，不是已编译 API：

```csharp
internal interface IExecutionObserver
{
    void OnStarted(in ExecutionInfo info);
    void OnCompleted(in ExecutionOutcome outcome);
}
```

可采用更少的直接内部方法；不要求为每个阶段 new scope 对象、建立委托链或 DI resolve。OnStarted/OnCompleted 在明确边界各调用一次（进程崩溃可能缺失完成通知，由 durable 状态纠正，不能靠日志推定成功）。业务异常不被 observer 覆盖；独立捕获 observer 异常，累计计数并限频报告，不递归写失败日志。不得提供 `next`、短路、修改请求/结果、调用业务方法、任意插件注册或排序。标准 logger/metrics/tracer 是否启用由 Host 配置。日志/Trace 关闭不影响任务、资源记账及审计。

| 边界 | Start | Complete | 指标口径 |
|---|---|---|---|
| Run | 权威 Run 接受/启动事件，记录 UTC | durable 终态提交，跨节点重建 | 墙钟总耗时（接受至终态）、运行期、暂停期分开；不累加各 Task 作为 Run 耗时 |
| Task Attempt | lease 后实际开始执行（含必要资源等待） | 完成/失败/取消或 lease 丢失事实 | ready 等待、lease 到开始、执行 elapsed、重试/暂停等待、提交等待分别记录 |
| Request | 发起一次物理请求的准入意图 | body 完成/失败/取消/Dispose | admission wait、连接与 headers（可得时）、body 读取、bytes、status/error、完整 in-flight 时间；重试/redirect/Range 独立计量 |

请求许可等到 body 结束才释放；解析与流式读取可重叠，子阶段耗时不简单相加。单机 elapsed 用 `Stopwatch.GetTimestamp/GetElapsedTime`；跨节点总时间用权威 UTC 事件，记录时钟误差，不跨机器相减 Stopwatch。区分 Task lease、Attempt、Run 及 HTTP 传输，不把 200 当业务成功。业务签名/解密由 Spider 普通方法执行，观测只记时间及结果类别，不采集秘密。监控事件允许采样，durable 状态计数与配额不得采样。

## 3. 关联身份与多 Spider 隔离

统一字段：`tenant_id`, `solution_id`, `spider_id`, `spider_version`, `run_id`, `task_id`, `attempt`, `request_id`, `worker_id`, `worker_incarnation`, `trace_id`, `span_id`, `stage`, `outcome`, `duration_ms`, `wait_reason`, `policy_revision`。没有对应身份的层级留空，不伪造 ID。日志由框架绑定上下文，插件只记录业务必要信息；不使用全局静态可变上下文，异步并发和子任务不得串租户。日志/Trace 保持关联，但不持有插件 Type、委托、DTO、Response、异常对象的长生命周期引用；跨卸载边界先转为已脱敏的 BCL/宿主快照。异常只保留安全错误类别/必要堆栈，不能在后台队列捕获整个插件上下文。

- Metrics：默认低基数维度 role/pool/stage/outcome/wait_reason/source class；RunId/TaskId/URL/商品号/任意 tenant ID 不作 Prometheus 标签。按 Spider/客户查询由权威读模型和日志/Trace 过滤实现。
- 日志：结构化字段、分级、按租户/Spider/Run/Task/Attempt/时间范围查；管理平台按权限接入，不开放任意跨租户日志查询；API 返回脱敏错误摘要及 trace reference，不强制自建日志搜索引擎。
- Trace：ActivitySource、W3C trace context，跨控制、Worker、外部交付传递受控上下文；采样和高错误率限额；跨进程必要身份随任务/事件持久化，不传完整 Activity。
- 等待原因：GlobalLimit/TenantLimit/SolutionLimit/SpiderLimit/RunLimit/SourceLimit/DomainLimit/IpLimit/WorkerCapacity/RateLimit/ByteBudget/StorageBackpressure/Paused/GrantUnavailable；可记录多约束但给出主因。此项用于解释，不作为授权依据。

## 4. 日志异步输出、背压和保留

Host 配置示例（字段为拟议契约）：`Logging:Provider=Serilog`、`QueueCapacity=8192`、`MaxEventBytes=8192`、`MaxBufferedBytes=67108864`、`FlushTimeoutMs=3000`；以上是可测起点而非生产建议。所有异步队列按条数与估算/编码字节预算限制，固定字段白名单、最大字段长度/集合深度、最大堆栈与事件大小；Serilog Async 的 bufferSize 只控制事件数量，不能直接宣称 MaxBufferedBytes 已满足。选择单一有界队列：优先在进入异步 sink 之前限制宿主快照及最大事件大小，记录事件体积上界（对象开销和 sink 内部内存另测）；若需要严格编码字节上限则使用单一有界宿主输出桥，实际字节记账，禁止再套无限队列。禁止 plugin DTO/Type/Exception 实例跨异步边界，异常先脱敏转为文本；禁止任意解构。配置校验禁止无限扩容；正常路径不等待网络 sink，队列满优先丢低优先级诊断并计数，错误日志可采用有界独立保留与限频 fallback（仍非无限、不保证任意故障下每条日志都保存）。应避免将同一日志无意重复写入多个 provider。不可用的 collector、磁盘满、慢 sink、异常日志格式、关闭超时均有明确降级策略；shutdown 尽力有限 flush，不能无限阻塞 Worker 排空。

MUST NOT：每请求同步写数据库/网络日志、无界队列、每日志一 Task.Run、未脱敏 HTTP body/headers、明文凭据、无限堆栈、将任务 ID 全量加进指标标签、将日志事件作为任务完成或配额归还凭证、强制所有 Spider 打 debug 日志。状态、业务结果、审计和可靠业务通知仍由权威存储及 outbox 负责，普通日志可丢，业务事实不可因此丢失。

## 5. D11 验收（与 10 实施矩阵一致）

硬门槛：至少 100 个 Spider/多个租户，4 Worker，混合成功/异常/取消/重试/暂停，验证身份无串用、业务完成事实和配额计数不受采样影响；观测开/关输出集合与准入决策等价；模拟 observer 抛异常、日志出口不可达、慢磁盘、队列饱和，实际缓冲不超过配置上限且有丢弃计数，Worker 可完成、排空；检测插件卸载后日志引用及 PDB/异常路径，检查秘密/高基数字段；每个正常结束的 Attempt/Request 有唯一终结计量，崩溃可由权威状态识别未终结。

挑战目标（不是硬性性能承诺）：同机 Release、同一负载 W18/P10，观测开启但禁用详细日志，相对关闭普通诊断基线 CPU/有效结果额外 ≤5%、p99 增幅 ≤10%；有界日志实际开启时单独报告吞吐、CPU/结果、alloc/op、RSS、尾延迟、drop、落盘 bytes/s。基线、Serilog、对照 provider 用同样字段、级别、采样、输出目标、刷盘承诺与负载，禁止拿无输出对比真实输出。未达挑战先定位开销，优化 Serilog 配置/输出和降低可选诊断；若仍不可达提交 ADR 由所有者决定是否改变指定选型，不擅自替换，不改变业务正确性；D11 状态初始 NOT_RUN。
