# 04 · 轻量全局 Middleware：执行观测而非业务拦截

## 1. 第一性原理裁决

业务目标：每个 Spider 不重复编写耗时、异常、日志和 Trace，能定位 100 个并行 Spider 的执行差异。三个请求采用三个 Header/签名完全可以用普通 C#，无需通用链。依据 [Skill](../evidence/first-principles-SKILL.md)，比较最少抽象，而非模仿框架。

| 方案 | 能力 | 成本 | 裁决 |
|---|---|---|---|
| Scrapy 风格可排序链 | 拦截、短路、修改 request/response | 隐式顺序、签名变化、生命周期与卸载风险 | 不做 |
| 仅在每个业务方法写日志 | 可局部观测 | 重复代码、观测口径不一 | 不做默认 |
| 固定执行边界 + 单一轻量 Observer | 统一耗时、错误、关联身份；不影响业务 | 少量观测开销，可测、可降级 | 采用 |

参考 [Scrapy 架构](https://docs.scrapy.org/en/master/topics/architecture.html) 与 [Downloader Middleware](https://docs.scrapy.org/en/latest/topics/downloader-middleware.html)：Engine 才组织数据流。Maguire 不以竞品拥有某种抽象作为需求证据。

## 2. 必做及禁止

**MUST**：Runtime/Observability 内部单一 `IExecutionObserver` 或等价固定服务，三个边界 Run、Task Attempt、物理 Request；默认实现调用 ILogger/Meter/ActivitySource，Host 启动装配一次，不在 Spider 配置或运行时注册。接口可为同步 start/complete 通知，耗时由框架单调时钟记录；跨 Worker 的 Run 墙钟由权威 Run 记录计算，不能以某 Worker 本地 Stopwatch 替代。观察数据为脱敏快照，不能修改输入、结果、取消、重试或许可，不能阻塞执行。观察者异常隔离，计数并有界告警；不能吞掉原业务异常。允许禁用普通日志/Trace 采样，不能禁用任务真实状态和资源记账。

**MUST NOT**：Maguire.Middleware 项目、独立加载器、Order、业务 Middleware Chain、next、IRequestMiddleware/IDownloadMiddleware/IProcessorMiddleware/IPipelineMiddleware、IRequestPreparer/PrepareWith、签名注册表、任意 URL 反射匹配、插件提供全局 observer、强引用插件对象、观测引擎参与任务路由。ASP.NET Core 自身认证/异常 Web middleware 及标准 HttpClient 内部 handler 不在禁止范围。不要把删除的链改名重新引入。

## 3. 签名及数据流

业务代码自行构造请求、选择签名算法并显式解密。临时签名在获得实际网络许可后用本次同步 builder 构造；任务持久化只存业务输入和稳定 Operation/Handler ID，不存闭包或短期签名。三次请求各自独立 headers/body、会话约束；安全重试重新构造。禁止在签名后改变签名覆盖字段。详见 02。ResultSink/ITransport/Handler/Operation 保留真实扩展点；Pipeline 是结果分支，不套 middleware。

Observer 与 ResourceGovernor 同时建设但独立：Governor 作准入决策；Observer 记录等待原因、等待时间及结果。关闭 observer 后限流语义完全相同。

## 4. 验收

D04 保留三签名 GET/POST/POST、第二步同时输出结果与子任务、第三步文件 checksum、排队后重新签名、重试与头隔离；业务零 Middleware 注册。D11 验证三个执行边界、并发身份关联、异常/取消、观测故障隔离、有界日志、卸载无引用及开销。全部以真实模拟源和记录为证，未实测不宣称性能优势。未来只有真实重复拦截需求无法由普通方法、Transport、Sink 或固定服务解决时，才经 ADR 增加最小扩展点。
