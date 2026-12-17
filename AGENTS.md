# AGENTS.md — Maguire（马奎尔）

先读 `README.md`、`docs/architecture/TECHNICAL-SPEC.md`、`docs/design/01–11`（按 README 路由）、`docs/evidence/first-principles-SKILL.md`、`docs/evidence/TECH-STACK-AUDIT.md`。本文档包为 Maguire（马奎尔）唯一规范集；冲突先记录 ADR 并请求裁决。按 WP00–WP11 与 F/W/P/R/D 验收实施，禁止擅自降级。

- .NET 11/C#15；Framework 固定 30 csproj，Platform 独立 6；插件在 Hosting/Plugins，不另建框架工程。遵守依赖矩阵及白名单，候选包未实测/批准不得进生产。禁止 Quartz、Hangfire、自研 HTTP/TLS、无界队列、per-task Task.Run/Timer、默认中央 MQ 转发完整响应。
- 保留轻量全局执行观测（Run/Task Attempt/Request）；不建设通用爬虫 Middleware 链、Order/热加载、强制 RequestPreparer/签名绑定、无代码 Spider、插件市场、自研 debugger。签名、加密、解析使用普通 C#；临时签名实际准入后构造；持久任务保存业务输入和稳定 Operation/Handler ID，不存闭包。Downloader 管理 HttpClient；Pipeline 为结果独立分支。资源准入由 ResourceGovernor 独立控制（层级配额、横切约束、并发/速率分离、阶段许可）；ILogger/LoggerMessage/OTel，Serilog 为指定唯一正式日志 provider，版本及 sink 通过 D11 锁定；其他 provider 仅隔离评测；动态插件默认 JIT；复用 MSBuild/SSH/IDE。
- 保持权威状态唯一、L1/L2/L3、精确去重、租约 fencing、原子派生、背压、幂等及已接受任务完整性；旧版本排空允许必要派生。先消除无效工作，再优化结构和指令；不得为跑分或授权绕过牺牲正确性。
- 每次先查 Git 和 `docs/implementation-status.md`，选前置完成的工作包，说明范围/验收命令；完成真实纵向能力与测试，不提交空壳或假成功；运行 restore/build/test 与规定故障/性能测试，保存原始证据；不能运行标 NOT_RUN/BLOCKED；更新状态。公共协议/依赖/工程/持久格式/验收门槛变更先 ADR。禁止未授权采集或压力测试，不提交凭据。不得宣称未测性能或完成度。
