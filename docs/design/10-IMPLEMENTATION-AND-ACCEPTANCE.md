# 10 · 实施顺序、验收矩阵与反向验证

总体 WP00–WP11、F01–F09、W01–W18、P01–P18、R01–R18 全部保留。本设计增加 D01–D11，属于同一规范的代码/体验门禁，不另起一套状态。所有初始状态 NOT_RUN。性能挑战与硬门槛分开，不宣称已经实现。不要在接口未验证前铺满所有底层实现。

## 1. 工作顺序

| 顺序 | 工作与现有工程 | 退出条件 |
|---|---|---|
| A | WP00 锁定 .NET/SDK、依赖图、测试环境；Abstractions/Sdk/Generators | D01 公共契约、项目边界 |
| B | WP01/04 纵向原型：Runtime/Transport.Http/Parsing/Hosting/Samples | D02/D04 单次请求及显式签名；D11 固定观测边界；D03 两种执行方式、分支 |
| C | Hosting/Plugins + Host CLI，原生 ALC 对照 Natasha/McMaster | D05/D06，选择一个加载实现并 ADR |
| D | WP02/03 权威持久化、原子派生、Resource/Session | D03/D08 层级配额与阶段预算、D11 观测隔离与 R01–R14；重复/重试/背压 |
| E | WP09 开放协议、开发 Worker、真实 SSH 调试 | D07/D09，不依赖 Platform |
| F | WP05–WP08 底层资产、L3、增量、消息、分片（按总体依赖顺序） | 保持既定容量/可靠性门禁，不假装已测 |
| G | WP10 全量验收；WP11 独立 Platform | D10/D11 及总体完整验收，证据齐全 |

A–E 可先以现有 30 工程中的最小真实纵向切片验证，SQLite/PG 与模拟源的各类结果分开报告；不另建临时产品 Solution，不靠 mock 宣称 durable/集群通过。既定工作包顺序以依赖为准，可将 WP09 的开发/接口原型提前验证；正式完成仍需前置真实功能。不得将未完成工程声明可发布。

## 2. 新增详细设计门禁

| ID | 场景 | 通过条件（硬性，除注明挑战） | 证据 | 状态 |
|---|---|---|---|---|
| D01 | 标准 SDK/普通 C# 开发 | 操作/Handler 稳定 ID、输入输出类型、禁止持久化 CLR 引用，SDK 样例 build/test；重复 ID 拒绝 | 契约测试、编译日志 | NOT_RUN |
| D02 | 统一 Downloader | GET/POST JSON/POST 文件，响应 checksum，Cookie/session 隔离，取消后资源归还；无自研协议栈 | 模拟源日志、计数、hash | NOT_RUN |
| D03 | 非线性执行 | A→B→C；B 同时提交结果/子任务；离线任务不访问网络；kill 恢复无永久丢失/重复业务结果；命令式恢复粒度正确 | PG/SQLite 真实测试、结果集合与 attempt | NOT_RUN |
| D04 | 无业务 Middleware | 三种签名/独立 Headers；延迟和安全重试时重建签名；框架不修改已签字段；无 PrepareWith/IRequestPreparer | 调用栈、代码检查、签名校验日志 | NOT_RUN |
| D05 | 标准包 | 目录/ZIP 安装一致，PDB、依赖、schema、版本，损坏/半写入/冲突包拒绝 | pack/install CLI、hash、测试 | NOT_RUN |
| D06 | 动态装载与卸载 | 新旧版本共存，旧 Run 完整派生；Freeze 保留待执行；100个插件/1000次循环检测引用、资源、失败；不重启控制面 | 候选对照、weakref、heap/handle、路由记录 | NOT_RUN |
| D07 | 开发联调 | F5、云端专用 Worker、IDE 远程断点、真实云端授权代理，无本地重配；失败保留可用版本；P95≤3s 为小插件本地挑战 | IDE/CLI 日志、分段耗时、隔离测试 | NOT_RUN |
| D08 | 全局并发 | 4节点跨全局/租户/Solution/Spider/Run/Source/Worker；1000→500、超订、配额失联、旧 grant 仍在途、分段许可；真实源计数无未授权超发 | 模拟源实际 in-flight、grant 日志、P14 | NOT_RUN |
| D09 | API/业务集成 | 不依赖 Platform，外部语言临时/批量、业务键/attempt 查询、202、幂等、暂停恢复、事件及权限 | HTTP/gRPC 原始交互和结果 | NOT_RUN |
| D10 | 完整性和架构 | 30+6 项目与依赖矩阵；总体 F/W/P/R、D 硬门槛全部达成；原版/修复版 DotnetSpider/最简等价/新框架同语义对照；不宣称未测性能 | 原始构建、测试、benchmark、故障记录 | NOT_RUN |

| D11 | 轻量全局观测及 Serilog 日志 | Run/Attempt/Request 身份不串、真实耗时口径、Observer 异常及慢 sink 不改变业务状态/配额；有界日志与卸载无强引用；性能挑战见 11 | 开关对照、故障日志、heap/alloc/RSS、原始计时 | NOT_RUN |

## 3. 反向验证与停止条件

- 若固定执行器不比通用链更简单，检查是否把业务 Middleware 改了名字重新引入；保留固定 Observer，但不能用于拦截业务；三请求用普通方法能完成就不再加抽象。
- 若 SDK 开发必须了解 MQ/分片/数据库，不合格；若业务必须为每个 Operation 写 Controller，不合格。
- 若动态装载失败能影响已运行版本，或旧 Run 误用新版，阻断发布；若插件无法卸载，报告 UnloadFailed 并走 Worker 回收，不伪造成功。
- 若真实云端开发需复制所有基础设施或调试正式 Worker，D07 不通过；先修复开发体验。
- 若高级结构未在相同语义下胜出，按总体保留通用正确实现，不为跑分引入自研依赖。若 API、开发体验及恢复优势成立但公网速度提升有限，不因此否定项目价值。

## 4. 证据模板

每项记录 ID、版本/commit、环境、前置条件、输入 fixture hash、实际命令、期望/实际输出、指标、原始证据路径、PASS/FAIL/NOT_RUN/BLOCKED、原因与下一步；不能运行须标明。依赖、公开接口、持久化格式、项目数量与门禁变更须 ADR。测试不得使用未授权真实网站；不记录真实秘密。此包是规范，不包含已实现代码或已执行测试。

## 5. 可复现交付、CI Runner 与异步测试硬约束（设计补充）

- **干净检出与确定性双仓打包**：CI 首步须在干净检出下校验跟踪 `.csproj` 数与 Solution 一致（防止 `.gitignore` 如 `*.sqlite` 误忽略源码工程），启用 `--locked-mode` 还原；双仓解耦交付的 `.nupkg`（`Maguire.Abstractions` / `Maguire.Sdk`）须通过跨目录（含无 `.git` 目录）逐字节 `cmp -s` 确定性打包与隔离 `NUGET_PACKAGES` 冷 `maguire.*` 缓存还原验证。
- **`.NET 11 Microsoft.Testing.Platform` 门禁契约**：启用 MTP runner 后，CI 禁止使用旧 VSTest `--filter`（会误报 0 用例空跑假绿），须显式传入 `--minimum-expected-tests <N>` 及 MTP 过滤器（如 `-- --filter-not-class ...`），杜绝静默跳过测试。
- **异步轮询 fail-closed 断言**：集成/故障测试中所有等待任务排干、暂停屏障或状态收敛的 `while` 轮询必须设定有界超时，并在退出循环后显式断言目标终态已达成（打印完整进度与在途计数），严禁超时静默跳出后继续拍摄基线快照或推进后续步骤。
- **对抗回归基线**：上述 `01`–`09` 与总体规范补充的核心不变量（并发首写租户谓词、Outbox `claim_epoch` 迟到回执拒写、`MaxConcurrency = 1` 分片/浏览器许可移交、锁等待后租约过期重验、`PackedSpecPage` 旧金样本兼容、`LocalObjectStore` 原子发布故障、缺 `EventId` 毒消息直进 DLQ、Webhook 缺价/非 ISO/微秒 UTC 精度）须作为常驻回归用例纳入 CI/验证脚本。
