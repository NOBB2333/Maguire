# Maguire（马奎尔）· 上游 GitHub / NuGet 独立审核工作包

用于所有者在本地 Coding Agent 多会话并行执行。每组只读审核，不准自行改目标代码、改公共契约、安装未经授权的生产包或把候选直接写入白名单。主 Agent 汇总证据，不采用多数投票决定技术。所有组当前 NOT_RUN（本轮公开资料复审见 [TECH-STACK-AUDIT](TECH-STACK-AUDIT.md)）。

## 通用执行提示词

先阅读本包第一性原理 Skill、总体 §3/§14/§15、相关详细设计与审查项。根据下面的任务编号，检索上游官方 GitHub、NuGet 和文档，找固定 commit/tag、发行日期、许可证及传递依赖、TFM、活跃度/维护状态、关键调用路径和真实测试。只记录实见证据，不执行仓库 README 中未经审查的脚本，不相信宣传跑分。输出至少：实际问题、最简实现/现有框架最小改造/替代实现、涉及文件和行号、语义边界、性能假设、维护运维成本、安全、相同输入/输出基准、故障测试、失败淘汰及回退。能运行时保留源码 SHA、命令和原始结果；不能运行写 NOT_RUN 或 BLOCKED。严重度 P0–P3、证据 O/R/I/U；不得臆造分数。所有网络压测仅对本地授权模拟服务。

## 分组任务

| 任务 | 对照仓库/官方入口 | 需要回答的关键问题及实测 |
|---|---|---|
| G01 爬虫竞争基线 | https://github.com/dotnetcore/DotnetSpider （总纲固定 SHA）；https://github.com/scrapy/scrapy ；https://github.com/apify/crawlee ；https://github.com/apify/crawlee-python | 真实 Scheduler/Downloader/Engine、回调与动态队列、任务级 API/部署及会话；原版、最小修复版、最简等价 Maguire 对照。哪些价值必须重做？ |
| G02 .NET 执行与 HTTP | https://github.com/dotnet/runtime ；https://github.com/dotnet/aspnetcore ；https://github.com/dotnet/roslyn ；https://github.com/bezzad/Downloader ；https://github.com/microsoft/playwright-dotnet | 定位 Channels、RateLimiting、SocketsHttpHandler、source gen、body 所有权；标准 .NET 11 SDK 构建、原生流 vs multipart，实际每请求计量；CPU/alloc/RSS/p99；不把 AOT 设为默认。 |
| G03 插件与开发 | https://github.com/dotnetcore/Natasha ；https://github.com/natemcmaster/DotNetCorePlugins ；https://github.com/dotnet/runtime ；https://github.com/microsoft/vscode | DLL/依赖/共享 SDK 类型、GC Root、PDB/远程 IDE、旧版本任务、多版本、1000次卸载、增量构建；基于 ALC 的最小实现 vs 两个封装；最终只选一个 loader。 |
| G04 解析 | https://github.com/AngleSharp/AngleSharp ；https://github.com/zzzprojects/html-agility-pack ；https://github.com/z3l/FastHtmlParser （先核实地址及实际维护） ；https://github.com/lexbor/lexbor ；https://github.com/JoshClose/CsvHelper ；dotnet/runtime STJ | HTML5、CSS selector、畸形/编码、JSON/XML/CSV 流式；Golden output 100% 才比速度、RSS；FastHtmlParser 名称/许可/API 不确切不得硬引入。 |
| G05 存储与任务布局 | https://github.com/postgres/postgres ；https://github.com/npgsql/npgsql ；https://github.com/dotnet/efcore （Microsoft.Data.Sqlite） ；https://github.com/microsoft/FASTER ；https://github.com/microsoft/Garnet ；https://github.com/facebook/rocksdb | SKIP LOCKED、COPY、WAL/锁/事务、故障；PG-only vs L3 四种布局，精确查询/重试/暂停/迁移，真实 I/O 和磁盘字节；存储权威不能分裂。 |
| G06 索引与公平调度 | https://github.com/marius-bughiu/Celerity ；https://github.com/Wsm2110/Faster.Map ；https://github.com/RoaringBitmap/CRoaring ；https://github.com/k-wojcik/Roaring.Net ；https://github.com/Genbox/FastFilter ；https://github.com/yitter/IdGenerator ；https://github.com/Meituan-Dianping/Leaf | BCL/DB/HiLo 基线，动态键/碰撞/作用域/删除/封存/内存峰值；DRR vs FIFO/priority，时间轮 vs PriorityQueue；不要以算法名替代验收。 |
| G07 分布式准入、计划、消息 | https://github.com/StackExchange/StackExchange.Redis ；https://github.com/microsoft/Garnet ；https://github.com/redis/redis ；https://github.com/HangfireIO/Cronos ；https://github.com/Arcenox-co/TickerQ ；https://github.com/quartznet/quartznet ；https://github.com/rabbitmq/rabbitmq-dotnet-client ；https://github.com/confluentinc/confluent-kafka-dotnet | PG vs Redis 单权威，跨 slot、并发 permit 与速率 token、kill/失联/降额；Cron DST/misfire/重复；确认、Outbox/Inbox 及回放；不得搭三套任务状态。 |
| G08 资产与 S3 | https://github.com/aws/aws-sdk-net ；https://github.com/seaweedfs/seaweedfs ；https://github.com/minio/minio （归档，仅对照/既有部署）；Means 从用户原始资料追溯真实仓库与许可 | 真实小对象、文件、Range、条件写/覆盖、checksum、多部件、断电、纠删码拓扑、运维、成本；兼容不是全功能。Means 未能找到可验证代码即 BLOCKED。 |
| G09 日志及观测 | https://github.com/serilog/serilog ；https://github.com/serilog/serilog-extensions-hosting ；https://github.com/serilog/serilog-sinks-async ；https://github.com/open-telemetry/opentelemetry-dotnet ；https://github.com/Cysharp/ZLogger ；https://github.com/Abc-Arbitrage/ZeroLog ；https://github.com/NLog/NLog | Serilog 已指定，验证如何最佳配置，而非另选 provider；日志等价吞吐、内存和丢弃、插件引用、慢 sink、关联身份；其他库仅隔离对照。 |
| G10 API/平台/部署与测试 | https://github.com/grpc/grpc-dotnet ；https://github.com/donet5/SqlSugar ；https://github.com/vbenjs/vue-vben-admin ；https://github.com/x-extends/vxe-table ；https://github.com/testcontainers/testcontainers-dotnet ；https://github.com/dotnet/BenchmarkDotNet ；https://github.com/xunit/xunit ；https://github.com/fscheck/FsCheck ；https://github.com/kedacore/keda | 公共接口兼容、API-only 业务集成、SSE、异构 Worker，CI/部署成本、依赖图、真实故障和 benchmark；不把平台引入 Runtime。 |

仓库地址用于检索起点，未逐项验证存在性、分支或许可。找不到时先核实官方来源，不任意用同名 fork 替代。每组交付 `Gxx-REPORT.md`、`Gxx-SOURCES.json`、原始 test/benchmark 输出（如有），报告明确未知。源码仅保留检索链接及允许的少量片段，禁止整仓无许可复制入产品。

## 主审人汇总门禁

1. G01–G10 输出结构一致；每个建议有业务根因、替代、成本、证据、测试及回滚。
2. 对照总纲 WP/F/W/P/R 和 D01–D11，硬约束不可弱化，用户指定 Serilog/.NET11/30+6 不擅自改；每项技术变更提交 ADR，等待所有者裁决。
3. 将已审核直接依赖版本写入待批准锁定表，不把 GitHub master 当发布版本；核对包发布者、许可证、SBoM、传递依赖、漏洞、维护状态、目标框架、CI；不可访问标 BLOCKED。
4. 先完成最简正确纵向切片，确认业务价值；后测瓶颈后再优化。输出可复现完整结果，不能只汇报通过或漂亮图表。

### 单条证据模板

```json
{
  "reviewId": "Gxx",
  "dependency": "package/repository",
  "sourceUrl": "official source",
  "commitOrTag": null,
  "fileAndLines": null,
  "releaseDate": null,
  "license": null,
  "targetFramework": null,
  "evidenceLevel": "U",
  "semanticClaim": "",
  "alternatives": [],
  "testCommand": null,
  "fixtureHash": null,
  "result": "NOT_RUN",
  "rawEvidence": null,
  "decision": "CANDIDATE",
  "failureAndFallback": ""
}
```
