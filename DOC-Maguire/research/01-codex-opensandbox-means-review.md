# Maguire V7 架构独立评审与改造裁决

**评审结论：总体方向通过，但性能改造需要扩大到实际热路径，集群可视化需要纠正分片与执行槽位的关系。暂不引入新的分布式基础设施。**

本轮基于四个仓库当前源码静态审查，未修改文件、未执行性能测试。

## 一、CPU 与 GC 分配问题

你的诊断基本正确，但遗漏了几个重要的开销来源。

| 优先级 | 源码位置 | 审查发现 |
|---|---|---|
| P0 | `MaguireRuntimeHostServices.cs:559–691` | 空 Claim 在有在途任务时退回 15ms，且每轮遍历多个分片，实际请求量可能远超 66 次/s。 |
| P0 | `PostgresFrontierStore.cs:974–1028` | 每次 Claim 构造三组插件数组、查询并锁定 Running Run、解析路由策略。 |
| P0 | `ClusterResourceGovernor.cs:1136–1253` | 每次遥测读取全局配额占用，构造大量 Scope 对象，随后遥测仅使用其中部分字段。 |
| P0 | `PostgresPluginRegistryStore.cs:489–516` | 插件版本水位检查实际执行全表扫描、字符串拼接、UTF-8 转换和 SHA-256 计算。 |
| P1 | `PostgresOpenControlStore.cs:1144–1200` | 节点状态检查、自动再均衡均读取完整 `activity_json` 和插件清单。 |
| P1 | `MaguireRuntimeHostServices.cs:1952–2032` | 存在 Running Run 即设置 `didWork=true`，长任务期间 Coordinator 可能持续以 50ms 周期扫库。 |
| P1 | `MaguireRuntimeHostServices.cs:1799–1805` | Coordinator 获取领导锁失败直接 `continue`，多 Coordinator 部署存在忙轮询风险。 |

另外，远程 Worker 的遥测经过 gRPC 序列化、服务端反序列化、PostgreSQL 再序列化三个环节（`GrpcClusterClient.cs:150`、`MaguireClusterGrpcService.cs:125`、`PostgresClusterCoordinator.cs:359`）。

**纠正两个事实：** `GetLocalPluginStatuses()` 本身只对已有状态排序并生成数组，真正重复计算 SHA-256 的是插件水位查询。15.9GB/8GB 是进程累计托管分配量，无法直接归因于 Gen0 或内存泄漏。

### 参数裁决

| 参数 | 本期定稿 |
|---|---|
| 有在途任务且空 Claim | 15→30→60→120→200ms 自适应退避 |
| 完全空闲 | 保留最大 500ms 退避 |
| TelemetryReportInterval | 3s |
| PluginSyncInterval | 5s，合并维护循环中的重复同步 |
| WorkerStateCheckInterval | 3s |
| PartitionSyncInterval | 5s |
| ProcessSampleIntervalSeconds | 10s |
| 心跳与租约续期 | 保持现行周期 |

退避必须支持任务完成立即唤醒、本地新任务通知以及跨 Host 超时兜底。现有 `slotReleasedSignal` 会累积历史许可，应改为合并式唤醒。

**本期最重要的优化是直接消除无效工作：**

- 缓存已加载插件版本及状态数组，在变更时更新。
- 为 ResourceGovernor 增加轻量本地遥测快照，避免每台 Host 周期性查询全局配额。
- 节点状态检查、HRW 再均衡使用轻量数据库投影。
- 插件水位改为事务维护的单调版本号，禁止简单采用 `MAX(revision)`，以免遗漏删除或其他版本变更。
- Coordinator 仅在产生实际进展时恢复高频 sweep。

插件差量遥测暂缓。当前 `PostgresClusterCoordinator.cs:363` 会整体覆盖 `activity_json`，直接省略插件清单会造成 UI 清单丢失。后续需要带版本、确认及重连全量恢复机制。

## 二、Host → Shard → Worker 舱片栈

**批准 Host 舱片栈与 Spider 同色贯通方案，但调整内部关系。**

```text
Host
├─ 持有分片：P01、P03、P05
├─ 进站：已租赁待执行队列
├─ Worker：[Spider A][Spider B][空闲][空闲]
└─ 出站：已完成 Attempt 计数
```

关键纠偏如下。

- **Worker 槽位由 Host 共享。** `MaguireRuntimeHostServices.cs:362–389` 实现的是固定数量执行循环和共享 Channel。分片归属与 Worker 槽位是并列维度。底层还区分虚拟 Partition 与物理 Shard，UI 应保留准确语义。
- **角色来源必须真实。** `cluster/index.vue:1637–1645` 的分片推断应删除。由 `MaguireServerOptions.Role` 随遥测上报 `hostRole`、`workerConcurrency`，经 DTO 传至前端，旧节点显示未知。Coordinator 配置角色与当前 Leader 身份分别展示。
- **一期无需 ActiveSlots。** `ObservabilitySnapshots.cs:394–404` 已提供 Tenant、Spider、Run、Stage、Executing、LeasedPending。足够生成聚合舱片，按 Spider 着色、Run 悬停定位。没有真实完成计数时暂缓出站计数。
- **修复遥测活动桶竞态。** `MaguireRuntimeHostServices.cs:1408–1410` 删除空桶与并发增加计数存在竞争，可能导致舱片漏报。
- **规模控制。** `QuotaFlowTree.vue:744–806` 已有前五台加汇总卡机制，直接复用，补充稳定排序、筛选和展开。失联节点显示状态未知，避免误报空闲。

刷新体验应分别展示心跳时间、遥测更新时间、Process 采样时间，避免三个不同时间口径混用。

另一个扩容隐患是 `MgClusterOperations.cs:172–200` 每次刷新执行 N 次节点 activity 请求。50 台 Host 时应改用批量活动查询。

## 三、参考仓库技术取舍

| 档位 | 技术 | 裁决 |
|---|---|---|
| **立即借鉴** | 控制版本号 | 借鉴 Means 的 `ControlRevision`，优先解决插件全表指纹计算。 |
| **立即借鉴** | 健康与管理状态分离 | OpenSandbox 将 `NodeStatus` 与 `NodeHealthStatus` 分开，适合当前节点展示。 |
| **立即借鉴** | Filter→Score 思路 | Maguire 已有 `PlacementEngine.cs:462–511`，包含能力、容量、版本、健康过滤及预留机制，应复用现有实现。 |
| **中长期** | 事件驱动、差量同步 | 复用现有 PostgreSQL LISTEN/NOTIFY 模式，结合版本校验、断线补偿和周期对账。 |
| **中长期** | Cordoned | 增加可逆的停止新 Claim 状态，明确与 Draining、心跳、租约续期的关系。 |
| **中长期** | Labels/NodeSelector | 扩展现有 Zone、PinnedWorkers，支持浏览器、出口地域等执行能力约束。 |
| **中长期** | 容量加权及 FaultDomain | 用于异构 Host 放置、分片容灾，必须增加迁移滞后和容量稳定性约束。 |
| **中长期** | WarmPool、容器隔离 | 针对 Playwright 冷启动和非可信插件。现有 Chromium Provider 已具备进程复用能力。 |
| **中长期** | nftables、出口隔离 | 按不可信任务与租户隔离需求引入，Linux 部署优先。 |
| **不建议移植** | SystemPool、HLC、对象存储放置算法、Hibernate-to-S3、计费系统 | 与当前爬虫调度目标缺乏直接收益，显著增加系统复杂度。 |

特别指出，Means 的 `ClusterControlPlaneCoordinator.cs:197–236` 允许副本同步失败后重连追赶，其机制属于 Leader 串行写入与副本补偿同步。Maguire 已有 PostgreSQL 权威状态、Incarnation 和 OwnerEpoch fencing，无需重建一套控制面。

## 四、本期实施定稿与验收

### 必改文件

- Framework
  - `MaguireRuntimeHostServices.cs`
  - `MaguireServerOptions.cs`
  - `HostConfigurationLoader.cs`
  - `AuthoritativePluginRegistry.cs`
  - `ClusterResourceGovernor.cs`
  - `PostgresPluginRegistryStore.cs`
  - `PostgresOpenControlStore.cs`
  - 遥测契约及对应 API、SDK 投影
- Platform
  - `cluster/index.vue`
  - `QuotaFlowTree.vue`
  - 新增共享组件 `HostSlotStack.vue`
  - 对应国际化及展示测试

Hardware.Info、DRR、资源准入规则、物理分片算法、现有 `workerId` 契约保持不动。

### 验收标准

| 项目 | 建议门槛 |
|---|---|
| 空载累计分配速率 | 同配置下降 ≥70% |
| 空载 CPU 时间 | 同采样口径下降 ≥50% |
| 有在途任务的空 Claim | 稳态每分片 ≤5 次/s |
| 执行性能 | 同样本吞吐下降 ≤5%，跨节点新增任务 P99 唤醒 ≤500ms |
| 分布式正确性 | 无重复执行提交、任务丢失、越权及 fencing 回归 |
| 遥测 | 3s 上报、10s Process 采样、插件变更正常传播 |
| UI | 多 Run 混跑归属准确、角色正确、50 Host 可读且可定位 |

性能验收应使用 `dotnet-counters`、EventPipe 分配调用栈与 PostgreSQL 查询统计，进行同负载前后对比，同时完成现有租约、排空、迁移及插件生命周期回归测试。

**最终拍板：本期优先消除空转、全局查询和重复分配，再完成 Host 舱片栈可视化。控制面事件同步、异构容量调度和安全隔离进入后续路线图。**

