# Maguire V7 分布式调度架构评审与改造定稿

## 一、核心裁决

结合四个仓库当前源码，以及 Run 1543 的实测数据，我认为 Maguire 当前存在三个相互独立、又会互相放大的问题。

| 问题 | 严重程度 | 裁决 |
|---|---|---|
| 配额重试风暴 | P0 | 令牌等待时间被错误压缩，产生大量无效数据库事务 |
| 慢 Spider 占用执行槽 | P0 | 配额等待与任务执行共享 Worker 槽位，存在队头阻塞 |
| 分布式调度公平性 | P1 | 单机 DRR 无法弥补数据库 Claim 阶段的调度偏差 |
| 横向扩展 | P1 | 已具备分片所有权自动均衡，尚缺完整的弹性容量扩展机制 |

当前工作区已有上一轮部分优化的未提交改动，包括 200ms Claim 退避、轻量遥测快照和 Host 舱片栈。本轮评审以当前工作区源码为准，未修改文件、执行写库或提交。

---

# 二、Run 1543 CPU 异常的真正原因

## 2.1 PostgreSQL 已经计算了 SuggestedRetryDelay

这一点需要纠正。

在 [PostgresQuotaGrantAuthority.cs:739](</Users/wong/Code/_Github_my/Maguire-V7/Maguire.Framework/adapters/Maguire.Persistence.PostgreSql/PostgresQuotaGrantAuthority.cs:739>) 中，PostgreSQL 适配器已经计算：

```csharp
TimeSpan retryDelay = bucket.RefillPerSec > 0
    ? TimeSpan.FromSeconds(
        Math.Max(0.005,
            (1.0 - bucket.RefilledTokens) / bucket.RefillPerSec))
    : TimeSpan.FromMilliseconds(50);
```

随后通过 `QuotaGrantReceipt` 的第七个位置参数返回，普通的 `SuggestedRetryDelay` 文本搜索容易遗漏。

真正的问题在 [ClusterResourceGovernor.cs:509](</Users/wong/Code/_Github_my/Maguire-V7/Maguire.Framework/src/Maguire.Scheduling/ClusterResourceGovernor.cs:509>)。

```csharp
TimeSpan delay = receipt.SuggestedRetryDelay is TimeSpan suggested
    && suggested > TimeSpan.Zero
    ? (suggested > TimeSpan.FromMilliseconds(50)
        ? TimeSpan.FromMilliseconds(50)
        : suggested)
    : TimeSpan.FromMilliseconds(20);
```

**PostgreSQL 明明告知需要等待 2.5 秒，Governor 却可能在 50ms 后再次申请。**

而每次申请均涉及：

- PostgreSQL 事务开启。
- Worker incarnation 围栏检查。
- Advisory Lock。
- 多层 `resource_policy` 行锁。
- `rate_bucket` 行锁与令牌计算。
- 失败后的事务回滚。

## 2.2 还有一个更隐蔽的唤醒风暴

`ClusterResourceGovernor.cs:501` 配额申请失败后调用 `ReleaseBytesCore()`。

该方法在 `1667` 行调用 `NotifyWaiters()`，后者通过 `1798–1825` 行的共享信号唤醒等待者。

因此，同一 Host 上多个等待任务可能互相唤醒，实际重试频率甚至突破 50ms 间隔。

以双 Host、每台八个执行槽、16 个等待者估算，仅按定时唤醒就可能产生约 **320 次/s 配额申请**，尚未计算共享信号造成的额外唤醒。

Run 1543 的现象与这一机制高度吻合。

- 25 个请求。
- 每 2.5 秒补充一个令牌。
- 24 个补充间隔恰好约 60 秒。
- 实际 HTTP 只耗时 1ms。

**61 秒主要由配额决定，15% CPU 则有充分的源码证据指向无效配额竞争。** CPU 中各调用栈的具体占比仍需 EventPipe 实测确认。

---

# 三、Maguire 能否无限横向扩展？

## 3.1 固定四个分片时的真实结果

`BoundedLoadHrwPartitionBalancer.cs:68–113` 按照分片数和可用 Host 数计算分配上限，每个分片只有一个有效所有者。

假设均为健康、具备执行能力的 Host：

| Host 数量 | PartitionCount | 最多取得分片的 Host | 无分片 Host |
|---:|---:|---:|---:|
| 2 | 4 | 2 | 0 |
| 4 | 4 | 4 | 0 |
| 5 | 4 | 4 | 1 |
| 10 | 4 | 4 | 6 |
| 50 | 4 | 4 | 46 |

并且 `BoundedLoadHrwPartitionBalancer.cs:186–198` 允许分片数处于 `floor(P/N)` 至 `ceil(P/N)` 之间。因此第五台 Host 加入后，原有四台各持有一个分片就已经满足均衡条件。

第五台可能一直在线，却没有任何任务可执行。

**当前自动扩容属于固定虚拟分片的所有权重分配。**

还有两个限制。

- `PostgresFrontierStore.cs:3271–3275` 通过指纹取模确定新 Task 的 Partition。单独修改 `PartitionCount` 不会搬迁历史任务。
- `PostgresClusterCoordinator.cs:677–702` 自动均衡直接改变所有权、推进 OwnerEpoch，可能导致原所有者在途任务失租。

因此，弹性扩展还需要分片容量规划、受控排空和路由版本管理。

## 3.2 PostgreSQL 真正的瓶颈

| 热点 | 具体瓶颈 |
|---|---|
| `ClaimFencedAsync` | 事务、围栏验证、Running Run 扫描及加锁、任务与 Attempt 更新 |
| `resource_policy` / `rate_bucket` | 全局、租户、Spider、域名等共享配额行产生串行竞争 |
| `quota_grant` | 默认 `GrantBatchSize=1`，每次授权涉及持久化和后续结算 |
| `activity_json` | 遥测 JSON 序列化、覆盖更新及数据库版本膨胀 |
| `http_exchange` | HTTP 请求与响应全文写入、WAL、索引、磁盘空间 |

需要特别关注 `http_exchange`。

`IHttpExchangeStore.cs:42–62` 的默认配置为：

- Full 全文捕获。
- 单个请求体、响应体分别最多 2MiB。
- 保留 180 天。
- 自动清理默认关闭。

假设平均每个 Exchange 捕获 64KiB，持续 100 Exchange/s，原始数据每天就约 **566GB**，尚未计入索引和 WAL。

### 容量判断

当前没有足够实测证据给出单库 PostgreSQL 的可靠吞吐上限。

仓库 `docs/implementation-status.md:93` 记录的本地 PG16 写入基准为约 1,699–1,899 rows/s，而真实多机扩容 W15/W16 仍未完成目标环境验收。该数字不能直接换算为爬虫任务吞吐。

应以数据库事务吞吐、锁等待、数据量和请求延迟确定容量上限。

## 3.3 分阶段扩容路线

| 阶段 | 建议架构 |
|---|---|
| 10–20 台 Host | 单 PostgreSQL，规划 64 个虚拟分片，修复配额竞争、空 Claim、分片负载均衡及批量遥测查询 |
| 50+ 台 Host | 128–256 个虚拟分片，批量 Claim、按所有权差量同步、就绪分片通知，独立 HTTP Exchange 存储，评估现有 Redis 配额适配器 |
| 超大规模 | 多物理 Shard、版本化路由表、独立 Frontier 存储、分层配额授权、跨 Shard 可靠迁移和分片级故障隔离 |

这些分片数是建议压测起点。

特别是分片增多后，必须同步解决逐分片空 Claim 和逐分片续租问题，否则分片数量本身会放大数据库压力。

---

# 四、多 Spider 穿插执行与队头阻塞

## 4.1 当前 DRR 的真实作用范围

[MaguireRuntimeHostServices.cs:416](</Users/wong/Code/_Github_my/Maguire-V7/Maguire.Framework/src/Maguire.Hosting/Server/MaguireRuntimeHostServices.cs:416>) 创建：

```text
8 个执行槽
16 个本地在途及预取容量
        ↓
数据库 Claim
        ↓
本地 HierarchicalDrrScheduler
        ↓
共享 FIFO Channel
        ↓
8 个执行循环
```

在 `743–747` 行，本地 DRR 将已获取的任务持续写入 Channel，且 `isSourceEligible` 传入 `null`。

而 `PostgresFrontierStore.cs:1119–1133` 的单租户快速路径采用：

```sql
ORDER BY priority_bucket DESC, available_at ASC, task_id ASC
LIMIT @max_batch
FOR UPDATE OF t SKIP LOCKED
```

因此，如果 A 先提交大量任务：

1. 数据库优先 Claim A。
2. 本地 DRR 只拥有 A 的任务。
3. 八个 Worker 全部进入 A。
4. B、C 可能在数据库中等待，也可能在 Channel 中等待。

**多 Spider 可以穿插执行，但当前没有避免单个 Spider 独占全部执行槽的强保证。**

另外，多租户 SQL 已提供 Tenant 层面的公平排序（`PostgresFrontierStore.cs:1225–1278`），同租户内部仍按优先级和时间排序。

## 4.2 报错与卡死的区别

| 场景 | 当前行为 |
|---|---|
| Spider 抛出普通异常 | ExecutionEngine 分类失败，提交失败结果，释放槽位 |
| HTTP 响应头超时 | HttpTransport 超时取消 |
| 读取响应长时间无进展 | IdleTimeoutStream 提供空闲超时 |
| 长时间等待配额 | 持续异步等待，占用逻辑槽位 |
| Spider 忽略 CancellationToken 或永久挂起 | 可能永久占用槽位 |

`MaguireRuntimeHostServices.cs:1004–1010` 的 `finally` 会释放槽位，但前提是 `await ExecuteWithCommitAsync()` 能够返回。

更关键的是，`1204–1239` 行维护循环会持续续期任务租约。因此，LeaseDuration=60s 并非任务执行的最大存活时间。

此外，`ExecutionEngine.cs:390–414` 存在使用 `CancellationToken.None` 写 HTTP Exchange 或提交取消结果的路径，也需要增加独立的有界清理期限。

**一期必须增加任务级执行预算与无进展监控。** 对于完全不响应取消的插件，最终需要进程级隔离和终止能力。

---

# 五、完整改造方案

## 5.1 P0 — 彻底修复配额等待

### PostgreSQL 侧

保留现有令牌桶，改进返回信息：

- 对全部不足的令牌桶，计算各自补满一个令牌所需时间，取最大值。
- 获取令牌桶行锁后重新读取权威时间。
- 返回阻塞 Scope、等待原因、预计可申请时间及策略版本。
- 并发耗尽采用容量释放通知及退避。
- 已被 fencing 的 Worker 退出授权等待。

### ResourceGovernor 侧

删除 50ms 硬封顶，并建立按 Scope 向量共享的下一次申请时间。

```text
配额拒绝
    ↓
记录最早重试时间
    ↓
等待到期 + 小幅正向随机抖动
    ↓
重新执行权威配额申请
```

同一 Scope 的等待者共享申请状态，避免每个任务各自访问 PostgreSQL。

速率等待只能由到期、相关策略变更或取消解除。普通字节预算释放事件不得提前触发令牌申请。

并发不足的兜底退避可以采用 50→100→200→500ms，同时复用现有 PostgreSQL `LISTEN/NOTIFY` 能力。

## 5.2 P0 — 解决慢包钉死 Worker

三种方案比较如下。

| 方案 | 优点 | 局限 |
|---|---|---|
| Claim 前检查配额 | 减少无效预取 | 存在检查与授权间的竞态，动态请求目标可能未知 |
| 配额等待超时后延迟调度 | 可释放槽位，复用数据库持久调度 | 需要区分调度延期与业务重试 |
| 独立准入队列与执行队列 | 调度隔离最彻底 | 涉及运行时和异步执行模型较大改造 |

### 我的拍板：一期采用配额感知 Claim + 安全延期机制

```text
数据库 Ready Task
        ↓
按 Spider / Run 公平选择
        ↓
尝试资源准入
   ┌────┴─────┐
 获得许可     暂无许可
   ↓             ↓
执行 Worker   持久化延期
   ↓             ↓
提交结果      available_at 到期
```

优先支持具有明确 `DeclarativeRequest` 的 Handler，在尚未发送 HTTP、执行用户代码或产生外部副作用时安全延期。

**禁止直接把延期套用现有 RetryableFailure。**

因为 `PostgresFrontierStore.cs:1149` 在 Claim 时已增加 `attempt_count`，而 `2367–2369` 的 RetryWait 受 `MaxAttempts` 限制。直接复用可能让任务仅因正常配额等待就耗尽重试次数。

建议使用独立的 `AdmissionDeferred` 调度结果：

- 保留 `lease_epoch` 的单调性。
- 不消耗业务重试预算。
- 记录延期原因及 `available_at`。
- 原子释放租约。
- 保持 RunGeneration、OwnerEpoch 和 Incarnation 校验。
- 在已有 Ready/RetryWait 状态体系内完成兼容设计。

对于任意 C# Operation，中途可能已经执行过多次外部请求。此类任务一期通过每 Spider 执行槽上限、预取上限及执行预算控制，后续再支持安全的异步等待队列或显式可恢复执行。

八槽 Host 可先为其他可运行 Spider 保留至少一个槽位，当存在竞争时限制单个 Spider 的占用数量。

如果 A、B、C 共用同一个已经耗尽的 Global 配额，仍然必须共同遵守真实限速。

## 5.3 P1 — 数据库 Claim 公平轮转

不建议对全量 `runtime.task` 直接使用窗口函数排序。

仓库已经具备合适的索引：

`PostgresDatabaseMigrator.cs:839–841`

```sql
CREATE INDEX ix_runtime_task_ready_run
ON runtime.task (
    partition_id,
    run_id,
    priority_bucket DESC,
    available_at,
    task_id
)
WHERE state = 1;
```

可以沿用现有多租户 LATERAL 查询结构：

1. 同 Tenant 内先轮转 Spider，再轮转其 Run。
2. 每个候选 Run 只通过索引获取少量任务。
3. 对有界候选集执行公平排序。
4. 仅对最终选中的 Task 使用 `FOR UPDATE SKIP LOCKED`。
5. Claim 成功后更新分片级公平游标。

单一 Spider、单一 Run 保留现有快速路径。

公平游标应该按 Partition 分散，避免新增一个全局高频更新行。现有 Host 内 DRR 继续负责不同任务类别、Source 和优先级的二级调度。

---

# 六、Means 与 OpenSandbox 的参考价值

## Means

| 源码 | 实现方式 |
|---|---|
| `FreeSpaceWeightedPoolPlanner.cs:118–184` | 先过滤健康、容量、故障域，再按剩余空间放置 |
| `ClusterRoutingObjectStore.cs:180–231` | 将数据直接路由至指定物理 Pool |
| `UploadConcurrencyLimiter.cs:59–64` | 使用 `Wait(0)`，容量不足立即返回饱和结果 |
| `ApiRateLimitStore.cs:109–115` | 返回真实的 RetryAfter |
| `ApiRateLimitMiddleware.cs:83–115` | 返回 429，等待责任交由请求方 |

Means 最值得借鉴的是**非阻塞容量准入与物理存储池分离**。

但 Means 也有扩展约束。`ClusterOptions.cs:134–182` 依赖配置中的 Pool 和节点集合。跨 Pool 数据均衡由 `PoolDrainMigrationService.cs:271–307` 提供，控制台具有单独的均衡操作。

因此，其扩容同样需要拓扑配置及数据迁移。入站限流采用进程内 FixedWindowCounter，可以直接拒绝请求，这与 Maguire 必须可靠处理已接受 Task 的业务要求存在明显区别。

## OpenSandbox

- `NodeScheduler.cs:114–184` 先判断节点健康与容量，再进行评分。无合适节点时立即返回异常。
- `SandboxStateSyncBackgroundService.cs:27–67` 使用事件流捕获状态，断线后以 2–30s 退避，并重新对账。
- `WarmPoolService.cs:156–201` 从已经预留资源的 Ready 容器中直接取用。

可借鉴其 **Filter → Reserve → Execute** 思路，以及事件驱动和有界重连。

不过 `InstanceOrchestrationService.cs:266–278` 先选择节点，`544–552` 才更新容量并保存。该路径的并发容量预留强度需要独立验证。Maguire 应继续保留现有的事务性配额授权与 fencing 机制。

---

# 七、最终实施顺序及验收

| 顺序 | 改造项 | 关键文件 |
|---|---|---|
| 1 | 修复配额重试风暴 | `ClusterResourceGovernor.cs`、`PostgresQuotaGrantAuthority.cs` |
| 2 | 安全延期、任务执行预算、限制预取 | `RequestExecutor.cs`、`ExecutionEngine.cs`、`MaguireRuntimeHostServices.cs` |
| 3 | Spider/Run 公平 Claim | `PostgresFrontierStore.cs`、`PostgresDatabaseMigrator.cs` |
| 4 | 分片弹性扩展 | `BoundedLoadHrwPartitionBalancer.cs`、`PostgresClusterCoordinator.cs` |
| 5 | 真实调度状态可视化 | `HostSlotStack.vue`、`QuotaFlowTree.vue`、`cluster/index.vue` |

延期契约还需要同步 SQLite、gRPC、状态机和失败统计，避免不同存储实现产生不同任务生命周期语义。

### 建议验收标准

- Run 1543 同负载下，仍然满足 0.4 RPS，耗时维持约 60 秒，配额拒绝事务数下降至少 95%。
- A 限速为 0.4 RPS 时，拥有独立可用配额的 B/C 能持续获得执行机会。
- 正常配额延期不会耗尽 `MaxAttempts`。
- 任务异常、租约失效、Host 崩溃及配额变更后，无槽位泄漏、数据丢失或重复提交。
- 20 Host、64 Partition 环境完成真实扩容及缩容压测。
- Platform 舱片能够区分执行中、等待配额、待调度、空闲四种状态。

**最终裁决：先修复配额等待，再解决执行槽隔离和数据库公平 Claim。当前 PostgreSQL、gRPC、DRR、ResourceGovernor 足以承载一期改造，无需增加 Kafka 或 RabbitMQ。**

