# Maguire 本轮代码独立核验报告

**验收结论：有条件通过性能方向评审，暂不通过代码最终验收。**

已审查指定五个文件的 Git Diff、关联调用链和事务逻辑。发现 **3 项 P1 问题，以及若干 P2 缺陷**。暂未发现本轮改动引入的 P0 数据丢失或配额超发问题。

本轮仅做静态核验。`git diff --check` 通过，用户提供的构建、测试及运行数据未独立复测。未修改文件、写库或提交。

## 一、P1 问题

### P1-01：共享冷却记录存在竞态

**位置：** [ClusterResourceGovernor.cs:492](</Users/wong/Code/_Github_my/Maguire-V7/Maguire.Framework/src/Maguire.Scheduling/ClusterResourceGovernor.cs:492>)、`:559`

当前执行顺序为：

```text
等待者 A 获得申请锁
    ↓
PostgreSQL 返回 RateLimit
    ↓
释放申请锁
    ↓                 等待者 B 获得锁
记录 RateCooldown     查不到冷却记录，再次请求 PostgreSQL
```

释放 Semaphore 发生在记录冷却之前，因此高并发下仍可能连续产生重复申请。

**修复建议：** 将限速结果计算及冷却记录移入现有同键 Semaphore 临界区，在释放申请锁之前发布。

### P1-02：策略更新存在丢失唤醒和过期冷却复活

**位置：** `ClusterResourceGovernor.cs:1887–1935`、`:1991–2022`

存在两条可复现的竞态路径：

- 配额拒绝后、进入等待前，策略通知已经触发。等待者随后取得新的 `_policyChanged`，错过通知，继续等待最多 15 秒。
- `NotifyPolicyChanged()` 已清空冷却表，但此前发出的旧策略拒绝响应稍后返回，重新写入过期冷却记录。

`Dispose()` 同样可能遭遇丢失唤醒。`DisposeAsync()` 在完成额度回收和结算循环之后才通知等待者，也会增加关闭延迟。

**修复建议：**

- 增加单调递增的策略变更 Generation。
- 请求授权前捕获 Generation 和信号。
- 发布冷却前校验 Generation，丢弃旧策略的拒绝结果。
- 等待时使用此前捕获的信号。
- Dispose 开始时立即通知等待者，取得申请锁后重新检查销毁状态。

目前 `_cacheLock` 与 `_signalLock` 分段获取，未发现新增的明确锁序死锁，但缺少统一的版本时序约束。

### P1-03：并发耗尽仍可能形成共享唤醒风暴

**位置：** `ClusterResourceGovernor.cs:544–599`、`:1726–1743`

速率等待已经改用 `_policyChanged`，这一方向正确。

但是非 RateLimit 分支在申请失败后仍会释放字节预算，进而触发 `_stateChanged`，唤醒其他正在等待并发额度的任务。

因此，50→100→200→500ms 实际上只是等待超时上限，多个等待者仍可能互相提前唤醒。

**修复建议：** 并发授权拒绝的等待应区分真实额度释放、相关策略变化和普通字节预算释放。利用同键冷却或者独立额度释放通知，避免无效循环。

---

## 二、PostgreSQL / SQLite 令牌桶核验

| 文件 | 核验结果 |
|---|---|
| `PostgresQuotaGrantAuthority.cs:739–770` | 通过，正确取全部不足令牌桶的最大等待时间 |
| `SqliteQuotaGrantAuthority.cs:496–554` | 通过，与 PostgreSQL 行为一致 |
| 事务原子性 | 通过，拒绝时回滚，未提前扣减额度 |
| Reader 生命周期 | 通过，PostgreSQL 和 SQLite 均在 Reader 释放后执行回滚 |

还有两项 P2 边界问题：

- **极低 RPS：** `TimeSpan.FromSeconds()` 在极端正数 RPS 下可能发生溢出，应在转换前限制时间范围。
- **冷却表容量：** `ClusterResourceGovernor.cs:2015–2017` 达到 256 项后可能清空全部有效冷却，引发集中重试。建议淘汰单项或采取保守退避。

---

## 三、多 Spider / Run 公平 Claim 核验

### 已通过的部分

[PostgresFrontierStore.cs:1225](</Users/wong/Code/_Github_my/Maguire-V7/Maguire.Framework/adapters/Maguire.Persistence.PostgreSql/PostgresFrontierStore.cs:1225>) 的设计整体合理。

- 保留单租户单 Run 快速路径。
- 复用现有 `ix_runtime_task_ready_run` 索引。
- 使用有界 LATERAL 候选集。
- 保留任务状态、租约及 OwnerEpoch 校验。
- 仅锁定最终选择的任务。
- 未发现新增数据库锁序倒置。

### P2-01：轮转游标更新顺序不可靠

`PostgresFrontierStore.cs:1463–1471` 按 `UPDATE ... RETURNING` 的返回顺序更新游标，而 PostgreSQL 不保证该返回顺序与候选排序一致。

例如两个同优先级 Spider，每批 Claim 三个任务：

```text
调度选择：A1 → B1 → A2
数据库返回：A1 → A2 → B1
```

可能造成 A 在下一轮继续获得额外名额。

此外，游标更新早于数据库事务最终提交，事务回滚仍会推进内存游标。

**建议：** 按实际候选选择顺序更新成功 Claim 的游标，并在事务提交后发布。

### P2-02：优先级仍是绝对优先

`PostgresFrontierStore.cs:1334–1340`：

```sql
ORDER BY priority_bucket DESC,
         spider_rank ASC,
         spider_order ASC,
         run_rank ASC,
         run_order ASC
```

符合现有优先级排序设计。同优先级 Spider 可以公平穿插，但持续存在高优先级任务时，低优先级 Spider 仍可能饥饿。

建议明确契约为**同优先级公平轮转**。本轮无需引入专属槽位。

### P2-03：SQL 候选探测存在扩展边界

`PostgresFrontierStore.cs:1278–1317` 每个活跃 Run 最多探测 64 条任务，但参与探测的是所有符合条件的 Running Run。

因此候选集实际规模为：

```text
活跃 Run 数量 × 每 Run 探测上限
```

另外，最多四轮竞争重试可能因候选头部被锁定而返回空结果，即使后方仍存在可 Claim 任务。

建议后续补充分片级就绪 Run 过滤及锁竞争压测。现有 128 项裁剪属于软清理阈值，无法严格限制大量活跃 Run 时的内存占用。

---

## 四、新增测试有效性核验

新增测试存在三个明显的覆盖缺口。

| 位置 | 问题 |
|---|---|
| `ResourceGovernanceUnitTests.cs:792` | AutoThrottle 默认关闭，`RecordThrottleFeedback()` 直接返回，实际上没有触发计划验证的无关唤醒 |
| `:807–809` | 初始冷却为 2s，策略修改发生在约 0.5s，随后允许再等待 2s。即使策略即时唤醒失效，测试仍可能通过 |
| `:840–865` | Mock Authority 同步返回，缺少可控制的异步竞态窗口及真实策略通知 |

现有测试可以证明基本冷却行为，但不足以关闭上述 P1 问题。

建议至少补充：

- 多等待者在首个拒绝响应返回时竞争申请锁。
- 策略修改发生在拒绝响应返回前及进入等待前。
- Dispose 与速率等待并发。
- PostgreSQL 多 Spider、多 Run、奇数 ClaimBatchSize 连续轮转。
- PostgreSQL、SQLite 多令牌桶等待时间取最大值。

---

## 五、新实测数据库开销的根因

### 1. 空 Claim 回滚确实存在

[PostgresFrontierStore.ClusterSharding.cs:291](</Users/wong/Code/_Github_my/Maguire-V7/Maguire.Framework/adapters/Maguire.Persistence.PostgreSql/PostgresFrontierStore.ClusterSharding.cs:291>)：

```csharp
if (claimed.Count == 0)
{
    await tx.RollbackAsync(ct).ConfigureAwait(false);
    return claimed;
}
```

这是显式设计的回滚路径。

假设四个分片由双 Host 共同持有，则：

| 场景 | 理论空 Claim 频率 | 实测 |
|---|---:|---:|
| 空闲，500ms 退避 | 4÷0.5 = 8/s | 8.0 rollback/s |
| 有在途任务，200ms 退避 | 4÷0.2 = 20/s | 19.94 rollback/s |

**两组数据高度吻合。**

直接将 Rollback 改为 Commit 无法减少查询、锁竞争和对象分配，而且 `ClaimCoreAsync:1058–1094` 可能已执行 RetryWait 提升，改变提交方式会改变事务语义。

### 2. `cluster.worker` 56 次/s 扫描存在重复查询

一次 `ClaimFencedAsync` 至少两次读取 `cluster.worker`。

- `PostgresFrontierStore.ClusterSharding.cs:410–441` 验证 Worker 状态和 incarnation。
- `PostgresFrontierStore.cs:921–942` 再次读取 Worker 状态、incarnation 和 Zone。

第一次查询已经取得行锁，第二次可以复用第一次返回的授权信息。

20 次 Claim/s 即可产生约 **40 次/s Worker 表查询**，再叠加心跳、续租、状态检查和提交围栏，足以解释目前的数量级。

`seq_scan` 是数据库顺序扫描计数，小表采用顺序扫描很正常。应进一步定位 SQL 调用量，而非强制改用索引。

### 3. Coordinator 仍存在重复完成检查

`MaguireRuntimeHostServices.cs:2081–2083` 对仍在运行的封口 Run 持续调用 `TryFinalizeRunAsync()`。

该方法 `PostgresFrontierStore.cs:629–663` 先锁定 Run、聚合分片计数，再判断是否仍有待处理任务。

这会重复读取：

- `runtime.run`
- `runtime.run_partition_counters`
- `runtime.task`

同时，`MaguireRuntimeHostServices.cs:490–498` 每次普通 WorkGeneration 变化都会重置节点状态检查和插件同步周期，任务完成也会触发这条路径。

这进一步解释了 `worker-local-01` 的额外 CPU 与分配开销。

---

## 六、最小修复顺序

| 优先级 | 建议 |
|---|---|
| P0 性能优化 | 修复冷却发布和策略通知竞态 |
| P1 | 合并 Claim 中两次 Worker 权威状态查询，保留现有事务锁和 fencing |
| P1 | 对连续空 Claim 增加分片级负缓存、就绪通知及到期兜底重查 |
| P1 | Coordinator 先执行轻量待完成判定，仅对可能完成的 Run 进入完整终结事务 |
| P2 | 分离普通任务 WorkGeneration 与插件、节点管理状态变更通知 |
| P2 | 减少 gRPC 重复插件版本编码和空 Claim 请求分配 |

## 最终签署意见

- **令牌桶最大等待时间计算：通过。**
- **速率等待隔离设计：通过，具体并发实现需修复。**
- **公平 Claim SQL：基本通过，仍需补充轮转与竞争验收。**
- **整体代码：暂缓最终签署。**

Run 1602/1603 已提供限速优化有效的实测证据。下一步应集中解决上述三个 P1 竞态，并消除无效 Claim 事务及重复查询。当前无需扩大至专属槽位或防死循环看门狗。

