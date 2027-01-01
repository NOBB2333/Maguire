# Maguire 最终只读复签报告

**最终签署意见：不通过，暂缓最终签署。**

数据库侧改造基本通过核验，但 ResourceGovernor 仍存在生命周期竞态，且发现远程 Worker 完成任务时依旧会触发控制面重复查询。

## 一、仍需关闭的问题

### P1-01：Dispose 后仍可能发放新 Permit

[ClusterResourceGovernor.cs:335](</Users/wong/Code/_Github_my/Maguire-V7/Maguire.Framework/src/Maguire.Scheduling/ClusterResourceGovernor.cs:335>)、`:370`、`:509`

存在以下执行时序：

1. 申请者获得 Semaphore，通过 `_disposed` 检查。
2. Governor 执行并完成 Dispose。
3. 原申请者继续调用 Authority，或者收到此前发出的授权响应。
4. 注册 Grant 并返回 Permit。

需要协调在途授权与 Dispose，并对关闭期间收到的 Grant 执行安全结算。

此外，`:1911–1927` 的 `CaptureWaitSignals()` 分别在两把锁下获取 Generation 和 Signal，仍可能取得不同代的数据。建议统一原子获取和发布。

### P1-02：异步额度释放遗漏并发唤醒

[ClusterResourceGovernor.cs:1604](</Users/wong/Code/_Github_my/Maguire-V7/Maguire.Framework/src/Maguire.Scheduling/ClusterResourceGovernor.cs:1604>)

`CompleteHttpConcurrencyAsync()` 在额度结算完成后，仍调用 `NotifyWaiters()`。

新的并发等待者监听 `_concurrencyChanged`，因此异步释放成功后仍可能等待最多 500ms 才重新申请，造成吞吐回退。

这里应调用 `NotifyConcurrencyChanged()`。

### P1-03：远程任务完成仍触发控制面查询

`MaguireRuntimeHostServices.cs:72–80` 中，`NotifyWorkAvailable()` 会增加 ControlGeneration。

但以下两条正常任务处理路径仍调用该方法：

- `MaguireClusterGrpcService.cs:586`，远程任务释放。
- `MaguireClusterGrpcService.cs:701`，远程任务提交成功。

因此，**worker-local-02 每次通过 gRPC 完成任务，仍可能触发 worker-local-01 重新查询节点状态及插件清单。**

应将普通工作通知与控制状态变更通知彻底分开。

## 二、其余改动核验结果

| 改动 | 结论 |
|---|---|
| 同键申请锁内发布冷却 | **通过** |
| 普通字节释放与速率等待隔离 | **通过** |
| 冷却表有界淘汰 | **通过** |
| PG / SQLite 极低 RPS 时间裁剪 | **通过** |
| 公平游标按选取顺序更新 | **通过** |
| 事务提交后推进公平游标 | **通过** |
| 合并 Worker 围栏查询 | **通过**，原事务行锁及 fencing 校验完整保留 |
| Run 完成前置检查 | **通过**，事务内仍有权威复核 |
| 500ms 空 Claim 退避 | **通过**，事件唤醒保留 |

未发现本轮改动引入的 P0 数据丢失、配额超发或数据库锁序倒置。

## 三、测试仍存在一个验收漏洞

[ResourceGovernanceUnitTests.cs:862](</Users/wong/Code/_Github_my/Maguire-V7/Maguire.Framework/tests/Maguire.Tests.Unit/Scheduling/ResourceGovernanceUnitTests.cs:862>)

```csharp
await Assert.ThrowsAnyAsync<Exception>(
    () => waiter.WaitAsync(TimeSpan.FromMilliseconds(500), ct));
```

该断言同样接受 `TimeoutException`。即使等待者没有及时退出，测试依然可能通过。

应明确断言 `ObjectDisposedException`，并增加 Dispose 与在途授权交错执行的测试。

---

**本轮数据库优化可以通过子项验收。整体代码仍需关闭以上三项问题，尤其是 Dispose 生命周期竞态。**

`git diff --check` 已通过。构建和 350 项测试通过为用户提供的结果，本轮未重新执行测试，未修改任何文件或数据库。

