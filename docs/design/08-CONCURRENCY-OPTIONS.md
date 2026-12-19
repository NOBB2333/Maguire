# 08 · 全局并发、配额与动态配置

## 1. 三个不同概念

Concurrency=实际正在占用某类资源的数量；Rate=单位时间请求发放额度；Backlog=待执行任务数。三者不同。Scrapy 的 CONCURRENT_REQUESTS 属于单节点实例，而 Maguire 目标为整个集群的真正全局预算，并支持单 Spider、Run、Worker 等不同范围。

```json
{
  "Maguire": {
    "Concurrency": {
      "GlobalRequests": 1000,
      "PerWorkerRequests": 200,
      "PerTenantRequests": 500,
      "PerSolutionRequests": 300,
      "PerSpiderRequests": 100,
      "PerRunRequests": 50,
      "PerSourceRequests": 30,
      "PerDomainRequests": 30,
      "PerIpRequests": 20
    },
    "RateLimit": {"GlobalRps": 500, "PerSourceRps": 20},
    "Pipeline": {"ParseSlots": 16, "StorageSlots": 32, "FileSlots": 20, "BrowserSlots": 5},
    "Resource": {"MaxBufferedBytesPerWorker": 536870912},
    "AutoThrottle": {"Enabled": true, "MinConcurrency": 10, "MaxConcurrency": 200}
  }
}
```

这些为示例配置，非推荐生产值。未配置的 scope 使用上级默认或明确无额外限制（不解除全局及授权上限）；0 明确定义为禁止新准入，不用魔法值表示无限。不同 scope 同时满足，不是直接累加；租户/Spider/Run/Source/Domain/IP 是交叉限制，不能简单用一棵树表达全部。公平调度按 Tenant/Solution/Spider/Run/task class 与成本 DRR；各来源授权额度独立共享。并发统计贯穿 body 读取/Dispose，不能只统计 headers；Rate 按实际物理请求（重试、重定向、Range 同样计入）。命令式/声明式/开发远程传输共用准入协议；不同 worker 不各自分配整套全局限额。

## 2. 动态配置与故障

`GET/PATCH /v1/resource-policies/{scope}/{id}` 支持 revision、幂等、审计、有效策略/当前占用/等待原因。降低并发时不发新许可直至已占用自然降至新上限；配置应用中 vs 已满足新上限必须区分，不承诺瞬时下降。提高不得突破授权上限；AutoThrottle 只在所有硬约束内反馈调节，不能代替限流。集群 grant ID、TTL/fence、过期/归还按总体§8/12，网络失联保守，不重复授予。严格并发不能在旧请求仍可能在途时重新发出同一并发许可；需证明到期停止或保守等待最大 deadline。可配置实时查询独立服务等级/保留份额，不挤死批任务。CPU/byte/disk/browser 独立占用；禁止持有父 HTTP permit 等待子 HTTP。

## 3. D08

4 Worker、多个 Spider/Run、2 tenant/2 source；模拟源计数与资源观测一致；1000→500 降额在途自然排空，无新的超额准入；模拟故障/重试/Range/重定向，零未授权超发；动态查询与批量混跑，公平性见 P14；报告实际 wait、全局 in-flight、RPS、byte budget；不能仅凭单 Worker SemaphoreSlim 测试宣布集群支持。严格源授权约束是硬门槛，吞吐/延迟为挑战。

## 4. 全局及分段资源的实现细则

参见 [三张架构图](../architecture/ARCHITECTURE-DIAGRAMS.md)。租户可代表商家或客户，Solution 为业务分组；同一 Spider Package 可被多租户引用，默认 Spider/Run 限额按租户及 Solution 实例作用域计算，另有可选跨租户同 Spider ID 总上限，不能因版本切换而无意翻倍。示例配置里的 Per* 是默认值，精确覆盖规则采用 scope key + revision；最具体配置覆盖同 scope 默认值，跨 scope 的约束全部同时满足。

| 全局 | 商家 | Solution | Spider 上限 | Run 示例 |
|---|---|---|---|---|
| 1000 | A=100 | 商品=100 | 价格=60，详情=40 | 价格 Run1=40、Run2=30；两者合计仍≤60 |
| 1000 | B=300 | 商品=300 | 价格=200，详情=150 | 可超订上限，不预留350 |
| 1000 | C=500 | 商品=500 | 价格=350，物流=250 | 合计仍≤500 |

三个商家上限合计 900，最多可用 900（假设无其他租户且其他约束不更紧），剩余 100 不会自动突破任何商家的硬上限。若追加商家 D=300，总名义上限1200，但同时网络请求最多1000；DRR 分配可用机会，不做固定资源切片。跨商家相同数据源的授权、域名、IP 及 Worker 限额继续横切检查。实际可发放数量为所有适用范围剩余量的最小值，再考虑速率与阶段资源；不是取各配置的最小值就能直接发放（现有占用不同）。

### 4.1 许可协议

`ResourceGovernor` 为唯一准入入口，Scheduling 提供调度/本地计数与权威适配端口；PG 为默认权威授权存储，Redis/Garnet 通过契约评测后可作为独立选定的配额权威（不得两者同时对相同资源发许可）。跨 Redis Cluster hash slot 的多键操作不能假装原子；默认同一配额域单 hash slot 或 PG 事务，后续可经证明采用层级批量分配。Worker 向权威申请小批量可分配 credits，权威原子扣除全部 scope 的预算；本地消耗是分配额度的子集，不给每个 Worker 完整全局额度。grant 包含 grant ID、scope 向量、数量、资源类型、policy revision、owner/incarnation、有效期、可证明安全回收条件。空闲额度归还/短批次降低闲置；权威不可达时仅能使用仍有效已发额度，不能新发。不得用 Redis Pub/Sub 消息、心跳或 Task lease 单独证明并发资源已释放。

- 并发许可：实际占用期归还（幂等），失败/取消也必须释放；跨节点失联时并发 grant 到期不代表网络请求结束，回收须收到可靠结束确认或有经过验证的停止边界；否则冻结对应额度等待恢复/人工核验，不保证网络分区时无限可用。远端服务器可能继续处理已断开的请求，若授权语义是服务端处理并发而非本地在途连接，需要源端协议/证明，不能声称单靠本地关闭连接可保证。
- 速率许可：按每次物理发送计量；已发 token 即使 HTTP 失败也不能归还；未使用 token 只有确认未发送并符合窗口协议时可安全处理。Token Bucket 明确 burst capacity 与 refill，严格滚动窗口按源协议选 SlidingWindow/等价权威实现，不混淆平均速率和硬窗口。
- 多 scope：本地一次原子 reserve 或确定顺序尝试、失败全归还，等待者不持部分许可；分布式 grant 事务同时计入父和横切预算；禁止多个协调器读取剩余值再各自发放。统一取消与 Dispose、重复归还检测、旧 revision 拒绝、申请超时与重试抖动。

### 4.2 阶段预算和执行所有权

| 阶段 | 获取与持有 | 释放/约束 |
|---|---|---|
| Claim/Task | Worker active task、lease、预取上限 | 终态/安全释放，预取不等于 HTTP permit；等待重试回 durable queue |
| 业务处理 | CPU slot 按实际可控计算段/执行池 | 网络等待前释放；任意 async 用户代码不保证精确 CPU 调度，需明确计算入口及运行时测量，禁止声称自动拦截每条指令 |
| HTTP | 同时取得所有适用并发 scope + rate token；临时签名在实际准入后构造 | 请求 body 读取结束、取消并释放响应所有权后归还；重定向/重试/Range 各次实际发送计量 |
| 文件/流式 | FileSlot、HTTP 许可、每块 byte credits、带宽及目标写入预算 | 块用完归还；不缓存完整文件；读取和 sink 写入可重叠 |
| 浏览器 | BrowserSlot 及授权网络策略 | Page/Context 释放；子资源请求仍需执行合法授权计量，能力不足的 provider 不得宣称严格 HTTP 配额 |
| Parse | CPU slot 和必要输入内存预算 | 完成归还；等待存储不占 CPU slot |
| Commit/Sink | 独立 StorageSlots、队列/字节额度 | 事务完成或回滚释放；不等待网络子请求持 DB transaction |

局部限流采用 `System.Threading.RateLimiting` 的 ConcurrencyLimiter/TokenBucketRateLimiter/FixedWindow/SlidingWindow 或等价 BCL 组合；有界 Channel 负责排队。官方参考：[ConcurrencyLimiter](https://learn.microsoft.com/dotnet/api/system.threading.ratelimiting.concurrencylimiter)。原生限流器不等于集群配额权威；不能用每个 Worker 的同值 SemaphoreSlim 冒充全局限制。禁止为每条请求单独创建 limiter；按有限 active scope 复用，空闲回收且不丢仍在途的记账。

### 4.3 动态变更与公平性

配置管理用版本化 scope 策略，包含生效状态 Applied/Draining/Satisfied（命名可细化）、current in-flight、available、granted、pending、wait reason。降额 1000→500 时停止超出新额度的发放，撤销可确认未使用 credits，已在途自然结束；所有节点确认策略或旧授权安全失效后方可声明新约束生效。严格源授权硬降额若需立即停止则走显式取消及安全确认，不能假装瞬时全局下降。速率限制变更不得重置令牌桶而引入额外突发。DRR 按租户/Solution/Spider/Run/task class 成本调度，不让无资格的队首任务阻塞其他来源；适度优先级、aging、实时保留及批任务最低服务份额需测试。限额不是公平权重、也不是保证吞吐量。

### 4.4 规范作用域键语法（Canonical Resource Scope Keys，设计补充）

控制面（`GET/PATCH /v1/resource-policies/{scope}/{id}`）与数据面（`LocalResourceGovernor` / `ClusterResourceGovernor`）必须共享同一套严格键格式，拒绝无法匹配的别名（防止“校验通过、写入成功，但运行时不生效”）：
- `Global` 唯一规范键为 `"global"`（禁止 `"default"` 等不可匹配别名）；
- `Source` / `Worker` / `Tenant` 禁止携带 `tenant:` 前缀；
- `Solution` / `Spider` / `Run` 支持共享裸键（需管理员权限）与租户限定键 `tenant:<tenantId>:<id>`；数据面准入须同时匹配对应裸键与租户限定键，Run 级裸键须经权威 `IRunStore` 验证租户归属，且 Run 终态淘汰时同步清理两类键；
- `Stage` 许可（`Browser` / `Storage` / `File`）使用独立于 HTTP `_scopes` 的计量容器（按 `(stageKind, scopeKey)` 隔离），不得与 HTTP 并发槽互相挤占。

D08 补充硬门槛：按图 A/B/C/D 模拟 4 Worker；验证每层 in-flight 与模拟源实测一致（含流式 body、POST、重试、Range、重定向、并发请求），超订时全局≤1000且各 scope 未超发；同商家两个 Run 不突破 Spider；跨商家共用源的额度不翻倍；重复 grant/归还、Coordinator 双发、Worker kill、网络分区、过期但仍在途、Redis/PG 切换及动态降额逐项故障注入。验证 CPU 等待释放、文件内存峰值、Observer 开关无配额差异。未能证明严格约束的适配器不得生产启用。P14 公平和吞吐挑战沿用总纲，不用一次正常路径测试宣布通过。
