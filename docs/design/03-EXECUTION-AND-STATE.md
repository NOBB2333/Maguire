# 03 · 非线性执行、任务状态与上下文

## 1. 三平面与真实数据流

```mermaid
flowchart TD
  subgraph Control[控制面]
    API[Host API / CLI / Plan] --> REG[Plugin Registry / Run Manager]
    REG --> SC[Scheduler / Coordinator / Resource]
  end
  subgraph Data[数据面]
    F[(Durable Frontier / Task / Attempt)]
    ST[(Result / Session / Assets / Outbox)]
  end
  subgraph Execution[执行面 · Worker]
    W[Execution Engine / version pin]
    S[Spider Operation / Handler]
    E[RequestExecutor]
    D[Downloader / Transport]
    C[Commit coordinator / Pipeline]
    W --> S
    S -->|controlled send| E --> D
    D -->|owned response| S
    S -->|effects / terminal outcome| C
  end
  SC --> F
  F -->|claim| W
  C -->|durable child tasks| F
  C -->|results / assets / events / state| ST
  SC -.quota / placement.-> E
  REG -.artifact version.-> W
```

不强制所有业务数据经过 Downloader。Processor 是调用业务 Handler、响应生命周期管理及必要解析工具，不是另一个业务实现。ExecutionEngine 才负责流转，轻量全局 Observer 仅旁路观测 Run/Attempt/Request（不决定流向），Pipeline 负责结果分支；提交协调器统一处理结果、派生、终态、事件。每个 Handler 可产生 0..n 项多种输出；空输出也有可追踪终态。一个输入可产生动态树、循环、汇聚；不预先构造整个 DAG。

## 2. 身份及恢复

Task 是最小 durable/retry/fence 单元，不等于 HTTP request。命令式一个 Task 可完成多次受控网络请求；失败恢复默认重放整个 Operation，必须明确安全重试策略，不能恢复 CLR await 栈。需要细粒度恢复时把长流程显式拆为 durable Task/Checkpoint；每步保留业务输入、handler/operation ID、schema/version/hash、session ref。禁止创建每次 HTTP 的强制独立 PG Task 行；网络尝试通过 trace/计数与 Task Attempt 关联。声明式 Task 可在输入无短时状态时直接保存 RequestSpec；需要重新签名时排队 Operation 输入而非已签名请求。保留总体 R01–R18 原子派生与租约协议。

| 状态作用域 | 内容 | 生命周期/限制 |
|---|---|---|
| Attempt local | C# 临时变量、Response owner、短期签名 | 只在执行中，不持久化 |
| Task input/context | SKU、FileId、cursor、业务关联、持久 session ref | 版本化，恢复可读取；不存 CLR 对象 |
| Session | Cookie、Token、网络亲和、凭据引用 | 按授权作用域隔离、TTL、并发更新及重建策略 |
| Run | 输入流、检查点、固定 Spider 版本及配置快照 | durable，禁止共享任意可变对象 |
| Tenant | 权限、授权、独立配额、业务引用 | 不跨租户泄露；公共数据共享须明确授权 |

Session 可由框架持久化引用或仅绑定 Worker；如果不可迁移，应记录亲和及重建策略，不伪装能恢复。不同请求 header 完全独立；不盲继承上游 Cookie/Header。不同系统不是首版业务专项，不为其设计额外引擎，但基本 URI/授权机制可处理合法多来源。临时凭据过期，重新执行必要业务前置步骤，不盲用旧值。源站签名不保存在日志/可观测明文中。

### 长期凭据与编译期元数据权威约束（设计补充）

- **长期凭据托管（`ITenantSecretVault`）**：`TaskSpec` / `Plan` 持久化载荷禁止携带解密后的明文业务密钥；仅存 `secretRef`（并与绑定数据源精确一致），执行期经加密 Vault 动态解析。
- **操作元数据 fail-closed 校验**：`runtime.plugin_version` 须持久化编译期 `[SpiderOperation(IsOpenApi, IsRetryable)]` 完整严格 Schema（显式布尔字段、无空 `spiderId`、无重复键/歧义限定）。未固定版本的定时 `Plan` 在触发事务内必须锁住实际选中版本并重算重试预算：元数据残缺或损坏一律拒绝触发（fail-closed），`!IsRetryable` 强制落为 `max_attempts = 1` / `RetryPolicy.None`，`LeaseLost` 不绕过禁止重试约束。

## 3. 提交和背压

Task claim 不持有数据库事务跨网络。结果、child tasks、checkpoint、outbox、终态按既定原子边界提交；大 fan-out 可分批 durable emit + seal；外部 sink 通过可靠 outbox/idempotency，不能宣称任意第三方 exactly-once。文件先可靠落盘/发布并校验再提交引用；阶段独立资源预算；下游拥塞向前传递。直接结果入库：通过 Pipeline/ResultSink；不让业务逻辑直接改 runtime 权威状态。若业务确需跨库写入，走幂等交付契约。

## 4. 示例与验收 D03

A获取会话→B查询详情；B 同时 EmitResult 与 EmitTask(C)；C 用另一签名 POST 下载文件；也支持 D 从离线 fixture 直接 EmitResult。执行图不能将 B 的结果强制等到 C 完成，除非业务明确依赖。注入 B commit 前后 kill，验证无永久丢失、重复副作用及父成功子缺失；注入 session 失效并验证重建/失败；未知总量必须按总体完成判定。命令式和声明式在相同授权模拟输入下输出一致，恢复粒度如实报告。
