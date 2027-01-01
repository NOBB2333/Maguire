# Maguire V7 三批改动施工单（拍板稿）

**原则：保留现有底座、URL、权限体系，重建 Host 契约适配层。禁止猜字段、静默降级、虚假成功。**

## 第一批：Platform 后端修复

统一在 `XiHan.BasicApp.Maguire` 实施。优先复用 SDK 1.1.0 的 `Remote*` 模型，补充缺失的强类型请求 DTO。

### 1.1 按文件施工

下表中的操作类均修改 `HandleAsync`。

| 文件/操作 | 精确改动 |
|---|---|
| `MaguireRuntimeGateway` | 拆分单域解析、联邦查询、写入解析。新增强类型 `GetAsync<T>`、`SendAsync<T>`，保留 Host coverage、错误码、采样时间 |
| `MgClusterOperations` | `GetMgClusterTopology`、`PreviewMgWorkerDrain` 先 Resolve 一次，再并发纯 HTTP。补 workers/activity 遥测，有界并发 |
| `MgRunOperations` | `GetMgRun` 同样处理四路查询。`ListMgRuns` 使用 `RemoteRunsCatalogPage`，映射明确的运行列表 DTO |
| `MgDashboardOperations` | Overview 读 activeRunCount、browserSessions.activeSessionCount。OutputStats 改 `/v1/outputs/summary`，指定 Run 时保留原路径。Coverage 改为运行域健康 |
| `MgPackageOperations` | Register 使用 `/v1/packages/uploads` 或 sourcePath 安装；Activate、TransitionPackageAsync 校验 HTTP 和业务 status 后更新本地，失败禁止改默认版本；删除矩阵回退 |
| `MgRunOperations` 写入 | Create/Append 构造 `tasks[{kind,targetName,input,sourceId}]`，明确 sealInput。SendRunControlAsync 传 mode、expectedRevision、idempotencyKey。没有原始输入快照时禁用重跑 |
| `MgPlanOperations` | Create 使用 `RemoteCreatePlanRequest`，补 planId、targetOperation、timeZoneId、spiderVersion；读取 plan.planId。List 增加 spiderId。删除 DELETE/Trigger 兼容回退 |
| `MgFailureOperations` | List/Preview 使用 mode、eventKind、includeSummary；读取 summary.totalCount。移除不支持的 errorCategory 筛选，重放绑定不可变预览集合 |
| `MgDeliveryOperations` | 订阅使用 `RemoteCreateSubscriptionRequest`；Outbox 始终查询 `/v1/outbox`，独立新增投递尝试查询；重放 `/v1/outbox/{eventId}/replay` |
| `MgServiceOperations` | SandboxTry 封装 input、tenantId、spiderVersion、sourceId、waitTimeoutMs。202 记 pending，按实际结果完成投影。客户入口未实现前移除生产调用示例 |
| `MgRuntimeOperations` | Test 读取 storageProvider、整数 schemaVersion、health.storage。删除未实现的 mTLS 选项 |
| `MaguireMetricSamplerJob` | SampleRuntimeMetricsAsync 改真实指标；等待使用 `/v1/cluster/wait-age-histogram`；PersistBucketsAsync 移除 default 租户硬编码。无真实来源的计数暂不展示 |
| `MgCallOperations` | Summary 服务端按时间桶聚合；Reconciliation 统一账期、时区和额度类型，去除500条静默截断 |
| `MgResource/ResultOperations` | 一次快照派生阻塞数据；结果筛选改 businessKey，透传 nextCursor；补资产内容读取 |

注意 SDK 现有 `CreateRunAsync` 不支持初始 tasks，`InvokeAsync` 缺少部分版本和来源参数。需补重载或使用专用 DTO，不能直接替换后丢失参数。

### 1.2 租户边界拍板

**不新增 `X-Maguire-Tenant-Id`，删除现有无效头。**

- Gateway 根据登录主体、运行域授权解析可信 TenantId。
- 查询接口按 Host 契约传 `tenantId` query，创建接口传 body，禁止客户覆盖。
- ID 型操作由 Host 校验资源归属。业务请求优先使用租户绑定凭据，管理员凭据限独立运维路径。
- Platform 14 表逐一明确所有者，补租户过滤及唯一索引；完成前限制敏感管理权限。
- 所有运行时写操作要求明确 runtimeCode 或服务端已绑定的单域，空值拒绝。全部运行域仅允许真实聚合查询。
- BaseUrl 的 Origin 或认证类型变化时清空旧凭据，要求重新配置并探测。

---

## 第二批：前端与交互重构

### 2.1 公共机制

`MaguireContextBar` 仅保留 `triggerRefresh()`，删除 `emit('refresh')` 和全部页面 `@refresh`。

统一查询封装：

```ts
const id = ++seq
const data = await fetchData()
if (id !== seq) return
state.value = data
```

错误与 finally 同样检查序号；切域清空详情和预览。重新导出 OpenAPI、生成前端契约，删除业务字段猜测。

### 2.2 全部16页修正表

| 页面 | 修正 |
|---|---|
| overview | run.*、taskCounts.*、activeRunCount；产出使用统一统计 DTO |
| runs | commandRevision、discoveredCount；progress.ready/running/succeeded/dead；attemptEpoch；等待桶拆 readyCount/retryWaitCount；Completed 改 Succeeded、CompletedWithErrors |
| spiders | 展开 spiderIds，按 Spider 聚合版本；operationId、inputType、outputType、isOpenApi |
| packages | versions[].workerStates、pluginState、contentHash、isStale、sanitizedError |
| plans | timeZoneId、fireId、actualTriggeredAtUtc；重叠策略 Allow/Queue/Forbid/ReplaceCancelActive；错过策略 Skip/FireOnceCoalesced/CatchUpBounded |
| failures | currentTaskState、attemptEpoch、occurredAtUtc；未采集耗时显示未知 |
| cluster | activity.activities、processSample、volumeSample；分区按 ownerWorkerId 关联 |
| resources | scopes、inUseConcurrency、waiters.currentWaiting、policyRevision、totalHttpInUse；删除虚构九行默认数据 |
| results | run.runId、schemaId、validRecordCount、fileReferenceCount、totalLogicalBytes、deduplicatedPhysicalBytes |
| deliveries | kind、isActive、eventTypeFilter、eventId、deliveryState、claimEpoch；状态使用 Succeeded/DeadLetter/RetryWait/InFlight/Pending |
| services | 区分 dryRun、pending、成功、失败；展示真实投影 |
| calls | 服务端趋势；跳转携带运行域、租户、RunId |
| runtimes | 正确展示存储、Schema、认证状态 |
| datasources | 展示策略是否实际生效 |
| clients | 切换清空下级选择，服务目录按运行域分页 |
| alerts | 未接入规则评估前明确标记能力状态 |

### 2.3 菜单拍板

**保留全部 `/maguire/*` URL。**

```text
工作台      总览
数据采集    爬虫中心、调度中心、运行工作台、数据源、采集成果
开放服务    API服务、客户授权、调用对账、订阅投递
系统运维    运行域、集群节点、资源配额、告警中心
```

Packages 纳入爬虫中心，Failures 纳入运行工作台。

抽取共享 `PlanList`、`PlanEditor`。Spider 详情增加调度计划 Tab，全局 plans 复用同一组件，支持 `?spiderId=weather&action=create`。按选定版本加载真实 Operation 下拉，支持跟随默认版本或固定版本，彻底删除 `crawl` 默认值。

---

## 第三批：Framework 同步修复

| 问题 | 最小改法 |
|---|---|
| Plan/Subscription 历史串租户 | 双数据库增加永久 ID 归属登记，删除保留归属，禁止跨租户复用；历史查询增加归属校验。旧记录无法确定归属时隔离 |
| CreatePlan 并发 | `UpsertPlanAsync` 检查受影响行数，冲突拒绝；创建后回读再次校验租户。SQLite、内存实现保持一致 |
| 遥测过期 | 新增 `IsTelemetryStale`，依据 TelemetryUpdatedAtUtc 独立判断。过期数据不参与聚合，coverage 标 partial |
| SecretRef | `CreateSubscriptionAsync` 返回 secretRef，与列表、PATCH、SDK统一 |

保留现有删除后查询404、重复删除false、跨租户拒绝语义。新增持久化变更走版本迁移。

## 四、真实数据验收门禁

| 示例 | 必须验证 |
|---|---|
| Weather | forecast.cities 派生 forecast.city；计划触发、任务数、结果数、RunId 全链一致 |
| GoldQuote | gold.snapshot、gold.symbol；报价非空、来源降级、缺失品种、失败重放 |
| FxRates | rates.latest、rates.pair；指定币种、真实输入、异步受理、结果与调用日志关联 |

每个示例同时抓取 **Host JSON → Platform DTO → 浏览器 DOM**，逐字段断言真实值一致。

额外门禁：

- PostgreSQL 并发请求拓扑、详情、排空预览，无500。
- 每次刷新每个业务接口仅调用一次。
- 双租户、双运行域交叉读写拒绝。
- 模拟 Host 不可达、卸载失败、过期遥测、DLQ 重放。
- 真实非零数据不得显示零，缺失值不得伪装成功。
- 商业 API 完整认证、授权、扣费、退款另设独立验收门禁。

**执行顺序：第一、三批可同步施工，稳定契约后实施第二批，最后统一重启并联调。三批全部通过前不签署生产验收。**

本轮仅拍板方案，未修改文件、未重启服务。

