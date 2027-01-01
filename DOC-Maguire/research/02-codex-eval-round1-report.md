# Maguire V7 双仓库深度评估报告

**评审结论：Framework 已经具备比较扎实的分布式爬虫内核，但 Platform 目前仍处于企业控制台迁移后的功能拼装阶段。两者之间存在系统性的契约断裂，现阶段不建议进入生产验收，更不能作为商业 API 平台对外交付。**

你们发现的 A、B、C 三个问题都成立。其中 B 的影响范围远超运行监控页面，已经蔓延到调度、结果统计、集群拓扑、资源治理、事件投递以及运行控制。

最值得警惕的是，**目前有不少操作能够返回成功，页面也能正常渲染，但实际执行的业务语义与用户看到的完全不同。**

---

## 一、评审范围与总体评分

本轮严格只读，没有修改任何文件，没有启动或重启服务，没有执行数据库写入、构建和测试。

实际检查范围如下。

| 项目 | 当前工作区 |
|---|---|
| Framework | `main`，HEAD `fa1d189` |
| Framework 未提交改动 | 61 个已修改文件，5 个未跟踪文件 |
| Platform | 当前目录没有 `.git` 元数据，按磁盘源码评审 |
| Platform 后端 | .NET 11，14 个业务实体，84 个 Operation |
| Platform 导出契约 | 77 个 HTTP 路径，84 个操作 |
| Platform 前端 | 全部 16 个业务页面、公共上下文、数据解析辅助函数及现有测试 |
| 示例爬虫 | Weather、GoldQuote、FxRates |
| 验证性质 | 源码、SQL、DTO、路由、调用链及测试代码静态核对 |

以下评分是架构与交付成熟度判断，不代表自动化测试通过率。500 的具体异常堆栈、真实浏览器渲染和数据库运行行为，本轮没有重新复现。

### 1.1 总体评分

| 评估维度 | Framework | Platform |
|---|---:|---:|
| 架构设计 | 87 | 68 |
| 核心业务完整性 | 83 | 42 |
| 数据一致性 | 76 | 38 |
| 多租户与权限边界 | 72 | 35 |
| 并发与稳定性 | 78 | 46 |
| 可观测性 | 78 | 32 |
| API 契约完整性 | 84 | 31 |
| 自动化测试针对性 | 82 | 28 |
| 产品交互成熟度 | — | 48 |
| 商业交付能力 | 76 | 22 |
| **综合健康度** | **79/100** | **42/100** |

**双仓库联合交付成熟度：49/100。**

Framework 的评分明显高于 Platform。现在拖累整体交付的首要因素是 Platform 对 Framework 的业务理解和接口适配程度。

### 1.2 当前最严重的问题分布

| 等级 | 问题 | 影响 |
|---|---|---|
| P0 | 平台多租户与 Host 租户选择没有形成可信边界 | 存在跨租户读取或操作风险 |
| P0 | 运行时地址变更保留旧凭据 | 存在凭据错误发送风险 |
| P0 | 计划和订阅历史归属使用可复用 ID | 存在跨租户历史数据串读风险 |
| P0 | 包生命周期远端失败仍修改本地状态 | 控制面与执行面产生相互矛盾的状态 |
| P0 | Run 创建、重跑输入契约错误 | 可能创建没有预期任务的运行 |
| P0 | 暂停模式和版本保护未真正传递 | 危险控制动作语义失效 |
| P0 | 失败重放筛选与实际执行范围不一致 | 存在误重放风险 |
| P0 | 商业 API 调用入口和计量执行链缺失 | 当前无法完整对外交付 |
| P1 | 多个 Operation 并发使用同一工作单元 | 500、间歇失败 |
| P1 | 全部 16 个页面存在重复刷新路径 | 请求放大、结果覆盖 |
| P1 | 运行、集群、资源、产出统计大面积字段错位 | 监控结果不可信 |
| P1 | 告警、趋势采样、数据源策略没有业务闭环 | 配置存在但实际效果缺失 |

这里的 P0 包含阻止生产交付的业务缺陷和源码确认的高风险缺口。涉及并发触发、部署权限的风险，下面单独注明证据边界。

---

# 二、问题 A：拓扑接口 500

## 2.1 你的判断高度可信，而且还有另外两个同类接口

后续文件路径采用以下简称。

- `B` = `Maguire.Platform/backend/src/XiHan.BasicApp.Maguire`
- `O` = `B/Operations`
- `U` = `Maguire.Platform/frontend/src/modules/maguire`
- `V` = `U/views`
- `F` = `Maguire.Framework`
- `H` = `F/src/Maguire.Hosting/Api`

### 全量后端并发调用检查

| Operation | 并发数量 | 精确位置 | 结论 |
|---|---:|---|---|
| 集群拓扑 | 3 | `O/MgCluster/MgClusterOperations.cs:100-103` | 高风险 |
| Worker 排空预览 | 2 | `O/MgCluster/MgClusterOperations.cs:143-145` | 高风险 |
| Run 详情 | 4 | `O/MgRuns/MgRunOperations.cs:70-74` | 高风险 |
| Dashboard 总览 | 3 | `O/MgDashboard/MgDashboardOperations.cs:49-52` | 此处调用方式合理 |

在当前 Maguire 模块里，共发现这四组 `Task.WhenAll`。

前三组存在同一种问题。

例如拓扑操作同时发起：

```csharp
var capTask = gateway.QueryRuntimeAsync(...);
var workersTask = gateway.QueryRuntimeAsync(...);
var partsTask = gateway.QueryRuntimeAsync(...);

await Task.WhenAll(capTask, workersTask, partsTask);
```

继续向下追踪。

| 调用层级 | 文件位置 | 实际行为 |
|---|---|---|
| Gateway 注册 | `B/MaguireFeature.cs:69-70` | Scoped |
| Gateway 构造 | `B/Infrastructure/MaguireRuntimeGateway.cs:74-80` | 注入同一个 SqlSugarUnitOfWork |
| QueryRuntimeAsync | `MaguireRuntimeGateway.cs:231-246` | 每次先查询运行时连接 |
| ResolveRuntimeAsync | `MaguireRuntimeGateway.cs:137-161` | 调用 `ConnectionFor`、`FirstAsync` |
| HTTP 请求 | `MaguireRuntimeGateway.cs:326-375` | 解析完成后才实际访问 Host |

因此一个拓扑 HTTP 请求内部，会并发执行三次相同的数据库运行时解析。

在共享 PostgreSQL 连接的情况下，这完全符合 Npgsql 并发操作冲突的触发条件。

**根因判断置信度高。** 但本轮没有取得该次 500 的服务端异常堆栈，因此不能把具体异常类型写成已经运行复现的事实。

### 正确的架构处理

Dashboard 已经给出了可复用的实现模式。

1. 在当前工作单元内只解析一次运行时。
2. 获取确定的运行时连接配置。
3. 并发调用纯 HTTP 的 `gateway.GetAsync(runtime, ...)`。
4. 独立处理每个子请求的失败和覆盖度。
5. 聚合成明确的业务响应 DTO。

我不建议把所有 `Task.WhenAll` 都机械改成串行。那会保留重复数据库访问，并且使控制台响应时间进一步恶化。

### 额外发现：排空预览失败仍可执行

`V/cluster/index.vue:217-255、424-432`

排空确认按钮只检查：

- Worker 名称是否匹配。
- 预览是否仍在加载。

没有检查预览是否成功，也没有要求预览结果与当前运行时匹配。

所以排空预览因上述并发问题失败后，用户依然可能提交排空操作。

这是一个实际的危险操作保护缺陷。

---

## 2.2 前端还有更大范围的重复并发问题

**全部 16 个页面都存在双重刷新路径。**

公共组件：

`U/components/MaguireContextBar.vue:126-141`

```typescript
ctx.triggerRefresh()
emit('refresh')
```

一个动作同时：

- 增加 Pinia 全局 `refreshTick`。
- 发出组件 `refresh` 事件。

各页面又同时监听这两种信号。

| 页面 | watch refreshTick | refresh 事件 |
|---|---:|---:|
| overview | 424 | 441 |
| runs | 564 | 593 |
| spiders | 240 | 258 |
| packages | 432 | 452 |
| plans | 439 | 457 |
| failures | 392 | 410 |
| cluster | 330 | 349 |
| resources | 317 | 335 |
| datasources | 281 | 300 |
| results | 258 | 276 |
| deliveries | 367 | 385 |
| services | 401 | 420 |
| clients | 742 | 760 |
| calls | 506 | 523 |
| alerts | 448 | 466 |
| runtimes | 314 | 331 |

以上行号均对应 `V/<页面>/index.vue`。

以 Overview 为例：

`V/overview/index.vue:84-98`

一次加载发起六个业务请求。

因此一次自动刷新就会触发两轮加载，即 **12 个业务请求**，还没有计算后端联邦聚合产生的 Host 请求。

公共组件每 15 秒刷新一次。

这会产生三个后果：

- 后端压力被无意义放大。
- 较旧的请求可能覆盖较新的结果。
- 其中一轮提前结束时，可能提前关闭另一轮仍在使用的 Loading 状态。

前端独立 HTTP 请求通常拥有各自的后端请求作用域，因此这个问题与后端共享工作单元的根因不同，但会明显放大已有故障。

还有两个特别危险的竞态。

| 位置 | 风险 |
|---|---|
| `V/clients/index.vue:230-264` | 快速切换商户和应用，旧请求可能把前一个应用的密钥、授权写进当前选择 |
| `V/runs/index.vue:202-220、561-567` | 切换运行域或快速打开不同 Run，旧详情可能覆盖新详情，运行域切换也没有同步关闭原详情 |

建议统一采用单一刷新信号，并对查询使用请求序号或取消机制。写操作必须绑定打开弹窗时的运行域和资源身份。

---

# 三、问题 B：RunId 缺失只是整个契约问题的入口

## 3.1 已确认 Host 的真实结构

Framework：

`H/MaguireOpenControlCatalogEndpoints.cs:104-119`

`H/OpenControlCatalogDtos.cs:8-32`

Host 返回的结构是：

```json
{
  "items": [
    {
      "run": {
        "runId": "123456",
        "spiderId": "weather",
        "state": "Running",
        "commandRevision": 3,
        "discoveredCount": 120,
        "createdAtUtc": "..."
      },
      "taskCounts": {
        "succeededCount": 80,
        "deadCount": 2,
        "activeTaskCount": 38,
        "totalMaterializedTaskCount": 120
      }
    }
  ],
  "nextCursor": "...",
  "hasMore": true,
  "asOfUtc": "...",
  "coverage": "complete"
}
```

这里数值只是为了说明结构，并非本轮运行采样。

Platform 后端：

`O/MgRuns/MgRunOperations.cs:32-44`

将 Host 的原始 Payload 直接透传给前端。

Platform 前端：

```typescript
runId: pickString(item, ['runId', 'id'], '-')
```

显然没有读取 `item.run`。

### 直接受影响的三个页面

| 页面 | 文件位置 | 后果 |
|---|---|---|
| 运行总览 | `V/overview/index.vue:104-111` | 最近运行 ID、Spider、状态和任务数错误 |
| 运行监控 | `V/runs/index.vue:180-190` | ID 变成 `-`，详情入口和操作目标错误 |
| 采集结果 | `V/results/index.vue:85-103` | 无法自动获取最近一次运行，直接清空结果与资产 |

运行列表甚至允许将占位符 `-` 传给详情接口。

`V/runs/index.vue:460-468`

这已经超出纯展示问题。

---

## 3.2 为什么这种问题会大面积发生

Platform 当前形成了这样的调用链。

```text
Framework 强类型 DTO
        ↓
       JSON
        ↓
Platform Gateway
        ↓
    JsonElement
        ↓
Platform OpenAPI
        ↓
 unknown / 通用 JSON
        ↓
Vue pickString / pickNumber
        ↓
 guessed fields + 默认值
```

关键位置：

- `O/MgRuns/MgRunContracts.cs:40、71-74、147`
- `U/composables/maguire-helpers.ts:16-50、89-98`

XiHan.BasicApp 已经提供了完整的契约生成体系，但 Maguire 模块大量使用 `JsonElement` 把业务对象封装起来。

结果是外层请求和响应虽然可以生成 TypeScript 类型，**内部最重要的业务对象仍然缺乏编译期约束。**

例如：

```typescript
pickNumber(item, [
  'completedTasks',
  'succeededTasks',
  'completed',
], 0)
```

真实字段是 `taskCounts.succeededCount`。

这段代码不会报错，不会触发编译失败，甚至不会触发运行异常，只会稳定地展示错误的零。

这是目前 Platform 最大的架构问题之一。

---

# 四、全部 16 个页面契约核对

以下把数据结构错误、请求参数错误、业务功能缺失分开列出。

| 页面 | 契约结论 | 严重程度 |
|---|---|---|
| overview | 大面积错位，统计来源也存在错误 | 🔴 P1 |
| spiders | 将包版本当作 Spider，Operation 字段错误 | 🔴 P1 |
| packages | 安装请求不匹配，生命周期产生假状态 | 🔴 P0 |
| runs | 列表、详情、创建、暂停、重跑均存在问题 | 🔴 P0 |
| plans | 创建参数、调度枚举、时区、历史错位 | 🔴 P0/P1 |
| failures | 失败字段错位，筛选与重放范围不一致 | 🔴 P0 |
| cluster | 并发冲突，拓扑及硬件指标来源错误 | 🔴 P1 |
| resources | 快照结构、配额、阻塞排行错误 | 🔴 P1 |
| datasources | 本地 CRUD 基本匹配，未形成执行约束 | 🟠 P1 |
| results | 自动 Run 选择、结果类型、统计错误 | 🔴 P1 |
| deliveries | 订阅创建、Outbox、DLQ 大范围不匹配 | 🔴 P1 |
| services | 沙盒请求与履约状态错误，商业入口缺失 | 🔴 P0 |
| clients | 本地 CRUD 基本匹配，授权缺少实际执行链 | 🔴 P0 |
| calls | 调用统计与对账口径错误 | 🔴 P1 |
| alerts | CRUD 基本匹配，缺少规则评估闭环 | 🟠 P1 |
| runtimes | 探测字段、认证方式、凭据绑定存在问题 | 🔴 P0/P1 |

## 4.1 Overview — 运行总览

### 缺陷 1：运行汇总读取了不存在的字段

`O/MgDashboard/MgDashboardOperations.cs:65-68`

| 平台读取 | Host 实际提供 |
|---|---|
| `activeRuns`、`runningRuns` | `activeRunCount` |
| `failures`、`failedTasks` | 当前 summary 不提供任务失败总量 |
| `browserActiveSessions` | `browserSessions.activeSessionCount` |
| workers/items | 正确 |

Host：

- `H/OpenControlCatalogDtos.cs:48-58`
- `H/OpenControlCatalogDtos.cs:211-221、248-272`

### 缺陷 2：统一产出统计调用了错误接口

`O/MgDashboard/MgDashboardOperations.cs:219-220`

没有 RunId 时访问：

```text
/v1/runs/summary
```

真正的统一产出统计接口是：

```text
/v1/outputs/summary
```

Framework 已经实现。

`H/MaguireOpenControlCatalogEndpoints.cs:52-53、2070-2102`

前端又继续读错字段。

`V/overview/index.vue:282-297`

| 前端读取 | 正确字段 |
|---|---|
| validJsonRecords | validRecordCount |
| fileCount | fileReferenceCount |
| logicalFileBytes | totalLogicalBytes |
| dedupPhysicalBytes | deduplicatedPhysicalBytes |
| totalJsonBytes | 正确 |

所以即使后端改对接口，页面仍然会错。

### 缺陷 3：业务覆盖率实际计算的是运行时可达率

`O/MgDashboard/MgDashboardOperations.cs:270-294`

后端仅探测 `/v1/capabilities`。

`V/overview/index.vue:311-330`

前端将健康运行时解释为新鲜，将部分可达解释为过期，将不可达解释为缺失。

这个指标的业务定义存在根本错误。

例如：

- 天气爬虫停止采集 15 天。
- 运行时仍然健康。
- Dashboard 仍可能显示 100% 新鲜。

这个图应该先改名为「运行域健康覆盖率」。真正的数据覆盖率必须依据预期采集对象和最后成功产出时间计算。

### 缺陷 4：总览统计的权限耦合

`V/overview/index.vue:84-98`

总览通过一个 `Promise.all` 同时请求 Dashboard、告警和 Runs。

但页面只要求 `DashboardRead`。

`B/MaguirePages.cs:19`

只拥有总览权限的用户，可能因为没有告警或运行读取权限导致整个总览加载失败。

---

## 4.2 Spiders — Spider 目录

**这个页面对 Framework 的 Spider 模型理解有误。**

Host `/v1/spiders` 返回的是包版本列表。

`H/MaguireOpenControlEndpoints.cs:482-489`

`H/OpenControlDtos.cs:177-189`

其核心结构是：

```json
{
  "packageId": "maguire.samples.weather",
  "version": "1.1.0",
  "spiderIds": ["weather"],
  "state": "Active",
  "isDefaultActive": true
}
```

实际前端：

`V/spiders/index.vue:87-99`

尝试读取：

- `spiderId`
- `displayName`
- `versions`
- `defaultVersion`
- `description`

因此单个包含多个 Spider 的包无法正确展开，同一个 Spider 的多个版本也没有正确聚合。

### Operation 详情同样错位

`V/spiders/index.vue:140-146`

| 前端字段 | Host 字段 |
|---|---|
| operationName | operationId |
| mode | 无对应字段 |
| inputSchema | inputType、hasTypedInput |
| outputSchema | outputType、hasTypedOutput |
| description | 正确 |

Host：

`H/OpenControlDtos.cs:191-213`

此外，真实接口并没有提供完整 JSON Schema，前端却将缺失内容展示成 `{}`。

**空对象很容易让用户误认为该 Operation 没有输入参数。**

---

## 4.3 Packages — Spider 包管理

### P0：远程安装请求不符合 Host 契约

`O/MgPackages/MgPackageOperations.cs:163-175`

平台发送：

```json
{
  "packageId": "...",
  "version": "...",
  "artifactPath": "...",
  "contentHash": "...",
  "entryAssembly": "...",
  "sdkVersion": "..."
}
```

Host 接收：

`H/OpenControlDtos.cs:9-15`

```json
{
  "sourcePath": "...",
  "activate": false,
  "activationMode": "..."
}
```

Host 还明确检查 `SourcePath`。

`H/MaguireOpenControlEndpoints.cs:429-434`

当前勾选推送运行时的路径无法正确完成安装。

真正适合企业平台的归档上传接口已经存在：

```text
POST /v1/packages/uploads
```

SDK 也已经实现了流式 multipart 上传。

`F/src/Maguire.Sdk/Client/RemoteMaguireClient.cs:1007-1028`

Platform 却没有充分利用。

### P0：远端激活失败，却仍修改本地默认版本

`O/MgPackages/MgPackageOperations.cs:234-273`

实际流程：

1. 请求远端激活。
2. 保存错误信息。
3. 清除其他版本的默认标记。
4. 将当前版本改成 active。
5. 写入数据库。

即使运行时不可达，同样可能继续执行后三步。

Drain 和 Unload 也有相同问题。

`O/MgPackages/MgPackageOperations.cs:329-356`

更加危险的是，Framework 卸载失败有可能返回 HTTP 200，业务字段却是 `status = Failed`。

`H/MaguireOpenControlEndpoints.cs:725-735`

当前平台没有正确判断这个业务状态。

前端只依据 `runtimeError` 显示成功或警告。

`V/packages/index.vue:301-310`

这是典型的双写不一致问题。

**Framework 的插件注册表应当是执行状态的唯一权威来源。** Platform 可以保存期望状态、发布审批、制品元数据、操作记录和最近观测状态，但不能在远端失败后把期望状态伪装成实际状态。

### P1：插件矩阵没有完整使用 Host 的权威信息

`V/packages/index.vue:151-222`

页面主要从 `workers[].plugins[]` 构造矩阵。

这部分有真实数据基础，但遗漏了：

- `versions[].workerStates[]`
- `contentHash`
- `authoritativeState`
- `missingWorkerCount`
- `isStale`
- `sanitizedError`

Host 已经计算了这些数据。

`H/OpenControlCatalogDtos.cs:448-497`

所以当前矩阵难以准确呈现缺失部署、同版本制品差异、过期遥测及权威状态漂移。

---

## 4.4 Runs — 运行监控

这是当前受损最严重的核心页面。

### 读取契约

| 业务字段 | 正确来源 | 当前问题 |
|---|---|---|
| RunId | `item.run.runId` | 读顶层 |
| SpiderId | `item.run.spiderId` | 读顶层 |
| 状态 | `item.run.state` | 读顶层 |
| 控制版本 | `run.commandRevision` | 读 revision/version |
| 已发现 | `run.discoveredCount` | 读 discoveredTasks |
| 已成功 | `taskCounts.succeededCount` | 读 completedTasks |
| 已死亡 | `taskCounts.deadCount` | 读 failedTasks |
| 详情运行数 | `progress.running` | 读 runningTasks |
| 详情成功数 | `progress.succeeded` | 读 succeededTasks |
| 详情死亡数 | `progress.dead` | 读 deadTasks |
| Task 尝试轮次 | `attemptEpoch` | 读 attempt/attempts |
| Worker 执行任务 | `executing`、`leasedPending` | 读 activeTasks |

证据：

- `V/runs/index.vue:180-190、220、230-245、518-557`
- `H/OpenControlDtos.cs:233-280`
- `H/OpenControlCatalogDtos.cs:8-23、335-360`
- `H/MaguireOpenControlEndpoints.cs:1745-1762`

另外，Run 列表并没有提供完整的 Ready、Running、RetryWait 分类，不能随意将 `activeTaskCount` 等同于正在执行数。

### P0：创建 Run 的请求模型错误

`V/runs/index.vue:333-350`

前端发送：

```json
{
  "spiderId": "weather",
  "operationName": "forecast.city",
  "input": {}
}
```

批量模式则发送 `inputs`。

Host 的 CreateRun 接口需要 `tasks`。

`H/OpenControlDtos.cs:38-75`

正确的业务结构应该类似：

```json
{
  "spiderId": "weather",
  "sealInput": true,
  "tasks": [
    {
      "kind": "Operation",
      "targetName": "forecast.city",
      "input": {}
    }
  ]
}
```

Host 在以下位置仅基于 `request.Tasks` 构造初始任务。

`H/MaguireOpenControlEndpoints.cs:1176-1229`

因此目前请求可能成功创建一个没有预期任务、输入仍保持开放的 Run。

这能解释一类非常难排查的现象：

**用户点击启动，系统提示成功，运行列表出现了记录，但爬虫没有真正执行用户提交的任务。**

### P0：HardPause 实际上可能变成 Drain

`V/runs/index.vue:403-445`

前端将暂停模式、预期版本号和操作原因拼成字符串。

```text
mode=HardPause; expectedRevision=3; 用户填写的原因
```

后端再将它写入 `reason`。

`O/MgRuns/MgRunOperations.cs:199-206`

Host 却读取：

```csharp
request.Mode
request.ExpectedRevision
```

`H/MaguireOpenControlEndpoints.cs:1443-1448、1507-1511`

没有明确的 `HardPause` 就走 Drain。

同时版本冲突保护也没有生效。

另外，Host 的暂停可能处于等待现有租约排空的 Pending 状态，前端却直接提示控制成功。

`H/MaguireOpenControlEndpoints.cs:1511-1537`

`V/runs/index.vue:447-451`

### P0：重新运行没有正确恢复原始任务

`O/MgRuns/MgRunOperations.cs:270-295`

当前重跑只复制：

- SpiderId
- SpiderVersion
- rerunFromRunId
- reason

Framework 的 CreateRun 请求中没有 `rerunFromRunId` 字段，也没有从旧 Run 自动恢复任务的逻辑。

这实际上无法完成用户通常理解的重新执行。

### P1：状态筛选使用不存在的 Completed

`V/runs/index.vue:138-142`

真实 RunState 包含：

- Succeeded
- CompletedWithErrors
- Failed

没有 Completed。

`F/src/Maguire.Abstractions/Lifecycle/RunStateMachine.cs:13-53`

Host 对未知枚举明确拒绝。

`H/MaguireOpenControlCatalogEndpoints.cs:1632-1655`

### P1：等待直方图描述错误

`V/runs/index.vue:281-297`

Host 已经返回：

- label
- count
- readyCount
- retryWaitCount

`H/OpenControlCatalogDtos.cs:391-412`

前端却寻找 `stage`，最终统一退回 `frontier`。

真实的 Ready 与 RetryWait 被合并，页面所声称的阶段热力图没有真实的阶段维度支持。

---

## 4.5 Plans — 调度计划

这个页面的问题已经严重到影响日常调度操作。

| 缺陷 | 文件位置 | 后果 |
|---|---|---|
| 创建未发送 planId | `V/plans/index.vue:196-205` | Host 明确要求，创建失败 |
| 使用 timeZone | `V/plans/index.vue:157、200` | Host 使用 timeZoneId |
| 没有 targetOperation | `V/plans/index.vue:90、196-205` | 无法正确指定启动任务 |
| 重叠策略枚举错误 | `V/plans/index.vue:128-132` | 可能回退为允许并发 |
| 错过策略枚举错误 | `V/plans/index.vue:134-137` | 更新时可能不生效 |
| 编辑 Spider 和输入 | `V/plans/index.vue:196-215` | Host PATCH 不支持这些字段 |
| 历史执行时间错误 | `V/plans/index.vue:287-292` | 正确字段为 actualTriggeredAtUtc |
| 执行记录 ID 错误 | 同上 | 正确字段为 fireId |
| 新建后读取计划 ID 错误 | `O/MgPlans/MgPlanOperations.cs:78` | 创建响应实际是 plan.planId |

Framework：

- `H/MaguireOpenControlEndpoints.cs:2492-2501、2518-2523、2541-2565、2622-2635`
- `H/OpenControlCatalogDtos.cs:102-150`
- `F/src/Maguire.Abstractions/Ports/ITriggerEngine.cs:8-49、109-114`

### 尤其危险的是重叠策略

| 页面枚举 | Framework 确切枚举 |
|---|---|
| SkipIfActive | Forbid |
| AllowConcurrent | Allow |
| CancelPrevious | ReplaceCancelActive |
| 缺失 | Queue |
| FireOnce | FireOnceCoalesced |
| 缺失 | CatchUpBounded |

Host 对不认识的创建策略会回退为 Allow。

因此用户选择了「有任务运行时跳过」，后端却可能按照「允许重叠」执行。

当前缺少 planId 会先阻止正常创建。一旦只修了 planId，这个潜在危险就会暴露出来。

### 还有两个不应该保留的兼容回退

`O/MgPlans/MgPlanOperations.cs:146-164、194-223`

- DELETE 返回 404/405 时，自动尝试 PATCH 禁用。
- Trigger 返回 404/405 时，自动尝试创建 Run。

删除与禁用、触发计划与直接创建 Run 是不同的业务能力。

尤其对于当前已经明确提供 DELETE 和 Trigger 的 Framework 版本，这些回退只会掩盖资源不存在、版本不匹配或错误路由等真实问题。

---

## 4.6 Failures — 失败与重放

### 失败记录字段

`V/failures/index.vue:127-135、235-247`

| 当前读取 | 正确字段 |
|---|---|
| state | currentTaskState |
| attempts | attemptEpoch |
| failedAtUtc | occurredAtUtc |
| attemptNumber | attemptEpoch |
| attemptId | 应使用 taskId 与 attemptEpoch 组合 |

七个阶段耗时字段基本能对应上，这是该页面较好的部分。

但当前将缺失计时统一填为零，丢掉了「未采集」与「耗时为零」的区别。

### P0：错误分类筛选实际没有生效

`O/MgFailures/MgFailureOperations.cs:31-37、101-108`

平台发送的查询参数包含 `errorCategory`。

Host 真实接口签名：

`H/MaguireOpenControlCatalogEndpoints.cs:200-214`

支持：

- mode
- tenantId
- runId
- spiderId
- businessKey
- eventKind
- 时间范围
- cursor
- limit
- includeSummary

不支持 `errorCategory`。

因此按错误分类进行的预览和重放存在范围错误。

### P0：预览集合与执行集合不一致

`V/failures/index.vue:157-188、203-208`

预览没有提交明确勾选的 TaskId 集合。

执行时又优先采用当前勾选集合，否则采用预览抽样集合。

意味着：

- 预览看到的任务可能与执行任务不同。
- 预览后改变勾选内容仍可能满足执行条件。
- 预览估算数量可能只是当前返回页的数量。

后台还在顶层读取 `totalCount`，而 Host 汇总位于 `summary.totalCount`。

`O/MgFailures/MgFailureOperations.cs:107-115`

危险操作应该具备不可变的预览快照、明确作用范围和服务端二次校验。

---

## 4.7 Cluster — 集群与节点

除了 500，这个页面存在严重的数据来源错误。

`V/cluster/index.vue:85-105`

页面期待 `/v1/workers` 返回：

- RSS
- 子进程 RSS
- Gen2 GC
- CPU
- 磁盘占用率
- 活跃任务
- 活跃 Spider
- 活跃 Run

但真实 Worker 列表只返回：

`H/MaguireOpenControlEndpoints.cs:2812-2823`

```text
workerId
incarnation
zone
state
lastSeenUtc
telemetrySequence
```

更详细的资源数据来自：

```text
GET /v1/workers/{id}/activity
GET /v1/resources/snapshot
GET /v1/runs/{id}/workers
```

`H/OpenControlCatalogDtos.cs:223-272、301-360`

### 拓扑关系也存在错误

`V/cluster/index.vue:149-180`

当前逻辑将一个 Worker 的 Spider 关联到其第一个运行。

并尝试从 Partition 中读取 SpiderId。

但 Partition 接口只返回：

- partitionId
- ownerWorkerId
- ownerEpoch
- leaseExpiresAtUtc
- phase

`H/MaguireOpenControlEndpoints.cs:2868-2878`

没有 SpiderId，也没有真实任务负载。

`V/cluster/index.vue:205` 还会将不存在的负载退回为 1。

**所以目前即使修复 500，拓扑图也无法正确反映分布式运行关系。**

---

## 4.8 Resources — 资源治理

这是我认为当前最容易误导运维人员的页面之一。

`V/resources/index.vue:137-174、189-211`

| 业务指标 | 正确 Host 字段 |
|---|---|
| HTTP 使用量 | totalHttpInUse |
| 浏览器进程 | totalBrowserProcessCount |
| 浏览器会话 | browserSessions.activeSessionCount |
| 活跃下载 | totalDownloadsInUse |
| 缓冲区已使用 | currentWorkerBufferedBytes |
| 缓冲区上限 | maxBufferedBytesPerWorker |
| 配额作用域 | scopes |
| 并发使用 | scopes[].inUseConcurrency |
| 当前等待 | scopes[].waiters.currentWaiting |
| 版本 | scopes[].policyRevision |
| 阻塞原因 | scopes[].primaryWaitCondition |

Host：

`H/OpenControlCatalogDtos.cs:160-221、248-272`

前端却在寻找 `quotas`、`limits`、`dimensions`、`policies` 等数组名称。

找不到之后，直接生成九行默认配额数据。

`V/resources/index.vue:159-186`

更加严重的是：

`V/resources/index.vue:230-236`

打开配额编辑窗口时，默认值可能变成：

```json
{
  "maxConcurrency": 16,
  "expectedRevision": 1
}
```

这两个值可能根本不是当前权威配置。

后端另一个问题是 Snapshot 和 Blocking 两个 Operation 都请求相同的资源快照。

`O/MgResources/MgResourceOperations.cs:29、60-65`

既重复读取，又没有正确解析字段。

---

## 4.9 Datasources — 数据源

该页面的本地实体 CRUD 基本一致。

`V/datasources/index.vue:122-165`

`O/MgDatasources/MgDatasourceOperations.cs:89-118`

真正的问题是配置与运行时执行脱节。

目前可以配置：

- AllowedDomainsJson
- SecretRef
- MaxConcurrency
- IsActive
- PolicyRevision

但在 Run 创建、服务调用和计划触发的主路径中，没有看到完整的数据源解析、启停校验、授权约束和资源配置应用过程。

Run 页面发送的是 `dataSourceCode`，Host 的任务模型使用 `SourceId`。

**用户停用了一个数据源，不应继续允许依赖它的运行在未校验的情况下启动。**

这是数据源治理的功能缺口，而非简单的字段错位。

---

## 4.10 Results — 采集结果与资产

`V/results/index.vue:85-155`

存在五类问题。

1. 默认 RunId 读取错误，前面已说明。
2. JSON 记录类型读取 `itemType/schema/type`，真实字段是 `schemaId`。
3. schemaVersion 默认显示 1，Host 并没有提供该字段。
4. 统一产出统计字段错误，大量数据退回当前页行数。
5. 仅取 100 条结果和资产，未充分消费游标分页。

此外：

`O/MgResults/MgResultOperations.cs:30-35`

发送 `itemType` 查询参数。

Host：

`H/MaguireOpenControlEndpoints.cs:1765-1773`

实际只提供 `cursor`、`limit`、`businessKey` 等参数，没有该筛选。

还有一个资产交付能力缺口。

Framework 已支持：

```text
GET /v1/runs/{id}/assets/{referenceId}/content
```

`H/MaguireOpenControlCatalogEndpoints.cs:42-43`

Platform 当前 `MgResults` 只实现了结果和资产列表，缺少完整的资产内容读取交付路径。

---

## 4.11 Deliveries — 订阅、Outbox、DLQ

这是另一个集中爆发契约错误的页面。

### 创建订阅

`V/deliveries/index.vue:191-200`

| 前端发送 | Host 要求 |
|---|---|
| name | subscriptionId |
| transport | kind |
| destination | destination |
| eventTypes[] | eventTypeFilter |
| options | 无对应字段 |
| 缺失 | secretRef、isActive 等 |

Host 对必填字段有明确校验。

`H/MaguireOpenControlEndpoints.cs:2939-2947`

现有表单无法正确完成创建。

### 订阅列表

`V/deliveries/index.vue:132-148`

- 没有正确使用 `isActive`。
- 没有正确使用 `eventTypeFilter`。
- 名称字段不存在。

停用的订阅可能被展示为 Active。

### Outbox 与 DeliveryAttempt 混用

`O/MgDeliveries/MgDeliveryOperations.cs:123-128`

没有 subscriptionId 时访问 `/v1/outbox`。

有 subscriptionId 时改为访问 `/v1/subscriptions/{id}/deliveries`。

这两个接口表示不同对象。

| 对象 | OutboxEvent | DeliveryAttempt |
|---|---|---|
| 主键 | eventId | deliveryId |
| 状态 | deliveryState | status |
| 次数 | attempts | attemptNumber |
| 时间 | availableAtUtc、createdAtUtc | attemptedAtUtc |
| 租约代次 | claimEpoch | 无 |
| 订阅 ID | 事件本身未必有 | subscriptionId |

Host：

- `H/MaguireOpenControlEndpoints.cs:3053-3067`
- `H/MaguireOpenControlEndpoints.cs:3314-3330`

前端却复用同一个解析模型。

`V/deliveries/index.vue:157-163`

### DLQ 重放路由错误

平台：

`O/MgDeliveries/MgDeliveryOperations.cs:165`

```text
POST /v1/outbox/replay
```

Framework：

`H/MaguireOpenControlEndpoints.cs:409`

```text
POST /v1/outbox/{eventId}/replay
```

而且页面使用：

```text
Delivered
Dead
```

Framework 实际状态：

`F/src/Maguire.Abstractions/Ports/IDeliveryPorts.cs:8-33`

```text
Pending
Succeeded
RetryWait
DeadLetter
InFlight
```

`V/deliveries/index.vue:109-111、239-244、353`

目前订阅、事件、投递尝试和死信被混在一个数据模型中，必须拆开。

---

## 4.12 Services — 开放服务

### P0：商业 API 地址没有对应后端实现

`V/services/index.vue:297-302`

页面向用户提供：

```bash
curl -X POST "/api/open/v1/{endpointCode}"
```

我核对了当前 Platform 后端源码、Host 注册和前端 OpenAPI 导出，没有找到这个 Maguire 客户调用入口的实现。

XiHan.BasicApp 原有 OpenPlatform 使用的是另一套 `open.*` 操作体系。

当前已有的主要能力是：

- 服务绑定配置。
- 服务 CRUD。
- 管理员沙盒试调。

**这些能力尚未组成客户可以使用的商业 API。**

如果实际另有仓库外部的独立网关，本轮没有找到对应证据。

### P0：沙盒业务输入没有转换成 Host Invoke 契约

`O/MgServices/MgServiceOperations.cs:379-385`

后台直接透传客户 JSON。

Framework 需要：

`H/OpenControlDtos.cs:24-33`

```json
{
  "input": {
    "city": "Shanghai"
  },
  "waitTimeoutMs": 10000,
  "spiderVersion": "1.1.0"
}
```

直接提交：

```json
{
  "city": "Shanghai"
}
```

会导致 Host 的 `request.Input` 缺失，随后可能使用 `{}` 作为实际输入。

`H/MaguireOpenControlEndpoints.cs:814-816`

服务绑定中的 SpiderVersion、DataSourceCode、DataScopeJson、FieldProjectionJson 等内容也没有形成完整的运行时映射。

### P0：沙盒将异步受理误判为成功

`O/MgServices/MgServiceOperations.cs:387-391`

只要 HTTP 是 2xx，就根据预先配置的服务模式推导 succeeded 或 queued。

但 Host 对尚未完成的调用明确返回 HTTP 202。

`H/MaguireOpenControlEndpoints.cs:1005-1017`

业务状态必须依据 Host 的实际 Invocation 状态、结果和错误判断。

### P1：六阶段履约时间线带有模拟性质

`O/MgServices/MgServiceOperations.cs:310-314、343-358、362-391`

实际存在：

- Auth 固定成功。
- Quota 固定跳过。
- Projection 固定为 applied。
- Dispatch 主要计量运行时解析。
- Fulfillment 覆盖 HTTP 请求耗时。

可以作为管理员沙盒调试记录。

但不能直接作为生产客户的六阶段 SLA 履约证据。

---

## 4.13 Clients — 商户、应用、密钥与授权

本地 CRUD 整体比运行监控页面扎实。

API Key 创建、轮换、撤销和授权配置都有实际代码。

主要问题出在业务边界上。

### 授权对象缺少运行域一致性校验

`O/MgClients/MgClientOperations.cs:542-560`

赋权只检查：

- 应用存在。
- 服务绑定存在。
- AllowedTenantsJson 是合法数组。

没有看到应用运行域与服务绑定运行域的一致性约束，也没有完整验证授权租户集合与应用所属范围的关系。

### 商户与服务目录权限耦合

`V/clients/index.vue:194-210`

商户页面必须同时成功加载客户与服务列表，服务目录固定取前 100 条。

存在：

- 只拥有商户权限时加载失败。
- 服务超过 100 个时无法完整选择。
- 切换商户时旧选择和旧详情没有及时失效。

### 核心缺口

当前可以发密钥、配额度、做授权。

但还没有找到把这些配置应用于真实客户请求的完整执行链。

从商业产品角度看，**发出去的密钥现在缺乏可验证的消费入口。**

---

## 4.14 Calls — API 调用与对账

### 统计图来自当前分页

`V/calls/index.vue:114-136、172-185`

趋势图使用 `callRows.value` 聚合。

而 `callRows` 只是当前页的调用记录。

这意味着用户翻到第二页，状态码分布和 P95 趋势可能跟着变化。

这是严重的统计口径错误。

### 对账没有统一账期

`O/MgCalls/MgCallOperations.cs:275-324`

存在三个问题。

- 授权最多取 500 条。
- Usage 支持 PeriodKind、PeriodKey 筛选。
- Ledger 查询却只按 GrantId 过滤。

因此指定账期时，可能拿当期 Usage 与全历史 Ledger 比较。

没有指定账期时，日、月多个额度口径也可能一起被累加。

从实体设计看，`MgQuotaLedger` 目前没有直接保存完整的额度账期维度。

`B/Domain/Entities/MgQuotaLedger.cs:18-48`

### 跨平面跳转缺少运行域

`V/calls/index.vue:164-169`

从调用记录跳转 Run，只携带 `runId`。

联邦多运行域下，不同 Host 可以拥有相同数值的 RunId。

因此商业调用跳转运行详情必须同时携带运行域和经过验证的目标租户。

---

## 4.15 Alerts — 告警中心

规则 CRUD、事件查询、确认和解决状态基本能够对应。

`O/MgAlerts/MgAlertOperations.cs:235-248、277-294、327-337`

`V/alerts/index.vue:122-157、343-353`

问题在于缺少事件产生机制。

`B/MaguireFeature.cs:79`

目前注册的 Maguire 后台作业是指标采样器。

`B/Jobs/MaguireMetricSamplerJob.cs:83-127`

当前模块源码中没有找到完整的：

- 告警规则周期评估。
- 阈值持续时间判断。
- 告警事件创建。
- 重复事件合并。
- 恢复与自动关闭。
- 通知执行。

因此目前是一个具备告警配置和处置界面的模块，尚未形成自动告警系统。

---

## 4.16 Runtimes — 运行域连接

### 探测字段错位

`O/MgRuntimes/MgRuntimeOperations.cs:246-266`

| 后端读取 | Host 实际返回 |
|---|---|
| dbEngine | storageProvider |
| databaseEngine | storageProvider |
| persistenceProvider | storageProvider |
| health.store | health.storage |
| 字符串 schemaVersion | 整数 schemaVersion |

`B/Infrastructure/MaguireJsonHelpers.cs:152-175` 只接受字符串类型。

Framework：

- `H/OpenControlDtos.cs:165-172`
- `H/MaguireOpenControlEndpoints.cs:182-187、351-358`

即使 Host 返回了 Schema 12，这里仍可能拿不到正确版本。

### 伪 mTLS 选项

`V/runtimes/index.vue:100-105`

前端允许选择 `Mtls`。

`B/Infrastructure/MaguireRuntimeGateway.cs:411-435`

后台只对 None、Bearer、ApiKey 有专门处理，其余类型退回 Authorization 请求头。

没有看到对应的客户端证书配置和 TLS 客户端证书加载路径。

该选项不应作为已实现能力对用户展示。

---

# 五、Platform 还有三个更根本的 P0 问题

## 5.1 多租户边界没有闭环

这是我最不放心的部分。

### 第一层：XiHan 平台自身租户

`B/MaguirePermissions.cs:161-170` 等权限使用 `PermissionScope.Both`。

但 14 个业务实体主要继承：

- AppEntity
- AppRecord
- AppAuditedEntity

例如：

`B/Domain/Entities/MgRuntimeConnection.cs:16-18`

`B/Domain/Entities/MgApiClient.cs:13-15`

这些基础类型并不天然实现 `IMultiTenant`。

XiHan 查询辅助类：

`backend/src/XiHan.BasicApp.Runtime/Queries/TenantScopedQuery.cs:71-89`

只有实体实现 `IMultiTenant` 时才自动补充对应的租户谓词。

因此不能因为代码调用了 `TenantScopedQuery.ForAsync` 就认定这些数据已经完成租户隔离。

### 第二层：Platform 到 Framework 的租户映射

`B/Infrastructure/MaguireRuntimeGateway.cs:345-348`

平台发送：

```text
X-Maguire-Tenant
```

但当前 Framework Host 没有找到该请求头的租户解析实现。

Framework 以认证主体和接口的 `tenantId` 参数为准。

例如：

- `H/MaguireApiSecurity.cs:25-32、190-214`
- `H/MaguireOpenControlCatalogEndpoints.cs:57-92、1614-1630`
- `H/MaguireOpenControlEndpoints.cs:795、1115、2486、2949`

这意味着选择目标租户，并不代表 Host 实际按这个租户执行。

如果运行域配置使用管理员凭据，未传递真实租户筛选的查询可能返回更大范围的数据。

该问题是否已经导致实际跨租户访问，还依赖现有授权分配和数据库部署方式。本轮没有进行跨租户运行验证，但源码缺口已经足以阻止多租户生产验收。

### 我的建议

必须明确分离三个身份。

| 身份 | 作用 |
|---|---|
| Platform Tenant | 平台组织和管理员所属租户 |
| Runtime Tenant | Framework 内部数据和任务所属租户 |
| API Client/App | 对外商业服务的消费主体 |

这三套身份不能通过一个自由输入的目标租户字符串隐式关联。

---

## 5.2 运行时地址变更可以沿用原有加密凭据

`O/MgRuntimes/MgRuntimeOperations.cs:167-180`

编辑运行时连接时：

- 可以修改 BaseUrl。
- 可以修改 AuthKind。
- Credential 留空时保留原有密文。

网关发送请求时会读取旧凭据。

`B/Infrastructure/MaguireRuntimeGateway.cs:342-354、416-434`

这使得运行时地址与凭据之间缺少绑定。

即使管理页面没有回显密钥，已有密钥仍可能被发送到错误的目标地址。

建议至少做到：

- 运行时认证材料与允许的目标 Origin 绑定。
- 地址或认证类型变化时重新验证凭据。
- 将运行时连接管理与凭据管理分权。
- 明确生产环境运行时的允许地址和 TLS 策略。

---

## 5.3 「全部运行域」实际可能只操作第一台 Host

前端允许选择全部运行域。

`U/components/MaguireContextBar.vue:57-76`

选择全部时，`runtimeCode` 变成 null。

Dashboard 的部分接口会查询全部运行域。

但 Gateway：

`B/Infrastructure/MaguireRuntimeGateway.cs:137-161`

当运行域为空时，直接选择第一条启用连接。

所以现在存在这样的场景：

| 页面行为 | 实际作用域 |
|---|---|
| 总览运行数 | 可能是多个运行域聚合 |
| 最近 Run | 第一条启用连接 |
| Spider | 第一条启用连接 |
| 资源快照 | 第一条启用连接 |
| 集群拓扑 | 第一条启用连接 |
| 创建 Run | 第一条启用连接 |
| 调度计划 | 第一条启用连接 |

这使得用户对系统操作范围的理解失真。

**全部运行域只能用于真正实现联邦聚合的只读功能。所有写操作必须显式确定运行域。**

---

# 六、Framework 最新未提交改动专项评估

Framework 的整体质量明显更好，但当前改动量较大，不能因为新增了测试就直接认定安全问题全部关闭。

## 6.1 本轮改动中值得肯定的部分

| 模块 | 评价 |
|---|---|
| Worker 身份绑定 | 非管理员未绑定 WorkerId 时趋向拒绝，方向正确 |
| Playwright | 开始处理浏览器断连重建、许可释放和 Context 清理 |
| EgressProxy | 增加连接上限、请求头处理与关闭等待 |
| AssetEngine | 独立暂存路径、强 ETag、分块校验、响应释放有实质改进 |
| Schema V12 | PostgreSQL、SQLite、gRPC、HTTP、SDK 已形成较完整传递链 |
| Prometheus | 累计桶、+Inf、计数和总和基本正确 |
| 等待直方图 | 已支持 Run、Cluster 和 Ready/RetryWait 分类 |
| Split 遥测 | 具备 API 节点聚合远端 Worker 快照的真实实现 |
| 插件矩阵 | 包含权威版本、Worker 状态和缺失统计 |
| 统一产出 | 同时统计 JSON、文件引用和去重对象 |
| SDK 1.1.0 | 新增较多远程控制能力，与 Host 接口整体接近 |

尤其要肯定的是，Framework 的新增测试覆盖了真实持久化、gRPC、故障、安全回归等方向。

但以下问题仍需处理。

---

## 6.2 P0：计划删除后历史记录的租户归属问题

PostgreSQL：

- `F/adapters/Maguire.Persistence.PostgreSql/PostgresDatabaseMigrator.cs:328-335`
- `PostgresTriggerStore.cs:289-295`
- `PostgresTriggerStore.cs:809、848-871`

SQLite：

- `F/adapters/Maguire.Persistence.Sqlite/SqliteTriggerStore.cs:292-293、871、910-933`

Host：

`H/MaguireOpenControlCatalogEndpoints.cs:404-423`

当前逻辑是：

- 删除计划时删除计划主记录。
- 执行历史仍然通过 plan_id 查询。
- 查询历史前，依据当前计划所属租户进行权限校验。

计划 ID 在删除后可以重新使用。

这使得历史执行记录缺少不可变的计划实例身份，出现不同租户、不同代计划共享历史查询键的风险。

不仅涉及历史可见性，还涉及同一计划 ID 的历史触发唯一性和旧调度状态。

建议引入不可变的 `PlanInstanceId`，或者禁止计划业务 ID 跨归属复用，并让历史查询明确校验租户与实例。

### 并发创建还有额外问题

`PostgresTriggerStore.cs:112-124、139-164、193-194`

首次创建时，预查询和带租户条件的 UPSERT 分开执行，最终没有检查受影响行数。

Host：

`H/MaguireOpenControlEndpoints.cs:2563-2565`

写入后又只按 PlanId 回读。

不同租户并发竞争同一新计划 ID 时，存在写入未生效却继续回读的风险。该并发分支需要专门的 PostgreSQL 集成测试。

---

## 6.3 P0：订阅删除后投递审计历史同样存在归属风险

PostgreSQL：

- `PostgresDatabaseMigrator.cs:544-564`
- `PostgresDeliveryStore.cs:1252-1259`
- `PostgresOpenControlStore.cs:1487-1495`

SQLite：

- `SqliteDeliveryStore.cs:1523`
- `SqliteOpenControlStore.cs:1484-1497`

Host：

`H/MaguireOpenControlEndpoints.cs:3038-3051`

当前：

- 订阅主记录可以物理删除。
- 历史 Delivery 记录通过 subscription_id 关联。
- 查询历史只按 subscription_id 过滤。
- Host 根据当前订阅归属进行授权。

订阅业务 ID 的重新使用会使历史归属失去可靠保证。

这个问题与计划历史属于同一类设计缺陷，建议统一治理：

**可重新创建的业务名称不能承担永久历史身份。**

---

## 6.4 P1：Split 遥测把心跳存活当成遥测新鲜

`H/MaguireOpenControlCatalogEndpoints.cs:727-744、1690-1709、1878-1882`

当前 Worker 过期判定主要依据：

```text
Worker.State
Worker.LastSeenUtc
```

但 Worker 已经有独立的：

```text
TelemetryUpdatedAtUtc
```

PostgreSQL：

`F/adapters/Maguire.Persistence.PostgreSql/PostgresClusterCoordinator.cs:325-365`

心跳更新 LastSeen，而遥测上报单独更新 TelemetryUpdatedAt。

`F/src/Maguire.Hosting/Server/MaguireRuntimeHostServices.cs:833-836、1150-1163`

这两个循环也是独立运行的。

因此当 Worker 心跳持续正常、遥测采集长时间失败时，旧的资源占用和插件状态仍可能被当作当前有效信息。

应当独立表达：

- Worker 是否存活。
- 遥测是否新鲜。
- 插件状态是否已确认。
- 数据覆盖是否完整。

这些状态不能共用一个 IsStale。

---

## 6.5 P1：Schema V12 阶段耗时存在统计语义问题

### Commit 耗时

`F/src/Maguire.Runtime/Execution/ExecutionEngine.cs:387-399`

实际执行顺序是：

1. 生成计时快照。
2. 执行 Commit。
3. Commit 完成后记录 Commit 耗时。
4. 更新内存中的结果快照。

因此真正测量到的客户端 Commit 耗时产生时，数据库提交已经完成。

数据库目前使用自己的补偿口径。

PostgreSQL：

`PostgresFrontierStore.cs:3554、3647`

使用事务开始到当前 SQL 时点的时间。

SQLite：

`SqliteFrontierStore.cs:1650、2028-2029、2389`

使用本地提交处理过程的 Stopwatch 时间。

这几个值不是同一指标。

尤其在分布式模式下：

- Worker 队列等待。
- gRPC 往返。
- Coordinator 批处理等待。
- 数据库事务。
- 数据库最终提交。

应该明确各自的计量边界。

### Parse 耗时

`ExecutionEngine.cs:237-242`

当前 Operation 的 Parse 时间基于：

```text
Operation 总耗时 - 已记录传输耗时
```

当一个 Operation 并发执行多个 HTTP 请求时，累计请求耗时可能大于墙钟耗时，结果会被压成零。

同时，业务计算、反序列化、结果构造等时间也会一起被归入 Parse。

### HTTP 失败耗时

`F/src/Maguire.Runtime/Execution/RequestExecutor.cs:751-777`

传输阶段的重要计时在正常获得响应后记录。

连接失败、响应建立前失败等路径需要确认是否有等价的失败计时补偿。

目前不能据此将七阶段图解释为精确、互斥、可相加的端到端瀑布。

---

## 6.6 P1：AssetEngine 暂存隔离改善了，但 Checkpoint 生命周期仍有竞态

`F/src/Maguire.Assets/AssetEngine.cs:319-336、784-812、1436-1471`

新的实现已经使用独立的暂存文件，这是正确方向。

但是 Checkpoint 的读取和清理依然基于：

```text
TenantId + AssetKey
```

成功后会直接执行：

```csharp
DeleteCheckpointAsync(tenantId, assetKey, ct)
```

PostgreSQL 持久化：

`F/adapters/Maguire.Persistence.PostgreSql/PostgresAssetCatalogStore.cs:342-366、384-394`

保存时存在版本约束，删除却没有同等的版本所有权保护。

因此并发下载同一资源时，某一次完成可能删除另一次下载已经推进的恢复点。

此外，恢复过程扫描多个独立 `.part` 文件，当前清理主要针对本次文件和被选中的恢复来源。

连续失败后需要验证是否存在无主暂存文件长期积累。

这属于需要专门并发故障测试的 P1 风险，不应据此推断当前已经发生资产数据损坏。

---

## 6.7 P1：Playwright 与 EgressProxy 资源释放仍有边界缺口

### BrowserContext 创建中途失败

`F/adapters/Maguire.Transport.Playwright/IPlaywrightBrowserProvider.cs:264-272`

创建 BrowserContext 后，还需要注册 WebSocket 路由。

如果注册失败，没有看到该局部 Context 的异常清理保护。

### Browser Dispose 异常

`IPlaywrightBrowserProvider.cs:291-304`

浏览器释放异常时，后续 Playwright 驱动释放可能被跳过。

### Proxy 请求体内存

`F/adapters/Maguire.Transport.Playwright/PlaywrightEgressProxy.cs:98-100、611-642`

当前单请求体上限为 8 MiB，默认允许 256 个并发连接。

请求体读取发生在获取 HTTP Permit 之前。

仅按两个上限相乘，请求体缓冲的理论上界就达到 **2 GiB**，尚未把其他 HTTP、浏览器和运行时内存计算进去。

这里需要进一步纳入字节预算和流式背压体系。

---

## 6.8 Prometheus、等待直方图与产出统计

### Prometheus 桶

`F/src/Maguire.Hosting/Observability/MaguirePrometheusMetricsCollector.cs:168-210、267-290`

检查结果：

- 累计桶方向正确。
- 包含 `+Inf`。
- 包含 `_sum` 和 `_count`。
- 快照通过锁和数组复制实现。
- 无样本时提供零值桶。

**这一部分没有发现明显的累计桶算法错误。**

### 等待直方图

`PostgresOpenControlStore.cs:2714-2749`

区分 Ready 和 RetryWait，并按多个时间区间聚合。

需要进一步明确 RetryWait 的等待年龄是否包含主动退避时间。

这个指标如果直接用于调度拥塞告警，主动配置的重试退避可能被误认为队列处理能力不足。

### 统一产出统计

`PostgresOpenControlStore.cs:2818-2852、2860-2932`

JSON 与 Asset 的查询使用两次独立查询。

在持续写入的运行中，两部分可能来自不同数据库可见时点。

用于运维趋势可以接受一定偏差，但如果要将它转成商业履约、费用或者交付验收依据，应建立一致快照或明确截止水位。

物理去重统计按租户和对象摘要识别对象，这个设计方向正确。

---

## 6.9 RemoteMaguireClient 1.1.0

整体评价：**84/100。**

`F/src/Maguire.Sdk/Maguire.Sdk.csproj:4`

已确认版本为 1.1.0。

新增或补齐的主要能力包括：

- Run 目录与控制。
- 插件安装、上传、激活、排空、卸载。
- 调度计划和手动触发。
- Worker、Partition。
- 资源策略。
- 订阅 CRUD。
- Outbox 与 DLQ 重放。
- 遥测及插件矩阵。
- 等待直方图。
- 统一产出统计。
- DevSession。

我还对 Host 与 SDK 中能够直接按名称匹配的 39 组响应模型做了字段名静态比较，没有发现字段集合差异。

这不代表序列化类型、可空性和运行行为已经全部验证。

### 尚存的具体不一致

创建订阅时，Host 响应没有返回 SecretRef。

`H/MaguireOpenControlEndpoints.cs:3010-3019`

而订阅列表、PATCH 和 SDK RemoteSubscription 有该字段。

`F/src/Maguire.Sdk/Client/RemoteCatalogModels.cs:669-677`

这会使创建后的对象与重新查询的对象出现信息差异。

此外，SDK 对部分旧接口依然返回 `JsonElement`。

例如：

- `RemoteMaguireClient.cs:319-342`
- `RemoteMaguireClient.cs:477-508`

建议后续逐步完善强类型响应模型，尤其是 Platform 真正要消费的控制操作。

**Platform 应优先复用 Framework.SDK 这套远程客户端。** 对于 SDK 暂时没有强类型定义的能力，再补充明确的适配层。

---

# 七、八大可视化专项评估

我核对了当前页面使用的 XiHan 原生图表组件及其数据计算过程。

整体判断是：组件选型可以保留，数据模型需要大幅调整。

| 可视化 | 评分 | 主要问题 |
|---|---:|---|
| ① 动态发现、完成、失败趋势 | 25 | 采样器读取错误字段，趋势无法可靠生成 |
| ② 等待时长热力图 | 50 | 桶能读取，阶段维度缺乏依据 |
| ③ 七阶段耗时瀑布图 | 60 | 实际使用普通条形图，缺失耗时被填零 |
| ④ Worker × 制品矩阵 | 58 | 没有完整使用权威版本、Missing、Stale、Hash |
| ⑤ 统一产出统计 | 20 | 接口地址及关键字段同时错误 |
| ⑥ 业务覆盖度环形图 | 15 | 将运行时健康解释成业务覆盖 |
| ⑦ API 六阶段履约时间线 | 35 | 部分阶段为固定结果，真实商业履约链缺失 |
| ⑧ 多维资源阻塞排行 | 20 | 未读取 scopes 和 waiters 嵌套结构 |

### 最重要的一项补充发现：趋势采样器没有正确工作

`B/Jobs/MaguireMetricSamplerJob.cs:89-127`

采样器读取：

```text
discoveries
completions
failures
activeRuns
browserActiveSessions
queueWaitMs
```

当前 Host 的两个快照接口并不按这些字段提供数据。

此外：

`MaguireMetricSamplerJob.cs:64`

持久化目标租户硬编码为 `"default"`。

而：

`O/MgDashboard/MgDashboardOperations.cs:170-182`

趋势查询又允许按实际 TargetTenantId 筛选，并按时间升序最多取 2,000 行。

后续即使修复了采样字段，长时间范围也可能只展示较早数据。

所以当前趋势展示问题至少覆盖四层：

1. 采集的数据源错误。
2. 多租户维度错误。
3. 时间范围查询存在截断。
4. 页面使用 latestValue，未明确区分累计计数和桶内增量。

### 可视化的产品原则

每个监控指标必须能够解释以下内容。

- 统计对象。
- 时间范围。
- 运行域与租户范围。
- 数据最后采集时间。
- 是否完整。
- 计量单位与聚合规则。
- 无数据的原因。

尤其要禁止以下三种情况：

- 未采集显示为 0。
- 不可达显示为空列表。
- 部分运行域成功显示为全量健康。

---

# 八、三个示例 Spider 的代码评估

| 示例 | 评分 | 评价 |
|---|---:|---|
| Weather | 74 | 扇出和派生任务示例较好，但数据完整性处理不够 |
| GoldQuote | 68 | 有多上游降级意识，但行情字段、完整性和可追踪性需要增强 |
| FxRates | 77 | 结构清晰，适合作为 SDK 教学示例，但缺少业务校验 |

## 8.1 Weather

`Maguire.Platform/samples/Maguire.Spiders.Weather/WeatherForecastSpider.cs`

### 问题一：将缺失值转换成真实零值

`WeatherForecastSpider.cs:96-119`

温度、湿度、风速以及每日温度数组不足时会回退到零。

这会使数据消费者无法区分：

- 上游没有返回温度。
- 真实温度为 0°C。

### 问题二：业务键稳定性不足

`WeatherForecastSpider.cs:40-48`

按当前 UTC 分钟构造 BatchKey，子任务业务键主要依据城市名称加分钟。

跨分钟重试，以及同名不同地区城市，都需要额外考虑幂等性。

### 问题三：批量受理与实际采集完成容易混淆

`WeatherForecastSpider.cs:51-59`

批量 Operation 返回的是派发摘要。

如果对外 API 将它直接解释为完成结果，客户可能在子任务仍未采集完成时就收到「成功」。

---

## 8.2 GoldQuote

`Maguire.Platform/samples/Maguire.Spiders.GoldQuote/GoldQuoteSpider.cs`

### 问题一：主上游异常完全吞掉

`GoldQuoteSpider.cs:106-109`

除取消外的异常全部被忽略。

结果是某个来源长期失败，也很难观察降级原因和失败率。

### 问题二：部分行情缺失仍返回普通成功

`GoldQuoteSpider.cs:143-153`

只在一条报价都没有时抛出异常。

请求三个品种，只拿到一个时仍可正常返回。

应明确提供预期品种数、实际品种数、缺失品种和完整性状态。

### 问题三：报价字段解析过于依赖固定位置

`GoldQuoteSpider.cs:174-193`

不同品种统一读取固定下标作为最新价和前收盘价。

缺少针对各类原始响应的独立结构校验与固定样本回归测试。

本轮没有访问金融行情上游，因此不对具体行情下标是否正确作外部事实判断。

---

## 8.3 FxRates

`Maguire.Platform/samples/Maguire.Spiders.FxRates/FxRatesSpider.cs`

### 问题一：批量空数据仍可能成功

`FxRatesSpider.cs:28-45`

当 Rates 缺失时使用空字典继续执行，最后仍生成数量为零的批量结果。

### 问题二：没有完整验证返回币种与请求币种

`FxRatesSpider.cs:23-34、54-65`

使用请求中的 BaseCurrency 构造结果，没有看到对上游返回 Base、日期和完整目标集合的充分校验。

### 三个示例的共同缺陷

都允许通过业务输入指定或覆盖上游地址。

这对于本地演示中继很方便，但商业服务需要明确限制哪些来源允许由客户输入控制，避免让客户参数成为实际出站目标选择机制。

建议把演示地址配置移至受控的数据源配置中，并保留本地开发专用入口。

---

## 8.4 三个示例应该承担不同的验收职责

现在三个示例很适合改造成正式的端到端验收基线。

| 示例 | 应重点验证 |
|---|---|
| Weather | Cron 调度、批量派生、任务进度、失败恢复、采集覆盖 |
| GoldQuote | 多数据源、部分成功、来源降级、实时查询、数据新鲜度 |
| FxRates | 同步 API、参数校验、客户授权、配额、结果投影、调用审计 |

还有一个非常直观的产品问题。

三个示例真实 Operation 分别为：

```text
forecast.cities
forecast.city
gold.snapshot
gold.symbol
rates.latest
rates.pair
```

而当前 Run 创建默认 Operation 是 `crawl`。

`V/runs/index.vue:102-107`

调度计划也默认给出 `crawl`。

`V/plans/index.vue:83-90`

这六个真实 Operation 没有一个叫 crawl。

所以即使修复其他契约，用户照着当前页面默认值操作示例，依然很难顺利跑起来。

---

# 九、问题 C：调度计划到底要不要与 Spider 包放在一起？

## 我的明确结论

**调度计划应当与 Spider 放在同一个业务工作台中，同时保留跨 Spider 的全局调度中心。**

不建议直接把计划做成某个具体包版本下面的子资源。

这里需要从业务模型解释。

### 9.1 四个对象的真实关系

| 对象 | 业务意义 | 生命周期 |
|---|---|---|
| Package | 代码制品 | 构建、上传、安装、激活、卸载 |
| Spider | 采集能力 | 定义采集业务和可执行 Operation |
| Plan | 持续执行策略 | 周期、时区、目标、重叠和错过策略 |
| Run | 一次实际执行 | 创建、执行、暂停、完成、失败 |

它们的关系应该是：

```text
Spider 包
  ├── 1.0.0
  └── 1.1.0
        │
        └── Weather Spider
              ├── forecast.cities
              ├── forecast.city
              │
              ├── 北京天气计划
              ├── 全国天气计划
              └── 海外城市计划
                     │
                     ├── Run 10001
                     ├── Run 10002
                     └── Run 10003
```

另外，调度计划本身还存在两种版本策略：

- 跟随当前默认激活版本。
- 固定某个具体版本。

Framework 已经支持这种模型。

`F/src/Maguire.Abstractions/Ports/ITriggerEngine.cs:77-99`

`H/MaguireOpenControlEndpoints.cs:2540-2551`

因此，计划应属于逻辑 Spider 和 Operation，制品版本是计划的一项执行策略。

如果强行把计划绑定到某个包版本的菜单下面，会出现：

- 发布新版本后找不到原来的计划。
- 希望跟随默认版本的计划无处归属。
- 排空旧版本时难以分析受影响计划。
- 运维无法统一查看所有即将触发的任务。

### 9.2 用户为什么会质疑当前菜单

用户真正想完成的任务往往是：

> 我已经上传天气爬虫了，现在想让它每隔 15 分钟自动运行一次。

当前产品要求他：

1. 进入 Spider 包。
2. 注册包。
3. 激活版本。
4. 离开包页面。
5. 找到 Spider 目录。
6. 查看可用操作。
7. 离开 Spider 页面。
8. 找到调度计划。
9. 重新填写 SpiderId。
10. 手写 Operation 和输入 JSON。
11. 再去运行监控查看结果。

这个过程要求用户记忆内部技术标识、理解多个低层对象，并在不同页面之间搬运参数。

从企业级交互角度，这是明显的工作流割裂。

用户对菜单的质疑非常合理。

---

# 十、推荐的新菜单架构

当前菜单已经分成两个目录。

`B/MaguirePages.cs:19-94`

但分类仍然存在明显的语义问题，尤其是把 Results、Alerts、Runtimes 都放在 DataApi 目录中。

我的建议是采用 **两个业务平面 + 一个共享运维域**。

```text
马奎尔
│
├── 工作台
│   └── 运营总览
│
├── 数据采集
│   ├── 爬虫中心
│   │   ├── Spider
│   │   ├── 包与版本
│   │   └── 操作契约
│   ├── 调度中心
│   ├── 运行工作台
│   │   ├── 运行记录
│   │   ├── 任务与尝试
│   │   └── 失败与重放
│   ├── 数据源
│   └── 采集成果
│       ├── 结构化数据
│       └── 文件与资产
│
├── 开放服务
│   ├── API 服务
│   │   ├── 服务目录
│   │   ├── 版本与发布
│   │   └── 调试与文档
│   ├── 客户与授权
│   │   ├── 商户
│   │   ├── 应用
│   │   ├── API Key
│   │   └── 服务授权
│   ├── 调用与履约
│   ├── 用量与对账
│   └── 订阅与投递
│
└── 系统运维
    ├── 运行域
    ├── 集群与节点
    ├── 资源与配额
    └── 告警中心
```

这里主要是业务信息架构调整，不需要为了菜单重构立即拆出大量新页面。

## 10.1 原有 16 页如何迁移

| 当前页面 | 建议归属 | 建议处理 |
|---|---|---|
| overview | 工作台 | 分成采集、服务、基础设施三个视角 |
| spiders | 数据采集 / 爬虫中心 | 主入口 |
| packages | 爬虫中心 / 包与版本 | 保留独立路由和发布权限 |
| plans | 数据采集 / 调度中心 | 全局入口 + Spider 内嵌入口 |
| runs | 数据采集 / 运行工作台 | 主入口 |
| failures | 运行工作台 / 失败与重放 | 保留可直达路由 |
| results | 数据采集 / 采集成果 | 从商业服务目录移出 |
| datasources | 数据采集 / 数据源 | 与 Spider、Plan 建立业务关联 |
| services | 开放服务 / API 服务 | 主入口 |
| clients | 开放服务 / 客户与授权 | 分层详情 |
| calls | 开放服务 / 调用与履约 | 将账务对账拆为独立工作区 |
| deliveries | 开放服务 / 订阅与投递 | 分订阅、事件、投递尝试、死信 |
| cluster | 系统运维 / 集群与节点 | 基础设施视角 |
| resources | 系统运维 / 资源与配额 | 技术资源治理 |
| alerts | 系统运维 / 告警中心 | 两个业务平面共享 |
| runtimes | 系统运维 / 运行域 | 管理连接和环境身份 |

我建议保留现有 URL，先通过菜单分组、详情页与 Tab 调整工作流，降低迁移成本。

---

# 十一、关键交互应该如何重构

## 11.1 爬虫中心应该成为整个采集业务的入口

用户打开 Weather Spider 时，应当看到类似下面的结构。

```text
天气预报采集                                      [立即运行] [新建计划]

weather       当前版本 1.1.0       已激活       3/3 节点就绪

最近成功        今日运行        今日数据        待处理失败
10:30:12        96 次           4,320 条        2 条

概览 │ 操作契约 │ 调度计划 │ 运行历史 │ 采集成果 │ 版本部署
──────────────────────────────────────────────────────────

调度计划                                             [新增]

全国天气采集     每15分钟    跟随默认版本    10:45    已启用
海外天气采集     每小时      固定1.0.0       11:00    已启用
测试城市采集     每5分钟     跟随默认版本    —        已停用
```

从这个页面新建调度计划时：

- 自动填写运行域。
- 自动填写 Spider。
- 从真实 Operation 目录选择操作。
- 默认跟随当前激活版本。
- 可以指定固定版本。
- 根据契约生成输入表单。
- 显示未来五次触发时间。
- 允许先试运行再保存。

全局调度中心继续保留，用于跨 Spider 的日历、搜索、停启、积压和调度健康治理。

这样普通业务操作人员可以一直待在 Spider 详情内，调度管理员也拥有完整的全局视图。

---

## 11.2 包发布页面应该围绕发布任务设计

现在包管理要求填写大量实现字段：

`V/packages/index.vue:562-633`

包括：

- PackageCode
- Version
- SDK Version
- EntryAssembly
- ContentHash
- SpiderIdsJson
- ArtifactPath

这些内容原则上应由制品解析得到。

企业级发布流程应该简化为：

```text
上传 .spider
    ↓
解析 Manifest 和制品摘要
    ↓
检查 SDK 兼容性与 Operation 变化
    ↓
选择运行域
    ↓
安装并验证 Worker 加载结果
    ↓
展示影响中的 Spider、计划和 API 服务
    ↓
激活 / 灰度 / 排空
```

真正需要用户做决策的是部署范围、变更影响和版本切换策略。

不应让用户手工填写程序集名称和制品摘要作为常规发布路径。

---

## 11.3 Run 详情不适合全部塞进抽屉

`V/runs/index.vue` 当前已经达到 944 行。

它同时承担：

- 列表。
- 筛选。
- 创建。
- 批量输入。
- 追加任务。
- 暂停、恢复、取消。
- 重跑。
- 漏斗图。
- 等待热力图。
- Worker 列表。
- Task 列表。

建议保留轻量预览抽屉，同时提供独立 Run 详情路由。

```text
运行 #123456                        Running        [暂停] [取消]

Weather / forecast.cities / 1.1.0
生产集群 / 租户 A / 定时触发

已发现       等待中       执行中       成功        失败
12,426       1,820        32           10,570      4

概览 │ 任务 │ Worker │ 失败 │ 结果 │ 资产 │ 事件 │ 配置快照
```

RunId 必须是可直接复制、稳定跳转、可分享的一级标识。

而且运行监控需要准确区分：

- 输入仍开放。
- 输入已封闭。
- 正在派生任务。
- Frontier 已排空。
- 正在等待派生展开。
- 正在等待跨分区传输。
- 已经真正达到终态。

动态爬虫的进度不能简单表达成固定任务总量下的百分比。

---

## 11.4 商业平面与采集平面的联系

正确的关系应当如下。

```text
客户
 └── 应用
      └── API Key
           └── 服务授权与配额
                 ↓
             API 服务版本
                 ↓
     ┌───────────┼───────────┐
     ↓           ↓           ↓
  已采集数据    实时采集     异步任务
     ↓           ↓           ↓
    数据集     Invocation     Job
                  └────┬──────┘
                       ↓
                      Run
                       ↓
                 Result / Asset
```

客户不应该直接理解 Framework 的：

- WorkerId
- PartitionId
- SourceId
- CommandRevision
- SpiderVersionId
- AuthorizationScope

客户应该理解：

- 服务名称。
- 请求参数。
- 请求 ID。
- 结果。
- 调用状态。
- 用量。
- 配额。
- 数据新鲜度。
- 服务承诺。

运维人员可以通过内部关联进入具体的执行证据。

### 最关键的关联标识

| 标识 | 用途 |
|---|---|
| RequestId | 客户请求追踪 |
| InvocationId | Operation 调用追踪 |
| JobId | 异步履约追踪 |
| RunId | 采集执行追踪 |
| TaskId + AttemptEpoch | 单任务故障定位 |
| EventId | 事件流转 |
| DeliveryId | 单次投递审计 |
| RuntimeCode + TenantId | 限定以上标识的有效范围 |

当前 Platform 已经出现其中多个字段，但还没有形成可靠的跨页面关联链。

---

# 十二、为什么现有测试没有发现这些明显问题

这是一个值得单独指出的质量体系问题。

## 12.1 Overview 的测试数据本身就与真实 Host 不一致

`U/tests/views/overview.spec.ts:160-175`

测试使用的是扁平 Run：

```typescript
runs: [
  {
    runId: 'run-99',
    // ...
  },
]
```

真实 Host 使用：

```typescript
items: [
  {
    run: { runId: '99' },
    taskCounts: { /* ... */ },
  },
]
```

测试与前端做出了相同的错误假设，所以测试可以正常通过，真实数据却无法显示。

Cluster 测试也存在类似的自定义 Worker 结构。

`U/tests/views/cluster.spec.ts:39-46` 起。

## 12.2 后端集成测试没有覆盖核心真实工作流

`Maguire.Platform/backend/test/XiHan.BasicApp.Integration.Tests/MaguireTests.cs`

目前主要测试：

- 第 38 行，运行时地址和凭据。
- 第 73 行，服务、商户、密钥和沙盒。
- 第 194 行，模块关闭。

沙盒验证还使用了 `dryRun = true`。

`MaguireTests.cs:108-124`

这些测试不能证明：

- Platform 可以向真实 Host 创建任务。
- 计划能够触发真实 Operation。
- 运行详情可读取。
- 集群拓扑不会触发连接冲突。
- 客户密钥可以调用真实服务。
- 订阅可以完成投递。
- DLQ 可以重放。

## 12.3 Framework 已有大量可复用的合约测试基础

`F/tests/Maguire.Tests.Integration/Api/Phase1EnterpriseTelemetryAndSdkParityTests.cs`

| 行号 | 已有测试方向 |
|---:|---|
| 51 | Schema V12 和阶段耗时 |
| 180 | 等待直方图及租户隔离 |
| 267 | Split Worker 遥测和插件矩阵 |
| 446 | JSON 与资产统一产出 |
| 572 | 订阅、Outbox、DLQ、计划及 SDK |

建议后续直接以这些真实 Host 响应作为 Platform 合约测试的来源。

真正的联调验证应覆盖：

```text
真实 Framework.Host
        ↓
真实 Platform Operation
        ↓
生成的 TypeScript 客户端
        ↓
Vue 页面
        ↓
页面展示与实际操作结果断言
```

不能让 Framework、Platform 后端、Platform 前端分别维护三套互相独立的模拟数据。

---

# 十三、建议后续实施的优先级

## 第一阶段：恢复可信运行能力

优先处理以下问题。

1. 修复三组共享工作单元并发查询。
2. 消除全部页面双重刷新。
3. 修复运行域和租户作用范围。
4. 修复运行时地址与凭据绑定。
5. 修复计划、订阅的历史归属。
6. 修复包激活、排空、卸载的远端状态一致性。
7. 修复 Run 创建、暂停、重跑和版本保护。
8. 修复失败重放的实际目标范围。

这一阶段的验收标准是用户触发一次操作，系统能够在明确的运行域中准确执行这一次操作。

## 第二阶段：重新建立契约层

我建议形成以下架构。

```text
Framework.Host
       ↓
RemoteMaguireClient / 强类型 Host Client
       ↓
Platform Runtime Adapter
       ↓
Platform Application DTO
       ↓
XiHan OpenAPI 导出
       ↓
生成 TypeScript 客户端
       ↓
Vue 页面
```

这层适配需要明确处理：

- Host 字段。
- 业务状态。
- 数据单位。
- 时间范围。
- 分页游标。
- 运行域。
- 租户身份。
- 部分失败。
- 兼容版本。

业务页面不应再自行猜测 Host 字段。

`JsonElement` 仍然可以保留给用户业务输入、结果 payload、原始诊断 JSON 等本来就允许动态变化的内容。

## 第三阶段：完成采集产品闭环

先用三个真实示例跑通：

```text
上传制品
→ 安装
→ 激活
→ 选择 Operation
→ 立即运行
→ 查看任务
→ 查看结果
→ 创建计划
→ 自动触发
→ 失败处理
→ 重放
```

同时完成指标采样、趋势、告警和八个可视化的真实数据验收。

## 第四阶段：完成商业服务闭环

独立实现并验证：

- 客户调用入口。
- API Key 认证。
- 应用与服务授权。
- 租户范围校验。
- 限流和额度预占。
- 调用幂等。
- 同步与异步履约。
- 结果投影。
- 费用确认与失败退款。
- 账务对账。
- 调用审计。
- 订阅交付。

在此之前，不宜将商业服务模块定义为已具备正式开放 API 交付能力。

## 第五阶段：菜单与交互重构

将前面已确认的对象关系落实到：

- 爬虫中心。
- 全局调度中心。
- 独立运行详情。
- 采集成果。
- API 产品中心。
- 客户授权工作区。
- 共享运维中心。

---

# 十四、最终架构裁决

我对当前两个工程的最终判断如下。

### Framework

**值得继续建设，不建议推倒重来。**

分布式调度、租约、阶段许可、插件注册、任务执行、资产提交、遥测和 SDK 已经具备较好的技术基础。

下一轮主要精力应投入多租户历史身份、故障一致性、遥测真实性和并发边界验证。

### Platform

**保留 XiHan.BasicApp 底座，重点重构 Maguire 业务适配层与产品工作流。**

当前问题不能简单归咎于 XiHan.BasicApp。它已经提供了权限、菜单、操作、契约生成、组件和后台作业等基础能力。

真正的问题是 Maguire 在迁入后，尚未完整承接 Framework 的领域模型和真实协议。

14 个实体、84 个操作、16 个页面、8 个可视化代表实现规模，尚不足以证明业务完成度。

### 关于调度计划的最终建议

**Spider、包版本和调度计划统一归入爬虫业务工作台，计划同时保留独立的全局调度入口。**

### 关于整体产品定位的最终建议

Maguire 应当具备两个清晰的业务目标。

- **数据采集平面**负责把数据可靠地采回来。
- **开放服务平面**负责把数据按照约定安全、准确、可计量地交付出去。

运行域、集群、资源治理、告警作为共享运维能力支撑两者。

---

**本轮结论：暂不通过生产验收。Framework 可以继续迭代，Platform 应优先恢复契约和业务真实性，再推进商业化与界面精修。**

本轮未修改任何文件。以上判断基于当前工作区源码，尚未通过真实 PostgreSQL 并发复现、浏览器端到端测试或故障注入验证的部分，不能视为已经完成动态验收。

