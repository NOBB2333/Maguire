# Maguire · 架构图与资源控制图

图示是逻辑关系与资源所有权，不是所有请求的固定顺序；具体状态、许可、回滚以总纲及 [03](../design/03-EXECUTION-AND-STATE.md)、[08](../design/08-CONCURRENCY-OPTIONS.md)、[11](../design/11-OBSERVABILITY.md) 为准。蓝色为网络/入口，绿色为业务与结果，橙色为资源准入，紫色虚线为观测，灰色为权威状态。所有数值都是示例，不是实测。SVG 可缩放，PNG 便于预览，DOT 可重新渲染（使用 Graphviz `dot -Tsvg ...`）。

## 1. 总体架构

![总体架构](diagrams/01-runtime.svg)

[PNG](diagrams/01-runtime.png) · [DOT](diagrams/01-runtime.dot)

Spider 并不必经 Downloader；直接输出 Result、AssetContent、Event、Checkpoint，或子 Task（同一事务提交）。Downloader 使用共享标准传输与插件必要的特殊 Transport；完整 Worker 不默认跨 MQ 搬响应。控制面与业务平台不执行下载字节搬运。图中 PG 与 Frontier L2 指同一逻辑权威，不是两个数据库各自认定状态。Observer 不在数据流上，不允许阻断或修改结果。

## 2. 分层配额与横切约束

![全局分层配额](diagrams/02-quota.svg)

[PNG](diagrams/02-quota.png) · [DOT](diagrams/02-quota.dot)

全局 1000，A/B/C 硬上限 100/300/500，合计最多 900；D 为可选示例，追加 D 后名义 1200 仍不得超全局。各商家的 Spider/Run 子上限可超订，不表示保证容量。不同 Worker 的授权总和受同一权威约束；源/授权账号/IP/速率是横切约束，必须和层级配额同时满足。图中 B/C 的 Run 层省略，不代表不存在。Rate token 和 concurrency permit 分开。

## 3. 执行阶段资源控制

![分段资源](diagrams/03-stage-budget.svg)

[PNG](diagrams/03-stage-budget.png) · [DOT](diagrams/03-stage-budget.dot)

Task credit 与 HTTP 并发不等价，CPU 仅限可控计算段；HTTP permit 贯穿 body，文件分块字节预算，存储事务独立许可。无网络任务可直接输出。图中的重叠阶段按流式消费、统一取消、资源顺序及背压契约运行；不把等待网络的 Task 全部计作 CPU 使用，不持有父网络许可等待子请求。最终释放或进入 durable retry，未确认的外部副作用按幂等契约处理。
