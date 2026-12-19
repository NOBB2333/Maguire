# 01 · Spider SDK 与业务代码契约

状态：规范提议，接口为设计示例，尚未编译。必须结合总体规范第4、5章、02/03/04文档实施；验收 D01/D02/D03/D04/D09。

## 1. 目标与非目标

Spider 是独立业务能力定义，负责请求构造、业务签名、解析、状态与派生；Package 是部署单元，Operation 是业务调用单元，Task 是可调度可恢复的步骤，Attempt 是领取后一次尝试。不得用 Spider 类实例表示 Run，不用 HttpRequestMessage 表示持久化任务，不把 HTTP 请求数等同于任务数。Invocation 为调用记录/关联 ID，可引用一个 Run 和根 Task；不创建第二套状态机。一个 Package 可注册多个 Spider/Operation；同一 Spider 可用于多租户多 Run。默认业务插件只依赖发布版 Maguire.Sdk/Abstractions 与自身第三方依赖。

## 2. SDK 公共对象

| 对象 | 必需字段/行为 | 禁止 |
|---|---|---|
| SpiderDefinition | stable ID、Package hash/version、配置 schema、operations、handlers、capabilities | 保存活跃会话或全局 mutable state |
| OperationDescriptor | ID、输入输出 schema、是否可重试、期限/资源策略、是否开放 API | 任意反射方法自动公开 |
| TaskSpec | task kind、稳定 operation/handler ID、版本、输入 schema/ref、业务键、source/session affinity、优先级、due/deadline、去重策略 | CLR Type/delegate/Task/HttpClient/临时签名作为持久格式 |
| RequestSpec | method、URI、headers、body 类型及可重放引用、响应模式、来源/会话/传输策略、超时及重试政策 | 直接保存 HttpRequestMessage/Stream/闭包 |
| SpiderContext | 当前 Task/Attempt/Run、租约、取消、Http、Session、Assets、Effects、checkpoint | 直接暴露数据库、Redis、MQ 客户端 |
| SpiderResponse | 状态码、响应头、最终 URI、内容类型、计时、独占 body owner | 默认转字符串、无限缓冲 |
| Effects | 0..n child task/result/asset/event/checkpoint，组合而非互斥 | 自动把所有结果当新网络请求 |

公开 SDK 不应直接暴露原生 HttpClient、HttpResponseMessage、底层 Channel 或数据库连接；普通 C# 方法为默认扩展。Generator 用于编译期 ID/Schema/委托注册和诊断；反射仅在加载可信插件注册阶段，禁止热路径按字符串查找 CLR 方法。ID 重命名必须改变包版本或显式迁移，不要求历史兼容。

## 3. 两种编码方式，一个执行器

声明式：从 Seed/Handler 发出 durable Request 或 Operation task；Runtime 调度后调用 Handler；适合长链、大规模发现。命令式：Operation 中以 async/await 使用 ISpiderClient；适合短多步流程及临时查询。两者允许混用；都使用统一资源准入、下载器和提交器；不另建引擎。

```csharp
// 设计示例；具体签名在 WP01 契约测试锁定。
[Spider("catalog")]
public sealed class CatalogSpider : Spider
{
    [SpiderOperation("price.query")]
    public async ValueTask<PriceResult> QueryAsync(PriceInput input, SpiderContext ctx, CancellationToken ct)
    {
        var session = await ctx.Http.SendJsonAsync<SessionDto>(BuildSessionRequest(input), ct);
        var data = await ctx.Http.SendJsonAsync<PriceDto>(
            RequestTarget.ForSource("catalog", "/price", ctx.Session.Id),
            req => { BuildPriceRequest(req, input, session); SignPrice(req, session); }, ct);
        return Map(data);
    }

    [SpiderHandler("parse.page")]
    public async ValueTask ParsePage(SpiderResponse response, SpiderContext ctx, CancellationToken ct)
    {
        var page = await response.ReadJsonAsync<PageDto>(ct);
        foreach (var item in page.Items)
        {
            await ctx.EmitResultAsync(item, ct);
            await ctx.EmitTaskAsync(TaskSpec.Operation("price.query", new PriceInput(item.Id)), ct);
        }
        if (page.NextCursor is not null)
            await ctx.EmitTaskAsync(TaskSpec.Operation("page.fetch", new PageInput(page.NextCursor)), ct);
    }
}
```

普通不签名请求直接 SendAsync(RequestSpec)；短时签名使用目标已声明的单次构造回调，实际许可后执行，禁止持久化。若框架允许默认重试，必须每次重建签名；不可重放的请求由 Operation 处理或终止，不盲重试。代码中不写假造签名算法；测试使用授权模拟源。返回值与 EmitResult 对同一结果不能重复提交；默认 Operation 返回值进入结果分支，显式 Emit 适合多结果。

### 长期凭据与重试策略多源交集（设计补充）

- **长期密钥引用（`SecretRef`）**：外部平台或数据源配置的长期凭据（如 `signingSecret`、API Token）不得解密后注入持久化 `TaskSpec` 或 `Plan` 输入 JSON；持久层仅保存 `secretRef`（与绑定 `AuthorizedDataSource.SecretRef` 一致），执行期由 `SpiderContext` 通过 `ITenantSecretVault` 按租户动态解析（见 `03-EXECUTION-AND-STATE.md` 与 `09-OPERATION-API.md`）。
- **重试约束保守交集**：编译期 `[SpiderOperation(IsOpenApi, IsRetryable)]` 元数据为权威下界。`Plan` 触发、任务预算、物理请求可重放性与失租恢复（`LeaseLost`）之间发生冲突时一律取**最保守交集**：`IsRetryable = false` 或 `MaxAttempts = 1` 的操作不得因旧计划快照、网络异常或失租自动重领而二次执行，须终态化并转人工核验。

## 4. 生命周期与依赖

包加载时构造不可变注册表；按 Run/Task scope 建立业务对象与依赖，默认无跨租户可变字段。不得把包的 Type、delegate、DTO、异常实例长期缓存于宿主默认上下文；跨边界只保留共享契约或序列化数据。Spider 不持有运行时线程池、调度器或 HttpClient 所有权；后台任务必须由受控宿主注册和取消，禁止孤立线程。插件可注册特殊 ITransport/ResultSink，默认不重复实现。

## 5. 输入输出与错误

公开 Operation 输入强类型 + JSON schema，参数验证失败返回明确错误；结果 DTO 按版本编码，业务键与 Task ID 分开。无结果、业务不存在、失败、取消必须可区别；不把异常吞成空结果。取消传播至网络/解析/提交，已确认副作用不回滚伪装成功。所有 API/CLI/测试使用相同契约。业务代码无需知道分片/冷段/消息系统。

## 6. 验收

编写真实普通 C# 样例，覆盖 GET、POST、签名、多步骤、直接输出、动态后续请求、文件；同一 Operation 通过 IDE、Host API、批量 Run 执行，金样本一致；无业务 Middleware 注册（框架自动执行轻量全局 Observer）、无框架内业务签名、无直接外部状态写入；编译器诊断重复 ID，版本不匹配拒绝。见 D01–D04、D09。
