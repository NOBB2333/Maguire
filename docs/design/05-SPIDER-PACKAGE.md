# 05 · Spider Project 与 Package

## 1. 开发交付模型

借鉴 VS Code 插件开发/交付体验，而不是复制其运行时。Spider Project 为标准 .NET 11 C# 工程，源码、csproj、NuGet、PDB、测试正常使用；Spider Package 为版本化已编译产物，目录或 `.spider` ZIP 两种物理形态对应同一逻辑包。JSON 仅是清单、schema、参数配置；不写业务流程、脚本解释器、无代码 Spider、配置型 Spider、Marketplace。API 动态输入不是第三种 Spider。源码允许在开发机正常构建；生产不接收任意源码在线编译执行。

```text
Product.Spider/                         # 业务独立仓库/工程，不计入框架30个
  Product.Spider.csproj
  ProductSpider.cs
  Operations/
  Models/
  Parsers/
  Session/
  spider.json
  Fixtures/
  Properties/launchSettings.json
```

正式产物：

```text
product-1.1.0.spider (ZIP)
  spider.json
  Product.Spider.dll
  Product.Spider.deps.json
  Product.Spider.pdb                    # 可选；开发必须有
  <private dependency dlls>
  runtimes/                             # 必需 native/RID assets
  schemas/
  resources/
```

目录包与 ZIP 统一通过 staging 校验、hash、原子发布，禁止直接从仍在写入的 bin 目录执行。PackageVersion 以 (packageId, version, hash) 唯一；正式相同 version 不接受不同 hash。开发版本 `dev.<session>.<sequence>` 独立命名，不得污染正式注册表。

## 2. Manifest 与契约

```json
{
  "manifestVersion": 1,
  "packageId": "product.catalog",
  "version": "1.1.0",
  "sdkVersion": "1.0.0",
  "runtime": "managed",
  "entryAssembly": "Product.Spider.dll",
  "entryType": "Product.Catalog.Registration",
  "spiders": [{"id": "catalog", "operations": ["price.query", "category.fetch"]}],
  "capabilities": ["http", "assets"],
  "configurationSchema": "schemas/config.json"
}
```

示例版本非已发布版本。Manifest 由构建产物及 Generator 生成/校验；host 不盲信声明，核实注册结果、版本、协议、依赖、资源文件及包 hash；声明 capabilities 不等于授权。业务输入/输出 schema 与 Operation ID 来自显式注册，不通过反射自动暴露所有 public 方法。公共 SDK/Abstractions 在宿主默认上下文共享，插件私有依赖用各自解析器；不在包中混入整个运行时副本。MSBuild `EnableDynamicLoading`、`dotnet build/publish` 作为候选构建实践，实际模板验证 deps.json、复制规则、RID、PDB、源生成器、项目引用及本地 DevHost 使用；不要仅以编译成功代替装载测试。

## 3. CLI

`maguire new spider <name>` 生成标准工程；`maguire pack --project <csproj> --configuration Release` 完整构建、验证、归档；`maguire install <dir-or-spider>` 发布至 staging；`maguire list` / `test` / `activate` / `drain` / `unload` 返回机器可读状态；都由现有 Maguire.Host CLI 实现，不新增工具 csproj 或强制打包服务。源项目通过 SDK 及开发模式启动，无额外生产工程；正式只部署编译包。

文件 watcher 只作为发现通知，需完整扫描与幂等 reconciliation；自动装载至验证/待启用状态，开发态可自动启用；正式是否自动激活由明确策略控制，失败保留上一版本。禁止扫描任意 DLL 并执行入口。路径安全、ZIP 解包上限、hash、可信来源、SDK 兼容性是基本门禁；高级签名体系/供应链平台不在本轮扩张范围。

### 跨平台噪声过滤、双仓限额对齐与部署预留契约（设计补充）

- **跨平台噪声与半成品标记**：包哈希计算与解包校验需明确忽略规则（如 `.DS_Store`、`Thumbs.db`、`.verified`）与半成品拒收标记（如 `.writing`、`.incomplete`、`.tmp`）。该列表及包体积/条目数上限应作为单一可配置契约暴露（避免在 Framework 与 Platform 两端各写死一套常量），哈希计算与解包过滤口径必须完全一致；若两端独立校验，体积/条目上限须保持一致（防止上游放行而 `Maguire.Host` 拒收）。
- **部署前不可变冻结与原子归属预留**：外部控制端（如 `Maguire.Platform`）调用高权限 `Install` 网关之前，必须先在本地拷贝/封存为不可变 `.spider` 快照（防 TOCTOU 替换），完成清单解析与 SHA-256 校验，并在自身数据库以原子锁完成 `(tenant, packageId, version)` 归属占位；预检或归属校验失败时严禁调用安装网关，安装失败则回滚占位。

## 4. AOT

动态托管插件默认 JIT/PGO；NativeAOT 不能承诺任意动态托管程序集加载。预留运行类型与执行器边界，固定代码 AOT 或独立 native process 仅专项验证，不造 native ABI。参考 [官方插件教程](https://learn.microsoft.com/dotnet/core/tutorials/creating-app-with-plugin-support)；具体 net11 包和 SDK 版本须 WP00 锁定。

验收 D05/D06：标准 csproj 含独立 NuGet 依赖和 PDB；目录及 ZIP hash/注册一致；无框架源码改动即可安装和测试；同名私有依赖不同版本正常共存；损坏包、错误 SDK、重复版本不同 hash、半写入包均拒绝。
