using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Sdk;

/// <summary>
/// Adapts an <see cref="ISessionHandle"/> from <c>Maguire.Abstractions</c> to the SDK <see cref="ISpiderSession"/> surface.
/// </summary>
public sealed class SessionHandleSpiderSession : ISpiderSession
{
    private readonly ISessionHandle _handle;

    /// <summary>
    /// Initializes a new <see cref="SessionHandleSpiderSession"/>.
    /// </summary>
    /// <param name="handle">The underlying isolated session handle.</param>
    public SessionHandleSpiderSession(ISessionHandle handle)
    {
        ArgumentNullException.ThrowIfNull(handle);
        _handle = handle;
    }

    /// <inheritdoc />
    public string? Id => _handle.IsInvalidated ? null : _handle.SessionId;

    /// <inheritdoc />
    public string AuthorizationScope => _handle.AuthorizationScope;

    /// <inheritdoc />
    public IReadOnlyDictionary<string, string> Headers => _handle.Headers;

    /// <inheritdoc />
    public ValueTask<string?> GetCookieAsync(string name, CancellationToken ct = default) =>
        _handle.GetCookieAsync(name, ct);

    /// <inheritdoc />
    public ValueTask SetCookieAsync(string name, string value, CancellationToken ct = default) =>
        _handle.SetCookieAsync(name, value, ct);

    /// <inheritdoc />
    public ValueTask InvalidateAsync(CancellationToken ct = default) =>
        _handle.InvalidateAsync(ct);
}

/// <summary>
/// Bridges <see cref="ISpiderClient"/> calls from Spider code to <see cref="IRequestExecutor"/>.
/// </summary>
public sealed class ExecutorBackedSpiderClient : ISpiderClient
{
    private readonly IRequestExecutor _executor;
    private readonly RequestExecutionContext _context;

    /// <summary>
    /// Initializes a new <see cref="ExecutorBackedSpiderClient"/>.
    /// </summary>
    /// <param name="executor">The runtime request executor.</param>
    /// <param name="context">The active request execution context.</param>
    public ExecutorBackedSpiderClient(IRequestExecutor executor, RequestExecutionContext context)
    {
        ArgumentNullException.ThrowIfNull(executor);
        ArgumentNullException.ThrowIfNull(context);
        _executor = executor;
        _context = context;
    }

    /// <inheritdoc />
    public async ValueTask<SpiderResponse> SendAsync(RequestSpec request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        TransportResponse response = await _executor.ExecuteAsync(_context, request, ct).ConfigureAwait(false);
        return new SpiderResponse(response);
    }

    /// <inheritdoc />
    public async ValueTask<SpiderResponse> SendAsync(
        RequestTarget target,
        Action<RequestBuilder> configureAfterAdmission,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(configureAfterAdmission);

        TransportResponse response = await _executor.ExecuteAsync(
            _context,
            target,
            portBuilder =>
            {
                if (portBuilder is RequestBuilder sdkBuilder)
                {
                    configureAfterAdmission(sdkBuilder);
                    return;
                }

                RequestBuilder adapter = new(portBuilder.Target);
                configureAfterAdmission(adapter);
                CopyToPortBuilder(adapter, portBuilder);
            },
            ct).ConfigureAwait(false);

        return new SpiderResponse(response);
    }

    private static void CopyToPortBuilder(RequestBuilder source, IPostAdmissionRequestBuilder destination)
    {
        RequestSpec built = source.BuildSpec();
        destination
            .WithMethod(built.Method)
            .WithUri(built.RequestUri.IsAbsoluteUri ? built.RequestUri.AbsoluteUri : built.RequestUri.OriginalString)
            .WithBody(built.Body)
            .WithResponseMode(built.ResponseMode)
            .WithIdempotency(built.Idempotency)
            .WithTimeout(built.Timeout)
            .WithRetryPolicy(built.RetryPolicy)
            .WithDedupPolicy(built.DedupPolicy)
            .WithSessionAffinity(built.SessionAffinityKey);

        foreach ((string name, IReadOnlyList<string> values) in built.Headers)
        {
            if (values.Count > 0)
            {
                destination.WithHeader(name, values[^1]);
            }
        }

        if (source.IsSigned && source.SignedHeaderNames.Count > 0)
        {
            destination.MarkSignedHeaders([.. source.SignedHeaderNames]);
        }
    }
}

/// <summary>
/// Zero-reflection package executor bridging <see cref="ISpiderPackageRegistration"/> definitions to <see cref="ISpiderPackageExecutor"/>.
/// </summary>
public sealed class SdkSpiderPackageExecutor : ISpiderPackageExecutor
{
    private readonly IRequestExecutor _requestExecutor;
    private readonly ISpiderAssetClient _assetClient;
    private readonly IJsSandbox? _jsSandbox;
    private readonly IResourceGovernor? _resourceGovernor;
    private readonly Func<long>? _nextEventId;
    private readonly ConcurrentDictionary<SpiderPackageKey, SpiderEntry> _spiders = new();
    private static long s_globalEventSequence = (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() & 0x3FFFFFFFFFFL) << 16;

    /// <summary>
    /// Binary-compatible overload preserving the original 4-parameter public signature.
    /// </summary>
    public SdkSpiderPackageExecutor(
        IRequestExecutor requestExecutor,
        SpiderVersionId versionId,
        ISpiderPackageRegistration registration,
        ISpiderAssetClient? assetClient)
        : this(requestExecutor, versionId, registration, assetClient, jsSandbox: null, resourceGovernor: null)
    {
    }

    /// <summary>
    /// Initializes a new <see cref="SdkSpiderPackageExecutor"/> with an initial registered package.
    /// </summary>
    /// <param name="requestExecutor">The runtime request executor.</param>
    /// <param name="versionId">Pinned spider version identity.</param>
    /// <param name="registration">Compiled spider package registration.</param>
    /// <param name="assetClient">Optional spider asset helper client.</param>
    /// <param name="jsSandbox">Optional isolated JavaScript sandbox (<c>ADR-0018</c>).</param>
    /// <param name="resourceGovernor">Optional resource governor enforcing hierarchical JS sandbox quotas (<c>ADR-0018</c>).</param>
    public SdkSpiderPackageExecutor(
        IRequestExecutor requestExecutor,
        SpiderVersionId versionId,
        ISpiderPackageRegistration registration,
        ISpiderAssetClient? assetClient = null,
        IJsSandbox? jsSandbox = null,
        IResourceGovernor? resourceGovernor = null)
        : this(requestExecutor, assetClient, jsSandbox: jsSandbox, resourceGovernor: resourceGovernor)
    {
        RegisterPackage(versionId, registration);
    }

    /// <summary>
    /// Binary-compatible overload preserving the original 3-parameter public signature.
    /// </summary>
    public SdkSpiderPackageExecutor(
        IRequestExecutor requestExecutor,
        ISpiderAssetClient? assetClient,
        Func<long>? nextEventId)
        : this(requestExecutor, assetClient, nextEventId, jsSandbox: null, resourceGovernor: null)
    {
    }

    /// <summary>
    /// Initializes an empty <see cref="SdkSpiderPackageExecutor"/> that can register one or more pinned spider packages.
    /// </summary>
    /// <param name="requestExecutor">The runtime request executor.</param>
    /// <param name="assetClient">Optional spider asset helper client.</param>
    /// <param name="nextEventId">Optional monotonic positive event ID allocator.</param>
    /// <param name="jsSandbox">Optional isolated JavaScript sandbox (<c>ADR-0018</c>).</param>
    /// <param name="resourceGovernor">Optional resource governor enforcing hierarchical JS sandbox quotas (<c>ADR-0018</c>).</param>
    public SdkSpiderPackageExecutor(
        IRequestExecutor requestExecutor,
        ISpiderAssetClient? assetClient = null,
        Func<long>? nextEventId = null,
        IJsSandbox? jsSandbox = null,
        IResourceGovernor? resourceGovernor = null)
    {
        ArgumentNullException.ThrowIfNull(requestExecutor);
        _requestExecutor = requestExecutor;
        _assetClient = assetClient ?? DefaultSpiderAssetClient.Instance;
        _nextEventId = nextEventId;
        _jsSandbox = jsSandbox;
        _resourceGovernor = resourceGovernor;
    }

    /// <summary>
    /// Registers all spiders from a compiled <see cref="ISpiderPackageRegistration"/> under a pinned <see cref="SpiderVersionId"/>.
    /// </summary>
    /// <param name="versionId">Pinned spider version identity.</param>
    /// <param name="registration">Compiled spider package registration.</param>
    public void RegisterPackage(SpiderVersionId versionId, ISpiderPackageRegistration registration)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        ArgumentNullException.ThrowIfNull(registration);

        foreach (SpiderDefinition def in registration.Spiders)
        {
            Dictionary<string, OperationDescriptor> ops = new(StringComparer.Ordinal);
            foreach (OperationDescriptor op in def.Operations)
            {
                ops[op.Id] = op;
            }

            Dictionary<string, HandlerDescriptor> handlers = new(StringComparer.Ordinal);
            foreach (HandlerDescriptor handler in def.Handlers)
            {
                handlers[handler.Id] = handler;
            }

            SpiderPackageKey key = new(
                def.Id,
                versionId.PackageId,
                versionId.Version,
                versionId.ContentHash);

            _spiders[key] = new SpiderEntry(def, ops, handlers);
        }
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<RequestSpec> SeedAsync(
        SpiderSeedExecutionRequest request,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        SpiderEntry entry = ResolveSpider(request.SpiderId, request.SpiderVersion);
        Spider spider = entry.Definition.Factory();
        SpiderSeedContext seedContext = new(
            request.TenantId,
            request.SolutionId,
            request.SpiderId,
            request.SpiderVersion,
            request.RunId,
            request.SeedInputUtf8Json,
            request.Parameters);

        await foreach (RequestSpec spec in spider.SeedAsync(seedContext, ct).ConfigureAwait(false))
        {
            yield return spec;
        }
    }

    /// <inheritdoc />
    public async ValueTask<SpiderExecutionResult> ExecuteOperationAsync(
        SpiderExecutionRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        SpiderEntry entry = ResolveSpider(request.SpiderId, request.SpiderVersion);

        if (!entry.Operations.TryGetValue(request.TargetName, out OperationDescriptor? operation))
        {
            throw new InvalidOperationException(
                $"Operation '{request.TargetName}' is not registered on spider '{request.SpiderId}' ({request.SpiderVersion}).");
        }

        using CancellationTokenSource linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, request.CancellationToken);
        SpiderContext context = CreateSpiderContext(request, linkedCts.Token);
        Spider spider = entry.Definition.Factory();

        ReadOnlyMemory<byte>? output = await operation.Invoker(
            spider,
            request.InputUtf8Json,
            context,
            linkedCts.Token).ConfigureAwait(false);

        return new SpiderExecutionResult(context.BuildEffects(), output);
    }

    /// <inheritdoc />
    public async ValueTask<TaskEffects> ExecuteHandlerAsync(
        SpiderExecutionRequest request,
        TransportResponse response,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(response);
        SpiderEntry entry = ResolveSpider(request.SpiderId, request.SpiderVersion);

        if (!entry.Handlers.TryGetValue(request.TargetName, out HandlerDescriptor? handler))
        {
            throw new InvalidOperationException(
                $"Handler '{request.TargetName}' is not registered on spider '{request.SpiderId}' ({request.SpiderVersion}).");
        }

        using CancellationTokenSource linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, request.CancellationToken);
        SpiderContext context = CreateSpiderContext(request, linkedCts.Token);
        Spider spider = entry.Definition.Factory();

        await using SpiderResponse spiderResponse = new(response);
        await handler.Invoker(spider, spiderResponse, context, linkedCts.Token).ConfigureAwait(false);
        return context.BuildEffects();
    }

    /// <inheritdoc />
    public bool IsOperationRetryable(SpiderVersionId versionId, SpiderId spiderId, string operationId) =>
        TryGetOperationMetadata(versionId, spiderId, operationId)?.IsRetryable ?? true;

    /// <inheritdoc />
    public (bool IsOpenApi, bool IsRetryable)? TryGetOperationMetadata(
        SpiderVersionId versionId,
        SpiderId spiderId,
        string operationId)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        SpiderPackageKey key = new(spiderId.Value, versionId.PackageId, versionId.Version, versionId.ContentHash);
        if (_spiders.TryGetValue(key, out SpiderEntry? entry) &&
            entry.Operations.TryGetValue(operationId.Trim(), out OperationDescriptor? op))
        {
            return (op.IsOpenApi, op.IsRetryable);
        }

        return null;
    }

    private SpiderEntry ResolveSpider(SpiderId spiderId, SpiderVersionId version)
    {
        SpiderPackageKey key = new(spiderId.Value, version.PackageId, version.Version, version.ContentHash);
        if (_spiders.TryGetValue(key, out SpiderEntry? entry))
        {
            return entry;
        }

        throw new InvalidOperationException(
            $"Spider '{spiderId}' with pinned version '{version}' is not registered in this package executor.");
    }

    private SpiderContext CreateSpiderContext(SpiderExecutionRequest request, CancellationToken ct)
    {
        RequestExecutionContext reqContext = new(
            request.TenantId,
            request.SolutionId,
            request.SpiderId,
            request.SpiderVersion,
            request.RunId,
            request.TaskId,
            request.AttemptEpoch,
            request.WorkerIdentity,
            request.Session,
            ct);

        ExecutorBackedSpiderClient client = new(_requestExecutor, reqContext);
        SessionHandleSpiderSession session = new(request.Session);
        IAttemptStreamingHttpProbe? streamingProbe = _requestExecutor as IAttemptStreamingHttpProbe;

        return new SpiderContext(
            request.TenantId,
            request.SolutionId,
            request.SpiderId,
            request.SpiderVersion,
            request.RunId,
            request.TaskId,
            request.AttemptEpoch,
            client,
            session,
            _assetClient,
            request.DefaultSourceId,
            request.DefaultAuthorizationScope,
            _nextEventId ?? (() => Interlocked.Increment(ref s_globalEventSequence)),
            ct,
            opId => IsOperationRetryable(request.SpiderVersion, request.SpiderId, opId),
            request.SecretResolver,
            _jsSandbox is null
                ? null
                : new SandboxBackedSpiderJsClient(
                    _jsSandbox,
                    request.TenantId,
                    request.SpiderVersion,
                    Guid.NewGuid(),
                    ct,
                    _resourceGovernor,
                    request.SolutionId,
                    request.SpiderId,
                    request.RunId,
                    request.WorkerIdentity,
                    streamingProbe is null
                        ? null
                        : () => streamingProbe.HasActiveStreamingHttpPermit(request.TaskId, request.AttemptEpoch)));
    }

    private readonly record struct SpiderPackageKey(
        string SpiderId,
        string PackageId,
        string Version,
        string ContentHash);

    private sealed record SpiderEntry(
        SpiderDefinition Definition,
        IReadOnlyDictionary<string, OperationDescriptor> Operations,
        IReadOnlyDictionary<string, HandlerDescriptor> Handlers);
}
