using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Sdk;
using Maguire.Transport.Http;

namespace Maguire.Hosting.Plugins.Development;

/// <summary>
/// Options configuring a zero-external-infra local F5 <see cref="SpiderDevHost"/> (<c>07-DEVELOPMENT.md</c> §1, §3).
/// </summary>
public sealed class SpiderDevHostOptions
{
    /// <summary>
    /// Gets the session identifier for this dev host (defaults to <c>"local-f5"</c>).
    /// </summary>
    public string SessionId { get; init; } = "local-f5";

    /// <summary>
    /// Gets the package identifier developed in this host (defaults to <c>"dev.spider"</c>).
    /// </summary>
    public string PackageId { get; init; } = "dev.spider";

    /// <summary>
    /// Gets the dedicated dev quota concurrency ceiling (defaults to 4).
    /// </summary>
    public int MaxConcurrency { get; init; } = 4;

    /// <summary>
    /// Gets the allowed loopback <c>host:port</c> authorities for local fixture/mock workload servers.
    /// </summary>
    public IReadOnlyList<string> AllowedLoopbackAuthorities { get; init; } = Array.Empty<string>();

    /// <summary>
    /// Gets an optional working directory; when <see langword="null"/>, uses an isolated temporary directory
    /// deleted automatically on disposal.
    /// </summary>
    public string? WorkingDirectory { get; init; }

    /// <summary>
    /// Gets an optional JS sandbox instance wired into the dev loader (<c>ADR-0018</c>).
    /// Caller remains responsible for disposing an externally supplied sandbox after disposing <see cref="SpiderDevHost"/>.
    /// </summary>
    public IJsSandbox? JsSandbox { get; init; }
}

/// <summary>
/// Redacted physical HTTP request trace captured by <see cref="SpiderDevHost"/> (<c>07-DEVELOPMENT.md</c> §3).
/// </summary>
public sealed record DevRequestTrace(
    string Method,
    string SanitizedUri,
    IReadOnlyDictionary<string, IReadOnlyList<string>> RedactedRequestHeaders,
    int StatusCode,
    IReadOnlyDictionary<string, IReadOnlyList<string>> RedactedResponseHeaders,
    long? ContentLength,
    double WaitDurationMs,
    double TotalDurationMs);

/// <summary>
/// Structured local F5 invocation trace returned by <see cref="SpiderDevHost"/> (<c>07-DEVELOPMENT.md</c> §3).
/// </summary>
public sealed record DevInvocationTrace(
    SpiderVersionId VersionId,
    RunId RunId,
    GlobalTaskId TaskId,
    AttemptOutcomeKind Outcome,
    IReadOnlyList<DevRequestTrace> Requests,
    IReadOnlyList<CommittedResultRecord> Results,
    IReadOnlyList<TaskSpec> DerivedChildTasks,
    ReadOnlyMemory<byte>? OutputUtf8Json,
    string? ErrorCategory,
    string? ErrorMessage);

/// <summary>
/// Zero-external-infra local F5 Spider development host executing via <see cref="IFrontierStore"/>,
/// <see cref="IRunStore"/>, <see cref="IPluginRegistryStore"/>, <see cref="HttpTransport"/>,
/// <see cref="LocalResourceGovernor"/>, and <see cref="CollectibleAlcPluginLoader"/>
/// (<c>07-DEVELOPMENT.md</c> §1, §3, <c>D07</c>).
/// </summary>
public sealed class SpiderDevHost : IAsyncDisposable
{
    private readonly string _workingDir;
    private readonly bool _ownsWorkingDir;
    private readonly string _devPackagesRoot;
    private readonly IFrontierStore _frontierStore;
    private readonly IRunStore _runStore;
    private readonly IPluginRegistryStore _registryStore;
    private readonly CollectibleAlcPluginLoader _loader;
    private readonly DevelopmentSessionManager _sessionManager;
    private readonly LocalResourceGovernor _governor;
    private readonly InMemorySessionManager _sessions;
    private readonly HttpTransport _transport;
    private readonly DevTracingRequestExecutor _requestExecutor;
    private readonly ResultPipeline _resultPipeline;
    private readonly ExecutionEngine _executionEngine;
    private readonly WorkerExecutionLoop _workerLoop;
    private readonly ConcurrentQueue<ExecutionOutcome> _observedStages = new();

    private SpiderDevHost(
        string workingDir,
        bool ownsWorkingDir,
        IFrontierStore frontierStore,
        IRunStore runStore,
        IPluginRegistryStore registryStore,
        SpiderDevHostOptions options)
    {
        _workingDir = workingDir;
        _ownsWorkingDir = ownsWorkingDir;
        _devPackagesRoot = Path.Combine(workingDir, "dev-packages");
        Directory.CreateDirectory(_devPackagesRoot);

        _frontierStore = frontierStore;
        _runStore = runStore;
        _registryStore = registryStore;
        _loader = new CollectibleAlcPluginLoader(jsSandbox: options.JsSandbox);
        _sessionManager = new DevelopmentSessionManager(_registryStore, _loader);

        Session = _sessionManager.CreateSession(new DevelopmentSessionOptions
        {
            SessionId = options.SessionId,
            PackageId = options.PackageId,
            MaxConcurrency = options.MaxConcurrency,
        });

        ResourceScopeKey devTenantScope = new(ResourceScopeKind.Tenant, Session.TenantId.Value);
        _governor = new LocalResourceGovernor(
        [
            new ResourceQuotaPolicy(devTenantScope, new PolicyRevision(1), options.MaxConcurrency, null, null),
        ]);

        EndpointSecurityPolicy securityPolicy = new()
        {
            AllowedLoopbackAuthorities = new HashSet<string>(
                options.AllowedLoopbackAuthorities,
                StringComparer.OrdinalIgnoreCase),
        };
        EndpointSecurityValidator securityValidator = new(securityPolicy);

        _sessions = new InMemorySessionManager();
        _transport = new HttpTransport(new HttpTransportOptions(), securityValidator);
        FaultIsolatedExecutionObserver observer = new([new StageRecorderObserver(_observedStages)]);
        RequestExecutor innerExecutor = new(_governor, _sessions, _transport, observer);
        _requestExecutor = new DevTracingRequestExecutor(innerExecutor);
        _resultPipeline = new ResultPipeline(new NoOpResultSink(), _governor);

        ISpiderPackageExecutor packageExecutor = _loader.CreatePackageExecutor(_requestExecutor, resourceGovernor: _governor);
        _executionEngine = new ExecutionEngine(
            packageExecutor,
            _requestExecutor,
            _sessions,
            _governor,
            _resultPipeline,
            _frontierStore,
            observer,
            new WorkerIdentity(new WorkerId($"dev-worker-{Session.SessionId}"), 1));

        _workerLoop = new WorkerExecutionLoop(
            _frontierStore,
            _runStore,
            _executionEngine,
            new WorkerIdentity(new WorkerId($"dev-worker-{Session.SessionId}"), 1),
            new WorkerExecutionLoopOptions
            {
                WorkerConcurrency = options.MaxConcurrency,
                IdlePollInterval = TimeSpan.FromMilliseconds(10),
            });
    }

    /// <summary>
    /// Gets the isolated <see cref="DevelopmentSession"/> bound to this host.
    /// </summary>
    public DevelopmentSession Session { get; }

    /// <summary>
    /// Gets the development session manager managing <c>dev.&lt;session&gt;.&lt;seq&gt;</c> deployments.
    /// </summary>
    public DevelopmentSessionManager SessionManager => _sessionManager;

    /// <summary>
    /// Gets the underlying collectible ALC loader.
    /// </summary>
    public CollectibleAlcPluginLoader Loader => _loader;

    /// <summary>
    /// Gets the underlying plugin registry store.
    /// </summary>
    public IPluginRegistryStore RegistryStore => _registryStore;

    /// <summary>
    /// Gets the dev staging packages root directory.
    /// </summary>
    public string DevPackagesRoot => _devPackagesRoot;

    /// <summary>
    /// Creates an embedded local <see cref="SpiderDevHost"/> backed by an in-memory dev store
    /// requiring zero external infrastructure (<c>07-DEVELOPMENT.md</c> §1).
    /// </summary>
    public static SpiderDevHost CreateEmbedded(SpiderDevHostOptions? options = null)
    {
        SpiderDevHostOptions opts = options ?? new SpiderDevHostOptions();
        InMemoryDevStore memStore = new();
        return Create(memStore, memStore, memStore, opts);
    }

    /// <summary>
    /// Creates a <see cref="SpiderDevHost"/> wired to explicit persistence stores (e.g., SQLite WAL).
    /// </summary>
    public static SpiderDevHost Create(
        IFrontierStore frontierStore,
        IRunStore runStore,
        IPluginRegistryStore registryStore,
        SpiderDevHostOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(frontierStore);
        ArgumentNullException.ThrowIfNull(runStore);
        ArgumentNullException.ThrowIfNull(registryStore);

        SpiderDevHostOptions opts = options ?? new SpiderDevHostOptions();
        bool ownsDir = string.IsNullOrWhiteSpace(opts.WorkingDirectory);
        string workingDir = ownsDir
            ? Path.Combine(Path.GetTempPath(), $"maguire_devhost_{Guid.NewGuid():N}")
            : Path.GetFullPath(opts.WorkingDirectory!);
        Directory.CreateDirectory(workingDir);

        return new SpiderDevHost(workingDir, ownsDir, frontierStore, runStore, registryStore, opts);
    }

    /// <summary>
    /// Stages, loads, and activates a compiled build output directory into this host's isolated dev session.
    /// </summary>
    public ValueTask<InstalledSpiderPackage> DeployBuildOutputAsync(
        string buildOutputDirectory,
        CancellationToken ct = default) =>
        _sessionManager.DeployBuildOutputAsync(Session, buildOutputDirectory, _devPackagesRoot, ct);

    /// <summary>
    /// Executes a single <c>[SpiderOperation]</c> against the currently active dev version in this session
    /// and returns a full <see cref="DevInvocationTrace"/> with redacted headers, request timings, results,
    /// and derived child tasks.
    /// </summary>
    public async ValueTask<DevInvocationTrace> InvokeOperationAsync(
        SpiderId spiderId,
        string operationId,
        object? input = null,
        string sourceId = "dev-source",
        string authorizationScope = "dev-scope",
        CancellationToken ct = default)
    {
        byte[] inputBytes = input is null
            ? Array.Empty<byte>()
            : JsonSerializer.SerializeToUtf8Bytes(input, SpiderJsonDefaults.Options);

        return await InvokeOperationUtf8Async(spiderId, operationId, inputBytes, sourceId, authorizationScope, ct)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Executes a single <c>[SpiderOperation]</c> using raw UTF-8 JSON input against the currently active dev version.
    /// </summary>
    public async ValueTask<DevInvocationTrace> InvokeOperationUtf8Async(
        SpiderId spiderId,
        string operationId,
        ReadOnlyMemory<byte> inputUtf8Json,
        string sourceId = "dev-source",
        string authorizationScope = "dev-scope",
        CancellationToken ct = default)
    {
        SpiderVersionId version = Session.CurrentVersion
            ?? throw new InvalidOperationException("No dev plugin version has been deployed to this SpiderDevHost.");

        _requestExecutor.ClearTraces();

        RunRecord run = await _runStore.CreateRunAsync(
            new CreateRunRequest(
                Session.TenantId,
                Session.SolutionId,
                spiderId,
                version,
                IsInputSealed: false,
                InitialState: RunState.Running),
            ct).ConfigureAwait(false);

        TaskSpec spec = new(
            TaskKind.Operation,
            spiderId,
            version,
            operationId,
            "dev.input",
            inputUtf8Json,
            null,
            null,
            $"dev:{Guid.NewGuid():N}",
            Session.TenantId,
            Session.SolutionId,
            sourceId,
            authorizationScope);

        DedupScope scope = new(Session.TenantId, DedupScopeKind.Run, run.RunId.Value.ToString(), sourceId, authorizationScope, operationId);
        DedupKey dedupKey = new(scope, System.Text.Encoding.UTF8.GetBytes(spec.BusinessKey!), new UInt128(1, (ulong)run.RunId.Value));

        IReadOnlyList<TaskSubmissionReceipt> receipts = await _frontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(spec, dedupKey)],
            ct).ConfigureAwait(false);
        await _runStore.SealInputAsync(run.RunId, ct).ConfigureAwait(false);

        IReadOnlyList<LeasedTask> claimed = await _frontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId($"dev-{Session.SessionId}"), 1), 1, RunId: run.RunId),
            TimeSpan.FromMinutes(1),
            ct).ConfigureAwait(false);

        if (claimed.Count == 0)
        {
            throw new InvalidOperationException($"Failed to claim dev invocation task {receipts[0].TaskId}.");
        }

        LeasedTask leased = claimed[0];
        AttemptOutcome outcome = await _executionEngine.ExecuteTaskAsync(run.RunId, leased, run.Generation, ct)
            .ConfigureAwait(false);

        IReadOnlyList<CommittedResultRecord> committedResults = await _runStore
            .QueryResultsAsync(run.RunId, ct: ct)
            .ConfigureAwait(false);

        ReadOnlyMemory<byte>? firstOutput = committedResults.Count > 0
            ? committedResults[0].PayloadUtf8Json
            : (outcome.Effects.Results.Count > 0 ? outcome.Effects.Results[0].PayloadUtf8Json : null);

        TaskSpec[] derivedChildren = outcome.Effects.ChildTasks.Select(static c => c.Task).ToArray();
        DevRequestTrace[] requestTraces = _requestExecutor.DrainTraces();

        return new DevInvocationTrace(
            version,
            run.RunId,
            leased.TaskId,
            outcome.Kind,
            requestTraces,
            committedResults,
            derivedChildren,
            firstOutput,
            outcome.ErrorCategory,
            outcome.ErrorMessage);
    }

    /// <summary>
    /// Runs an entire multi-step dev Run (including derived child tasks) to completion.
    /// </summary>
    public async ValueTask<(RunRecord Run, IReadOnlyList<CommittedResultRecord> Results, IReadOnlyList<DevRequestTrace> Requests)> RunOperationToCompletionAsync(
        SpiderId spiderId,
        string operationId,
        object? input = null,
        string sourceId = "dev-source",
        string authorizationScope = "dev-scope",
        CancellationToken ct = default)
    {
        SpiderVersionId version = Session.CurrentVersion
            ?? throw new InvalidOperationException("No dev plugin version has been deployed to this SpiderDevHost.");

        _requestExecutor.ClearTraces();

        byte[] inputBytes = input is null
            ? Array.Empty<byte>()
            : JsonSerializer.SerializeToUtf8Bytes(input, SpiderJsonDefaults.Options);

        RunRecord run = await _runStore.CreateRunAsync(
            new CreateRunRequest(
                Session.TenantId,
                Session.SolutionId,
                spiderId,
                version,
                IsInputSealed: false,
                InitialState: RunState.Running),
            ct).ConfigureAwait(false);

        TaskSpec spec = new(
            TaskKind.Operation,
            spiderId,
            version,
            operationId,
            "dev.input",
            inputBytes,
            null,
            null,
            $"dev:{Guid.NewGuid():N}",
            Session.TenantId,
            Session.SolutionId,
            sourceId,
            authorizationScope);

        DedupScope scope = new(Session.TenantId, DedupScopeKind.Run, run.RunId.Value.ToString(), sourceId, authorizationScope, operationId);
        DedupKey dedupKey = new(scope, System.Text.Encoding.UTF8.GetBytes(spec.BusinessKey!), new UInt128(1, (ulong)run.RunId.Value));
        await _frontierStore.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, dedupKey)], ct).ConfigureAwait(false);
        await _runStore.SealInputAsync(run.RunId, ct).ConfigureAwait(false);

        RunRecord completed = await _workerLoop.RunUntilCompletedAsync(run.RunId, ct).ConfigureAwait(false);
        IReadOnlyList<CommittedResultRecord> results = await _runStore.QueryResultsAsync(run.RunId, ct: ct).ConfigureAwait(false);
        DevRequestTrace[] traces = _requestExecutor.DrainTraces();
        return (completed, results, traces);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await _resultPipeline.DisposeAsync().ConfigureAwait(false);
        _transport.Dispose();
        _governor.Dispose();
        _loader.Dispose();

        if (_ownsWorkingDir && Directory.Exists(_workingDir))
        {
            try
            {
                Directory.Delete(_workingDir, recursive: true);
            }
            catch
            {
            }
        }
    }

    private sealed class NoOpResultSink : IResultSink
    {
        public ValueTask WriteBatchAsync(
            RunId runId,
            GlobalTaskId taskId,
            IReadOnlyList<ResultEffect> results,
            CancellationToken ct = default) =>
            ValueTask.CompletedTask;
    }

    private sealed class StageRecorderObserver(ConcurrentQueue<ExecutionOutcome> stages) : IExecutionObserver
    {
        public void OnStarted(in ExecutionInfo info)
        {
        }

        public void OnCompleted(in ExecutionOutcome outcome) => stages.Enqueue(outcome);
    }

    internal sealed class DevTracingRequestExecutor(IRequestExecutor inner) : IRequestExecutor, IAttemptStreamingHttpProbe
    {
        private readonly ConcurrentQueue<DevRequestTrace> _traces = new();

        public bool HasActiveStreamingHttpPermit(GlobalTaskId taskId, AttemptEpoch attemptEpoch) =>
            inner is IAttemptStreamingHttpProbe probe && probe.HasActiveStreamingHttpPermit(taskId, attemptEpoch);

        public void ClearTraces()
        {
            while (_traces.TryDequeue(out _))
            {
            }
        }

        public DevRequestTrace[] DrainTraces()
        {
            List<DevRequestTrace> list = [];
            while (_traces.TryDequeue(out DevRequestTrace? trace))
            {
                list.Add(trace);
            }

            return list.ToArray();
        }

        public async ValueTask<TransportResponse> ExecuteAsync(
            RequestExecutionContext context,
            RequestSpec request,
            CancellationToken ct = default)
        {
            long ts = Stopwatch.GetTimestamp();
            TransportResponse response = await inner.ExecuteAsync(context, request, ct).ConfigureAwait(false);
            RecordTrace(request.Method, request.RequestUri.OriginalString, request.Headers, response, Stopwatch.GetElapsedTime(ts).TotalMilliseconds);
            return response;
        }

        public async ValueTask<TransportResponse> ExecuteAsync(
            RequestExecutionContext context,
            RequestTarget target,
            Action<IPostAdmissionRequestBuilder> configureAfterAdmission,
            CancellationToken ct = default)
        {
            long ts = Stopwatch.GetTimestamp();
            string method = "GET";
            string pathOrUri = target.TargetPathOrUri ?? target.AllowedOrigin?.OriginalString ?? string.Empty;
            IReadOnlyDictionary<string, IReadOnlyList<string>>? capturedHeaders = null;

            TransportResponse response = await inner.ExecuteAsync(
                context,
                target,
                builder =>
                {
                    configureAfterAdmission(builder);
                    method = builder.Method;
                    pathOrUri = builder.PathOrUri;
                    capturedHeaders = builder.Headers.ToDictionary(
                        static k => k.Key,
                        static v => (IReadOnlyList<string>)v.Value.ToArray(),
                        StringComparer.OrdinalIgnoreCase);
                },
                ct).ConfigureAwait(false);

            RecordTrace(method, pathOrUri, capturedHeaders, response, Stopwatch.GetElapsedTime(ts).TotalMilliseconds);
            return response;
        }

        private void RecordTrace(
            string method,
            string rawUri,
            IReadOnlyDictionary<string, IReadOnlyList<string>>? reqHeaders,
            TransportResponse response,
            double totalMs)
        {
            _traces.Enqueue(new DevRequestTrace(
                method,
                LogRedactor.Sanitize(rawUri, 512),
                RedactHeaders(reqHeaders),
                response.Metadata.StatusCode,
                RedactHeaders(response.Metadata.Headers),
                response.Metadata.ContentLength,
                response.Metadata.Timings.AdmissionWait.TotalMilliseconds,
                totalMs));
        }

        private static IReadOnlyDictionary<string, IReadOnlyList<string>> RedactHeaders(
            IReadOnlyDictionary<string, IReadOnlyList<string>>? headers)
        {
            if (headers is null || headers.Count == 0)
            {
                return new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase);
            }

            Dictionary<string, IReadOnlyList<string>> redacted = new(StringComparer.OrdinalIgnoreCase);
            foreach ((string key, IReadOnlyList<string> values) in headers)
            {
                if (LogRedactor.IsSensitiveKey(key))
                {
                    redacted[key] = ["[REDACTED]"];
                }
                else
                {
                    redacted[key] = values.Select(static v => LogRedactor.Sanitize(v, 256)).ToArray();
                }
            }

            return redacted;
        }
    }
}
