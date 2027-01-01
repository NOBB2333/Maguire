using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;

namespace Maguire.Runtime.Execution;

/// <summary>
/// Non-linear task execution engine driving declarative <see cref="TaskKind.Handler"/>, imperative
/// <see cref="TaskKind.Operation"/>, and <see cref="TaskKind.AssetDownload"/> attempts with bounded
/// <see cref="ResultPipeline"/> delivery, pre-commit asset staging, isolated stage permits, and atomic
/// <see cref="IFrontierStore"/> commits (<c>TECHNICAL-SPEC.md</c> §4.3, §12.5.2, <c>03-EXECUTION-AND-STATE.md</c>).
/// </summary>
public sealed class ExecutionEngine
{
    private readonly ISpiderPackageExecutor _packageExecutor;
    private readonly IRequestExecutor _requestExecutor;
    private readonly ISessionManager _sessionManager;
    private readonly IResourceGovernor _resourceGovernor;
    private readonly ResultPipeline? _resultPipeline;
    private readonly IFrontierStore? _frontierStore;
    private readonly IRuntimeAssetStager? _assetStager;
    private readonly IExecutionObserver _observer;
    private readonly WorkerIdentity _workerIdentity;
    private readonly ITenantSecretVault? _secretVault;
    private readonly IHttpExchangeStore? _httpExchangeStore;

    /// <summary>
    /// Initializes a new <see cref="ExecutionEngine"/>.
    /// </summary>
    public ExecutionEngine(
        ISpiderPackageExecutor packageExecutor,
        IRequestExecutor requestExecutor,
        ISessionManager sessionManager,
        IResourceGovernor resourceGovernor,
        ResultPipeline? resultPipeline = null,
        IFrontierStore? frontierStore = null,
        IExecutionObserver? observer = null,
        WorkerIdentity? workerIdentity = null,
        IRuntimeAssetStager? assetStager = null,
        ITenantSecretVault? secretVault = null,
        IHttpExchangeStore? httpExchangeStore = null)
    {
        ArgumentNullException.ThrowIfNull(packageExecutor);
        ArgumentNullException.ThrowIfNull(requestExecutor);
        ArgumentNullException.ThrowIfNull(sessionManager);
        ArgumentNullException.ThrowIfNull(resourceGovernor);

        _packageExecutor = packageExecutor;
        _requestExecutor = requestExecutor;
        _sessionManager = sessionManager;
        _resourceGovernor = resourceGovernor;
        _resultPipeline = resultPipeline;
        _frontierStore = frontierStore;
        _assetStager = assetStager;
        _observer = observer ?? new FaultIsolatedExecutionObserver();
        _workerIdentity = workerIdentity ?? new WorkerIdentity(new WorkerId("local-worker"), 1);
        _secretVault = secretVault;
        _httpExchangeStore = httpExchangeStore;
    }

    /// <summary>
    /// Gets a value indicating whether an independent <see cref="ResultPipeline"/> branch is configured.
    /// </summary>
    public bool HasResultPipeline => _resultPipeline is not null;

    /// <summary>
    /// Executes a single leased task attempt and commits its <see cref="AttemptOutcome"/>
    /// to <see cref="IFrontierStore"/> when configured.
    /// </summary>
    public ValueTask<AttemptOutcome> ExecuteTaskAsync(
        RunId runId,
        LeasedTask leasedTask,
        RunGeneration runGeneration,
        CancellationToken ct = default) =>
        ExecuteCoreAsync(
            runId,
            leasedTask,
            runGeneration,
            _frontierStore is null ? null : DefaultCommitAsync,
            ct);

    /// <summary>
    /// Executes a single leased task attempt and commits its <see cref="AttemptOutcome"/> via
    /// <paramref name="commitAsync"/> under a <see cref="ResourceStageKind.Storage"/> permit,
    /// invoking <see cref="IExecutionObserver.OnCompleted"/> strictly AFTER the authoritative commit verdict (<c>Q10</c>, <c>Q12</c>).
    /// </summary>
    public ValueTask<AttemptOutcome> ExecuteWithCommitAsync(
        RunId runId,
        LeasedTask leasedTask,
        RunGeneration runGeneration,
        Func<CommitBatchItem, CancellationToken, ValueTask<CommitItemResult>> commitAsync,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(commitAsync);
        return ExecuteCoreAsync(runId, leasedTask, runGeneration, commitAsync, ct);
    }

    /// <summary>
    /// Executes a single leased task attempt and returns its <see cref="AttemptOutcome"/> without
    /// calling <see cref="IFrontierStore.CommitBatchAsync"/> (for callers committing batches manually).
    /// </summary>
    public ValueTask<AttemptOutcome> ExecuteAttemptAsync(
        RunId runId,
        LeasedTask leasedTask,
        CancellationToken ct = default) =>
        ExecuteCoreAsync(runId, leasedTask, RunGeneration.Initial, commitAsync: null, ct);

    private async ValueTask<CommitItemResult> DefaultCommitAsync(CommitBatchItem item, CancellationToken ct)
    {
        IReadOnlyList<CommitItemResult> results = await _frontierStore!
            .CommitBatchAsync([item], ct)
            .ConfigureAwait(false);
        return results.Count > 0
            ? results[0]
            : new CommitItemResult(item.TaskId, item.AttemptEpoch, false, "No commit result returned.");
    }

    private async ValueTask<AttemptOutcome> ExecuteCoreAsync(
        RunId runId,
        LeasedTask leasedTask,
        RunGeneration runGeneration,
        Func<CommitBatchItem, CancellationToken, ValueTask<CommitItemResult>>? commitAsync,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(leasedTask);
        ct.ThrowIfCancellationRequested();

        TaskSpec spec = leasedTask.Spec;
        long startTs = Stopwatch.GetTimestamp();
        DateTimeOffset startedAtUtc = DateTimeOffset.UtcNow;

        ExecutionInfo startInfo = new(
            ExecutionStage.TaskAttempt,
            startedAtUtc,
            spec.TenantId,
            spec.SolutionId,
            spec.SpiderId,
            spec.SpiderVersion,
            runId,
            leasedTask.TaskId,
            leasedTask.AttemptEpoch,
            requestId: null,
            _workerIdentity.WorkerId,
            _workerIdentity.Incarnation,
            Activity.Current?.TraceId.ToString(),
            Activity.Current?.SpanId.ToString());

        _observer.OnStarted(in startInfo);

        AttemptOutcome outcome;
        ExecutionOutcomeKind observedOutcome = ExecutionOutcomeKind.Succeeded;
        string? errorCategory = null;
        bool allowAutoRetry = spec.RetryPolicy.MaxAttempts > 1 &&
            (spec.Kind != TaskKind.Operation ||
             _packageExecutor.IsOperationRetryable(spec.SpiderVersion, spec.SpiderId, spec.TargetName));

        using AttemptTelemetryScope telemetryScope = AttemptTelemetryScope.Begin();
        using AttemptHttpExchangeScope exchangeScope = AttemptHttpExchangeScope.Begin(partitionId: 0);
        try
        {
            try
            {
                string sessionId = spec.SessionAffinityKey ?? $"run:{runId.Value.ToString(CultureInfo.InvariantCulture)}";
                ISessionHandle session = await _sessionManager.GetOrCreateAsync(
                    spec.TenantId,
                    spec.AuthorizationScope,
                    sessionId,
                    ttl: null,
                    ct).ConfigureAwait(false);

                if (_sessionManager is InMemorySessionManager inMemorySessions)
                {
                    inMemorySessions.TrackRunSession(runId, spec.TenantId, spec.AuthorizationScope, sessionId);
                }

                Func<string, CancellationToken, ValueTask<string?>>? secretResolver = _secretVault is null
                    ? null
                    : (secretRef, token) => _secretVault.ResolveSecretAsync(spec.TenantId, secretRef, token);

                SpiderExecutionRequest execRequest = new(
                    spec.TenantId,
                    spec.SolutionId,
                    spec.SpiderId,
                    spec.SpiderVersion,
                    runId,
                    leasedTask.TaskId,
                    leasedTask.AttemptEpoch,
                    _workerIdentity,
                    spec.TargetName,
                    spec.InputUtf8Json,
                    spec.SourceId,
                    spec.AuthorizationScope,
                    session,
                    ct,
                    secretResolver);

                TaskEffects effects;
                if (spec.Kind == TaskKind.Handler)
                {
                    RequestSpec declarative = spec.DeclarativeRequest
                        ?? throw new InvalidOperationException("TaskKind.Handler requires a non-null DeclarativeRequest.");

                    RequestExecutionContext reqContext = new(
                        spec.TenantId,
                        spec.SolutionId,
                        spec.SpiderId,
                        spec.SpiderVersion,
                        runId,
                        leasedTask.TaskId,
                        leasedTask.AttemptEpoch,
                        _workerIdentity,
                        session,
                        ct);

                    await using TransportResponse transportResponse = await _requestExecutor
                        .ExecuteAsync(reqContext, declarative, ct)
                        .ConfigureAwait(false);

                    long cpuPermitTs = Stopwatch.GetTimestamp();
                    ResourceScopeKey cpuScope = new(ResourceScopeKind.Spider, spec.SpiderId.Value);
                    await using IResourcePermit cpuPermit = await _resourceGovernor.AcquireStagePermitAsync(
                        ResourceStageKind.CpuParse,
                        cpuScope,
                        estimatedBytes: 0,
                        ct).ConfigureAwait(false);
                    telemetryScope.RecordQuotaWait(Stopwatch.GetElapsedTime(cpuPermitTs).TotalMilliseconds);

                    long parseTs = Stopwatch.GetTimestamp();
                    effects = await _packageExecutor.ExecuteHandlerAsync(execRequest, transportResponse, ct)
                        .ConfigureAwait(false);
                    telemetryScope.RecordParse(Stopwatch.GetElapsedTime(parseTs).TotalMilliseconds);
                }
                else if (spec.Kind == TaskKind.Operation)
                {
                    long opTs = Stopwatch.GetTimestamp();
                    SpiderExecutionResult result = await _packageExecutor
                        .ExecuteOperationAsync(execRequest, ct)
                        .ConfigureAwait(false);
                    double opElapsedMs = Stopwatch.GetElapsedTime(opTs).TotalMilliseconds;
                    telemetryScope.RecordParse(Math.Max(0.0, opElapsedMs - telemetryScope.TotalRecordedTransportMs));
                    effects = result.Effects;
                }
                else if (spec.Kind == TaskKind.AssetDownload)
                {
                    if (_assetStager is null)
                    {
                        throw new InvalidOperationException("TaskKind.AssetDownload requires a configured IRuntimeAssetStager / IObjectStore.");
                    }

                    RequestSpec assetRequest = spec.DeclarativeRequest
                        ?? throw new InvalidOperationException("TaskKind.AssetDownload requires a non-null DeclarativeRequest.");

                    (string? logicalName, AssetId? expectedDigest) = ParseRemoteAssetMetadata(spec.InputUtf8Json);
                    string assetKey = $"task:{leasedTask.TaskId.Value.ToString(CultureInfo.InvariantCulture)}";
                    string idemKey = $"task:{leasedTask.TaskId.Value.ToString(CultureInfo.InvariantCulture)}:remote:0";

                    long dlTs = Stopwatch.GetTimestamp();
                    StagedAssetCommitRecord staged = await _assetStager.DownloadAndStageRemoteAssetAsync(
                        new RemoteAssetStageRequest(
                            spec.TenantId,
                            spec.SolutionId,
                            spec.SpiderId,
                            spec.SpiderVersion,
                            runId,
                            leasedTask.TaskId,
                            leasedTask.AttemptEpoch,
                            _workerIdentity,
                            assetRequest,
                            assetKey,
                            logicalName,
                            expectedDigest,
                            spec.BusinessKey,
                            idemKey),
                        ct).ConfigureAwait(false);
                    telemetryScope.RecordDownload(Stopwatch.GetElapsedTime(dlTs).TotalMilliseconds, staged.SizeBytes);

                    effects = new TaskEffects(
                        Array.Empty<ResultEffect>(),
                        Array.Empty<ChildTaskEffect>(),
                        Array.Empty<RemoteAssetEffect>(),
                        Array.Empty<InlineAssetEffect>(),
                        Array.Empty<DomainEventEffect>(),
                        Array.Empty<CheckpointEffect>(),
                        [staged]);
                }
                else
                {
                    throw new NotSupportedException($"Unsupported TaskKind '{spec.Kind}'.");
                }

                if (effects.InlineAssets.Count > 0)
                {
                    if (_assetStager is null)
                    {
                        throw new InvalidOperationException(
                            "Task emitted inline assets, but no IRuntimeAssetStager / IObjectStore is configured.");
                    }

                    List<StagedAssetCommitRecord> stagedAssets = new(effects.StagedAssets.Count + effects.InlineAssets.Count);
                    stagedAssets.AddRange(effects.StagedAssets);
                    for (int i = 0; i < effects.InlineAssets.Count; i++)
                    {
                        InlineAssetEffect inline = effects.InlineAssets[i];
                        string idemKey = $"task:{leasedTask.TaskId.Value.ToString(CultureInfo.InvariantCulture)}:inline:{i.ToString(CultureInfo.InvariantCulture)}";
                        StagedAssetCommitRecord staged = await _assetStager.StageInlineAssetAsync(
                            spec.TenantId,
                            runId,
                            leasedTask.TaskId,
                            spec.AuthorizationScope,
                            inline,
                            idemKey,
                            ct).ConfigureAwait(false);
                        stagedAssets.Add(staged);
                    }

                    effects = new TaskEffects(
                        effects.Results,
                        effects.ChildTasks,
                        effects.RemoteAssets,
                        effects.InlineAssets,
                        effects.DomainEvents,
                        effects.Checkpoints,
                        Array.AsReadOnly(stagedAssets.ToArray()));
                }

                if (_resultPipeline is not null && effects.Results.Count > 0)
                {
                    await _resultPipeline.SubmitAsync(runId, leasedTask.TaskId, effects.Results, ct)
                        .ConfigureAwait(false);
                }

                outcome = new AttemptOutcome(
                    AttemptOutcomeKind.Succeeded,
                    effects,
                    CompletedAtUtc: DateTimeOffset.UtcNow,
                    PhaseTimings: telemetryScope.Snapshot());
            }
            catch (OperationCanceledException ex)
            {
                observedOutcome = ExecutionOutcomeKind.Cancelled;
                errorCategory = ex.GetType().Name;
                outcome = new AttemptOutcome(
                    AttemptOutcomeKind.Cancelled,
                    TaskEffects.Empty,
                    ErrorCategory: errorCategory,
                    ErrorMessage: LogRedactor.SanitizeException(ex, 512),
                    CompletedAtUtc: DateTimeOffset.UtcNow,
                    PhaseTimings: telemetryScope.Snapshot());
            }
            catch (JsSandboxException ex) when (ex.ErrorKind is JsSandboxErrorKind.Busy or JsSandboxErrorKind.Timeout or JsSandboxErrorKind.ProcessCrashed && allowAutoRetry)
            {
                observedOutcome = ExecutionOutcomeKind.Failed;
                errorCategory = $"JsSandbox.{ex.ErrorKind}";
                outcome = new AttemptOutcome(
                    AttemptOutcomeKind.RetryableFailure,
                    TaskEffects.Empty,
                    ErrorCategory: errorCategory,
                    ErrorMessage: LogRedactor.SanitizeException(ex, 512),
                    CompletedAtUtc: DateTimeOffset.UtcNow,
                    PhaseTimings: telemetryScope.Snapshot());
            }
            catch (QuotaAdmissionException ex) when (ex.WaitReason == ResourceWaitReason.GrantUnavailable && allowAutoRetry)
            {
                observedOutcome = ExecutionOutcomeKind.Failed;
                errorCategory = $"Quota.{ex.WaitReason}";
                outcome = new AttemptOutcome(
                    AttemptOutcomeKind.RetryableFailure,
                    TaskEffects.Empty,
                    ErrorCategory: errorCategory,
                    ErrorMessage: LogRedactor.SanitizeException(ex, 512),
                    CompletedAtUtc: DateTimeOffset.UtcNow,
                    PhaseTimings: telemetryScope.Snapshot());
            }
            catch (Exception ex) when (ex is HttpRequestException or TimeoutException or IOException && allowAutoRetry)
            {
                observedOutcome = ExecutionOutcomeKind.Failed;
                errorCategory = ex.GetType().Name;
                outcome = new AttemptOutcome(
                    AttemptOutcomeKind.RetryableFailure,
                    TaskEffects.Empty,
                    ErrorCategory: errorCategory,
                    ErrorMessage: LogRedactor.SanitizeException(ex, 512),
                    CompletedAtUtc: DateTimeOffset.UtcNow,
                    PhaseTimings: telemetryScope.Snapshot());
            }
            catch (Exception ex)
            {
                observedOutcome = ex is UnauthorizedAccessException
                    ? ExecutionOutcomeKind.Rejected
                    : ExecutionOutcomeKind.Failed;
                errorCategory = ex.GetType().Name;
                outcome = new AttemptOutcome(
                    AttemptOutcomeKind.PermanentFailure,
                    TaskEffects.Empty,
                    ErrorCategory: errorCategory,
                    ErrorMessage: LogRedactor.SanitizeException(ex, 512),
                    CompletedAtUtc: DateTimeOffset.UtcNow,
                    PhaseTimings: telemetryScope.Snapshot());
            }

            IReadOnlyList<HttpExchangeRecord> capturedExchanges = exchangeScope.Drain();
            if (exchangeScope.LastExchangeId.HasValue)
            {
                telemetryScope.SetPrimaryExchangeId(exchangeScope.LastExchangeId.Value);
                outcome = outcome with { PhaseTimings = telemetryScope.Snapshot() };
            }

            if (capturedExchanges.Count > 0 && _httpExchangeStore is not null)
            {
                await _httpExchangeStore.WriteBatchAsync(capturedExchanges, CancellationToken.None)
                    .ConfigureAwait(false);
            }

            if (commitAsync is not null)
            {
                try
                {
                    CancellationToken commitCt = outcome.Kind == AttemptOutcomeKind.Cancelled ? CancellationToken.None : ct;
                    long commitBytes = EstimateCommitBytes(outcome.Effects);
                    ResourceScopeKey storageScope = new(ResourceScopeKind.Worker, $"stage:{ResourceStageKind.Storage}");

                    long storagePermitTs = Stopwatch.GetTimestamp();
                    await using IResourcePermit storagePermit = await _resourceGovernor
                        .AcquireStagePermitAsync(ResourceStageKind.Storage, storageScope, commitBytes, commitCt)
                        .ConfigureAwait(false);
                    telemetryScope.RecordQuotaWait(Stopwatch.GetElapsedTime(storagePermitTs).TotalMilliseconds);
                    outcome = outcome with { PhaseTimings = telemetryScope.Snapshot() };

                    long commitTs = Stopwatch.GetTimestamp();
                    CommitItemResult commitResult = await commitAsync(
                        new CommitBatchItem(leasedTask.TaskId, leasedTask.AttemptEpoch, runGeneration, outcome),
                        commitCt).ConfigureAwait(false);
                    telemetryScope.RecordCommit(Stopwatch.GetElapsedTime(commitTs).TotalMilliseconds);
                    outcome = outcome with { PhaseTimings = telemetryScope.Snapshot() };

                    if (!commitResult.Committed)
                    {
                        observedOutcome = ExecutionOutcomeKind.LeaseLost;
                        errorCategory = "LeaseLost";
                        outcome = outcome with
                        {
                            Kind = AttemptOutcomeKind.LeaseLost,
                            ErrorCategory = "LeaseLost",
                            ErrorMessage = commitResult.RejectionReason,
                        };
                    }
                }
                catch (OperationCanceledException ex)
                {
                    observedOutcome = ExecutionOutcomeKind.Cancelled;
                    errorCategory = ex.GetType().Name;
                    throw;
                }
                catch (Exception ex)
                {
                    observedOutcome = ExecutionOutcomeKind.Failed;
                    errorCategory = ex.GetType().Name;
                    throw;
                }
            }

            return outcome;
        }
        finally
        {
            ExecutionOutcome completedInfo = new(
                ExecutionStage.TaskAttempt,
                observedOutcome,
                Stopwatch.GetElapsedTime(startTs).TotalMilliseconds,
                tenantId: spec.TenantId,
                solutionId: spec.SolutionId,
                spiderId: spec.SpiderId,
                spiderVersion: spec.SpiderVersion,
                runId: runId,
                taskId: leasedTask.TaskId,
                attempt: leasedTask.AttemptEpoch,
                workerId: _workerIdentity.WorkerId,
                workerIncarnation: _workerIdentity.Incarnation,
                traceId: Activity.Current?.TraceId.ToString(),
                spanId: Activity.Current?.SpanId.ToString(),
                errorCategory: errorCategory);

            _observer.OnCompleted(in completedInfo);
        }
    }

    private static (string? LogicalName, AssetId? ExpectedDigest) ParseRemoteAssetMetadata(ReadOnlyMemory<byte> inputUtf8Json)
    {
        if (inputUtf8Json.IsEmpty)
        {
            return (null, null);
        }

        try
        {
            using JsonDocument doc = JsonDocument.Parse(inputUtf8Json);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                return (null, null);
            }

            string? logicalName = doc.RootElement.TryGetProperty("logicalName", out JsonElement ln) && ln.ValueKind == JsonValueKind.String
                ? ln.GetString()
                : null;
            string? expectedSha = doc.RootElement.TryGetProperty("expectedSha256", out JsonElement sha) && sha.ValueKind == JsonValueKind.String
                ? sha.GetString()
                : null;

            AssetId? digest = !string.IsNullOrWhiteSpace(expectedSha) && AssetId.IsValidSha256LowerHex(expectedSha.Trim())
                ? new AssetId(expectedSha.Trim())
                : null;

            return (logicalName, digest);
        }
        catch (JsonException)
        {
            return (null, null);
        }
    }

    private static long EstimateCommitBytes(TaskEffects effects)
    {
        long total = 256;
        foreach (ResultEffect r in effects.Results)
        {
            total += Math.Max(64, r.PayloadUtf8Json.Length);
        }

        foreach (DomainEventEffect e in effects.DomainEvents)
        {
            total += Math.Max(64, e.PayloadUtf8Json.Length);
        }

        return total;
    }
}
