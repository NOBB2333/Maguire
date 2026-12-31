using System.Globalization;
using System.Text.Json;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Cluster.Grpc.Internal;

namespace Maguire.Cluster;

/// <summary>
/// Configuration options for <see cref="GrpcClusterClient"/>.
/// </summary>
public sealed class GrpcClusterClientOptions
{
    /// <summary>
    /// Gets or sets the gRPC coordinator endpoint base address (HTTP/2).
    /// </summary>
    public required Uri BaseAddress { get; init; }

    /// <summary>
    /// Gets or sets the optional Bearer token sent in the <c>Authorization</c> metadata header.
    /// </summary>
    public string? BearerToken { get; init; }

    /// <summary>
    /// Gets or sets the optional API key sent in the <c>x-maguire-api-key</c> metadata header.
    /// </summary>
    public string? ApiKey { get; init; }

    /// <summary>
    /// Gets or sets an optional custom <see cref="HttpMessageHandler"/> for the underlying <see cref="GrpcChannel"/>.
    /// </summary>
    public HttpMessageHandler? HttpHandler { get; init; }
}

/// <summary>
/// Result of a gRPC <c>CommitBatch</c> call carrying per-item outcomes and classified task identifier sets.
/// </summary>
/// <param name="Results">Per-item commit results in request order.</param>
/// <param name="AcceptedTaskIds">Task identifiers atomically committed.</param>
/// <param name="FencedTaskIds">Task identifiers rejected due to attempt/run/partition fencing.</param>
/// <param name="RejectedTaskIds">Task identifiers rejected for non-fencing reasons.</param>
public sealed record CommitBatchGrpcResult(
    IReadOnlyList<CommitItemResult> Results,
    IReadOnlyList<GlobalTaskId> AcceptedTaskIds,
    IReadOnlyList<GlobalTaskId> FencedTaskIds,
    IReadOnlyList<GlobalTaskId> RejectedTaskIds);

/// <summary>
/// Production gRPC client implementing <see cref="IClusterCoordinator"/> and data-plane task claim, lease renewal,
/// release, and atomic batch commit operations over <c>MaguireClusterControl</c> (<c>Q-07</c>).
/// </summary>
public sealed class GrpcClusterClient : IClusterCoordinator, IAsyncDisposable, IDisposable
{
    private static readonly JsonSerializerOptions TelemetryJsonOptions = new(JsonSerializerDefaults.Web);
    private readonly GrpcChannel _channel;
    private readonly MaguireClusterControl.MaguireClusterControlClient _client;
    private readonly string? _bearerToken;
    private readonly string? _apiKey;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="GrpcClusterClient"/> targeting <paramref name="options"/>.
    /// </summary>
    public GrpcClusterClient(GrpcClusterClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.BaseAddress);

        GrpcChannelOptions channelOptions = new();
        if (options.HttpHandler is not null)
        {
            channelOptions.HttpHandler = options.HttpHandler;
        }

        _channel = GrpcChannel.ForAddress(options.BaseAddress, channelOptions);
        _client = new MaguireClusterControl.MaguireClusterControlClient(_channel);
        _bearerToken = string.IsNullOrWhiteSpace(options.BearerToken) ? null : options.BearerToken.Trim();
        _apiKey = string.IsNullOrWhiteSpace(options.ApiKey) ? null : options.ApiKey.Trim();
    }

    /// <inheritdoc />
    public async ValueTask<WorkerState> RegisterWorkerAsync(
        WorkerIdentity worker,
        IReadOnlyList<SpiderVersionId> pluginVersions,
        CancellationToken ct = default,
        string? zone = null)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(pluginVersions);

        RegisterWorkerRequest req = new()
        {
            WorkerId = worker.WorkerId.Value,
            Incarnation = worker.Incarnation,
            Zone = string.IsNullOrWhiteSpace(zone) ? string.Empty : zone.Trim(),
        };
        foreach (SpiderVersionId version in pluginVersions)
        {
            req.PluginVersions.Add(version.ToString());
        }

        RegisterWorkerReply reply = await _client
            .RegisterWorkerAsync(req, CreateMetadata(), cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        return Enum.TryParse<WorkerState>(reply.State, ignoreCase: true, out WorkerState parsed)
            ? parsed
            : WorkerState.Active;
    }

    /// <inheritdoc />
    public async ValueTask<bool> HeartbeatAsync(
        WorkerIdentity worker,
        long telemetrySequence,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        HeartbeatReply reply = await _client
            .HeartbeatAsync(
                new HeartbeatRequest
                {
                    WorkerId = worker.WorkerId.Value,
                    Incarnation = worker.Incarnation,
                    TelemetrySequence = telemetrySequence,
                },
                CreateMetadata(),
                cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        return reply.Accepted;
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReportWorkerTelemetryAsync(
        WorkerTelemetryReport report,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(report);

        string activityJson = JsonSerializer.Serialize(report, TelemetryJsonOptions);
        ReportWorkerTelemetryReply reply = await _client
            .ReportWorkerTelemetryAsync(
                new ReportWorkerTelemetryRequest
                {
                    WorkerId = report.WorkerId.Value,
                    Incarnation = report.Incarnation,
                    TelemetrySequence = report.TelemetrySequence,
                    ActivityJson = activityJson,
                    ReportedAtUtc = report.ReportedAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
                },
                CreateMetadata(),
                cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        return reply.Accepted;
    }

    /// <inheritdoc />
    public async ValueTask<PartitionOwnership?> AcquirePartitionAsync(
        PartitionId partitionId,
        WorkerIdentity candidateOwner,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        AcquirePartitionReply reply = await _client
            .AcquirePartitionAsync(
                new AcquirePartitionRequest
                {
                    PartitionId = partitionId.Value,
                    WorkerId = candidateOwner.WorkerId.Value,
                    Incarnation = candidateOwner.Incarnation,
                    LeaseDurationMs = Math.Max(1L, (long)leaseDuration.TotalMilliseconds),
                },
                CreateMetadata(),
                cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        if (!reply.Acquired)
        {
            return null;
        }

        DateTimeOffset expiresAt = DateTimeOffset.Parse(reply.LeaseExpiresAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
        RebalancePhase phase = Enum.TryParse<RebalancePhase>(reply.Phase, ignoreCase: true, out RebalancePhase p)
            ? p
            : RebalancePhase.Active;

        return new PartitionOwnership(
            new PartitionId(reply.PartitionId),
            new WorkerId(reply.OwnerWorkerId),
            new OwnerEpoch(reply.OwnerEpoch),
            expiresAt,
            phase);
    }

    /// <inheritdoc />
    public async ValueTask<PartitionOwnership?> RenewPartitionAsync(
        PartitionId partitionId,
        WorkerIdentity currentOwner,
        OwnerEpoch expectedEpoch,
        TimeSpan leaseExtension,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        RenewPartitionReply reply = await _client
            .RenewPartitionAsync(
                new RenewPartitionRequest
                {
                    PartitionId = partitionId.Value,
                    WorkerId = currentOwner.WorkerId.Value,
                    Incarnation = currentOwner.Incarnation,
                    ExpectedEpoch = expectedEpoch.Value,
                    LeaseExtensionMs = Math.Max(1L, (long)leaseExtension.TotalMilliseconds),
                },
                CreateMetadata(),
                cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        if (!reply.Renewed)
        {
            return null;
        }

        DateTimeOffset expiresAt = DateTimeOffset.Parse(reply.LeaseExpiresAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
        return new PartitionOwnership(
            partitionId,
            currentOwner.WorkerId,
            new OwnerEpoch(reply.OwnerEpoch),
            expiresAt,
            RebalancePhase.Active);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PartitionOwnership>> GetPartitionsAsync(CancellationToken ct = default)
    {
        ListPartitionsReply reply = await _client
            .ListPartitionsAsync(new ListPartitionsRequest(), CreateMetadata(), cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        if (reply.Partitions.Count == 0)
        {
            return [];
        }

        List<PartitionOwnership> results = new(reply.Partitions.Count);
        foreach (PartitionOwnershipGrpc p in reply.Partitions)
        {
            DateTimeOffset expiresAt = DateTimeOffset.TryParse(
                p.LeaseExpiresAtUtc,
                CultureInfo.InvariantCulture,
                DateTimeStyles.RoundtripKind,
                out DateTimeOffset parsed)
                ? parsed
                : DateTimeOffset.MinValue;
            RebalancePhase phase = Enum.TryParse<RebalancePhase>(p.Phase, ignoreCase: true, out RebalancePhase parsedPhase)
                ? parsedPhase
                : RebalancePhase.Active;
            results.Add(new PartitionOwnership(
                new PartitionId(p.PartitionId),
                new WorkerId(p.OwnerWorkerId),
                new OwnerEpoch(p.OwnerEpoch),
                expiresAt,
                phase));
        }

        return results;
    }

    /// <summary>
    /// Pulls leased tasks from the coordinator over gRPC (<c>PullTasks</c>), optionally enforcing partition epoch fencing.
    /// </summary>
    public async ValueTask<IReadOnlyList<LeasedTask>> PullTasksAsync(
        TaskClaimRequest request,
        TimeSpan leaseDuration,
        WorkerId? expectedPartitionOwner = null,
        OwnerEpoch? expectedPartitionEpoch = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(request);

        PullTasksGrpcRequest grpcReq = new()
        {
            PartitionId = request.Partition.Value,
            WorkerId = expectedPartitionOwner?.Value ?? request.Worker.WorkerId.Value,
            Incarnation = request.Worker.Incarnation,
            MaxBatch = request.MaxBatch,
            LeaseDurationMs = Math.Max(1L, (long)leaseDuration.TotalMilliseconds),
            RunId = request.RunId?.ToString() ?? string.Empty,
            HasPartitionFence = expectedPartitionEpoch.HasValue,
            FencedPartitionId = expectedPartitionEpoch.HasValue ? request.Partition.Value : 0,
            FencedOwnerEpoch = expectedPartitionEpoch?.Value ?? 0,
        };

        if (request.AllowedKinds is not null)
        {
            foreach (TaskKind kind in request.AllowedKinds)
            {
                grpcReq.AllowedKinds.Add((int)kind);
            }
        }

        if (request.AvailablePluginVersions is not null)
        {
            foreach (SpiderVersionId version in request.AvailablePluginVersions)
            {
                grpcReq.AvailablePluginVersions.Add(version.ToString());
            }
        }

        PullTasksGrpcReply reply = await _client
            .PullTasksAsync(grpcReq, CreateMetadata(), cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        LeasedTask[] tasks = new LeasedTask[reply.Tasks.Count];
        for (int i = 0; i < reply.Tasks.Count; i++)
        {
            tasks[i] = FromGrpc(reply.Tasks[i]);
        }

        return tasks;
    }

    /// <summary>
    /// Renews active task leases in batch over gRPC (<c>RenewLeases</c>).
    /// </summary>
    public async ValueTask<IReadOnlyList<LeaseRenewResult>> RenewLeasesAsync(
        WorkerIdentity worker,
        IReadOnlyList<LeaseRenewItem> items,
        TimeSpan leaseExtension,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(items);

        RenewLeasesGrpcRequest req = new()
        {
            WorkerId = worker.WorkerId.Value,
            Incarnation = worker.Incarnation,
            LeaseExtensionMs = Math.Max(1L, (long)leaseExtension.TotalMilliseconds),
        };

        foreach (LeaseRenewItem item in items)
        {
            req.Leases.Add(new LeaseRenewItemGrpc
            {
                TaskId = item.TaskId.Value,
                AttemptEpoch = item.AttemptEpoch.Value,
            });
        }

        RenewLeasesGrpcReply reply = await _client
            .RenewLeasesAsync(req, CreateMetadata(), cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        LeaseRenewResult[] results = new LeaseRenewResult[reply.Results.Count];
        for (int i = 0; i < reply.Results.Count; i++)
        {
            LeaseRenewResultGrpc r = reply.Results[i];
            results[i] = new LeaseRenewResult(
                new GlobalTaskId(r.TaskId),
                new AttemptEpoch(r.AttemptEpoch),
                r.Renewed,
                string.IsNullOrEmpty(r.RejectionReason) ? null : r.RejectionReason);
        }

        return results;
    }

    /// <summary>
    /// Releases or records failure for a leased task over gRPC (<c>ReleaseTask</c>).
    /// </summary>
    public async ValueTask<bool> ReleaseOrFailAsync(
        GlobalTaskId taskId,
        AttemptEpoch epoch,
        WorkerIdentity worker,
        AttemptOutcome outcome,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(outcome);

        ReleaseTaskGrpcRequest req = new()
        {
            TaskId = taskId.Value,
            AttemptEpoch = epoch.Value,
            WorkerId = worker.WorkerId.Value,
            Incarnation = worker.Incarnation,
            OutcomeKind = (int)outcome.Kind,
            RetryDelayMs = outcome.RetryAfter.HasValue ? (long)outcome.RetryAfter.Value.TotalMilliseconds : -1L,
            ErrorCategory = outcome.ErrorCategory ?? string.Empty,
            ErrorMessage = outcome.ErrorMessage ?? string.Empty,
        };

        ReleaseTaskGrpcReply reply = await _client
            .ReleaseTaskAsync(req, CreateMetadata(), cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        return reply.Released;
    }

    /// <summary>
    /// Atomically commits a batch of task outcomes and derived effects over gRPC (<c>CommitBatch</c>),
    /// optionally forwarding cross-shard outgoing task transfers alongside a valid partition fence.
    /// </summary>
    public async ValueTask<CommitBatchGrpcResult> CommitBatchAsync(
        WorkerIdentity worker,
        IReadOnlyList<CommitBatchItem> items,
        PartitionId? fencedPartitionId = null,
        OwnerEpoch? fencedOwnerEpoch = null,
        CancellationToken ct = default,
        IReadOnlyList<ShardTransferRecord>? outgoingTransfers = null)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(items);

        CommitBatchGrpcRequest req = new()
        {
            WorkerId = worker.WorkerId.Value,
            Incarnation = worker.Incarnation,
            HasPartitionFence = fencedPartitionId.HasValue && fencedOwnerEpoch.HasValue,
            FencedPartitionId = fencedPartitionId?.Value ?? 0,
            FencedOwnerEpoch = fencedOwnerEpoch?.Value ?? 0,
        };

        foreach (CommitBatchItem item in items)
        {
            req.Items.Add(ToGrpc(item));
        }

        if (outgoingTransfers is { Count: > 0 })
        {
            foreach (ShardTransferRecord transfer in outgoingTransfers)
            {
                req.OutgoingTransfers.Add(ToGrpc(transfer));
            }
        }

        CommitBatchGrpcReply reply = await _client
            .CommitBatchAsync(req, CreateMetadata(), cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);

        CommitItemResult[] results = new CommitItemResult[reply.Results.Count];
        for (int i = 0; i < reply.Results.Count; i++)
        {
            CommitItemResultGrpc r = reply.Results[i];
            results[i] = new CommitItemResult(
                new GlobalTaskId(r.TaskId),
                new AttemptEpoch(r.AttemptEpoch),
                r.Committed,
                string.IsNullOrEmpty(r.RejectionReason) ? null : r.RejectionReason);
        }

        return new CommitBatchGrpcResult(
            results,
            reply.AcceptedTaskIds.Select(static id => new GlobalTaskId(id)).ToArray(),
            reply.FencedTaskIds.Select(static id => new GlobalTaskId(id)).ToArray(),
            reply.RejectedTaskIds.Select(static id => new GlobalTaskId(id)).ToArray());
    }

    private Metadata? CreateMetadata()
    {
        if (_bearerToken is null && _apiKey is null)
        {
            return null;
        }

        Metadata metadata = new();
        if (_bearerToken is not null)
        {
            metadata.Add("authorization", $"Bearer {_bearerToken}");
        }

        if (_apiKey is not null)
        {
            metadata.Add("x-maguire-api-key", _apiKey);
        }

        return metadata;
    }

    private static LeasedTask FromGrpc(LeasedTaskGrpc grpc)
    {
        DateTimeOffset expires = DateTimeOffset.Parse(grpc.LeaseExpiresAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
        return new LeasedTask(
            new GlobalTaskId(grpc.TaskId),
            new AttemptEpoch(grpc.AttemptEpoch),
            FromGrpc(grpc.Spec),
            expires,
            grpc.RunId > 0 ? new RunId(grpc.RunId) : null,
            grpc.RunGeneration > 0 ? new RunGeneration(grpc.RunGeneration) : null);
    }

    private static TaskSpec FromGrpc(TaskSpecGrpc grpc)
    {
        if (!ClusterRequestSpecJsonCodec.TryParseSpiderVersion(grpc.Version, out SpiderVersionId? version) || version is null)
        {
            throw new InvalidDataException($"Invalid SpiderVersionId '{grpc.Version}' received from gRPC.");
        }

        StoredObjectRef? largeInputRef = null;
        if (grpc.LargeInputRef is not null && !string.IsNullOrWhiteSpace(grpc.LargeInputRef.StoreId))
        {
            largeInputRef = new StoredObjectRef(
                grpc.LargeInputRef.StoreId,
                grpc.LargeInputRef.Bucket,
                grpc.LargeInputRef.Key,
                string.IsNullOrWhiteSpace(grpc.LargeInputRef.Digest) ? null : new AssetId(grpc.LargeInputRef.Digest),
                grpc.LargeInputRef.LengthBytes,
                string.IsNullOrWhiteSpace(grpc.LargeInputRef.ContentType) ? null : grpc.LargeInputRef.ContentType,
                string.IsNullOrWhiteSpace(grpc.LargeInputRef.VersionId) ? null : grpc.LargeInputRef.VersionId);
        }

        RequestSpec? declarativeRequest = string.IsNullOrWhiteSpace(grpc.DeclarativeRequestJson)
            ? null
            : ClusterRequestSpecJsonCodec.Deserialize(grpc.DeclarativeRequestJson);

        DedupPolicy dedup = grpc.DedupPolicy is null
            ? DedupPolicy.Default
            : new DedupPolicy(
                (DedupScopeKind)grpc.DedupPolicy.ScopeKind,
                grpc.DedupPolicy.Enabled,
                string.IsNullOrWhiteSpace(grpc.DedupPolicy.CustomScopeId) ? null : grpc.DedupPolicy.CustomScopeId,
                grpc.DedupPolicy.RefreshIntervalMs >= 0 ? TimeSpan.FromMilliseconds(grpc.DedupPolicy.RefreshIntervalMs) : null);

        RetryPolicy retry = grpc.RetryPolicy is null
            ? new RetryPolicy(Math.Max(1, grpc.MaxAttempts), TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(30))
            : new RetryPolicy(
                grpc.RetryPolicy.MaxAttempts,
                TimeSpan.FromMilliseconds(grpc.RetryPolicy.InitialDelayMs),
                TimeSpan.FromMilliseconds(grpc.RetryPolicy.MaxDelayMs),
                grpc.RetryPolicy.BackoffMultiplier,
                grpc.RetryPolicy.RespectRetryAfter,
                grpc.RetryPolicy.MaxTotalDurationMs >= 0 ? TimeSpan.FromMilliseconds(grpc.RetryPolicy.MaxTotalDurationMs) : null);

        DateTimeOffset? dueAt = string.IsNullOrWhiteSpace(grpc.DueAtUtc)
            ? null
            : DateTimeOffset.Parse(grpc.DueAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
        DateTimeOffset? deadline = string.IsNullOrWhiteSpace(grpc.DeadlineUtc)
            ? null
            : DateTimeOffset.Parse(grpc.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

        return new TaskSpec(
            (TaskKind)grpc.Kind,
            new SpiderId(grpc.SpiderId),
            version,
            grpc.TargetName,
            grpc.InputTypeName,
            grpc.InputBytes.ToByteArray(),
            largeInputRef,
            declarativeRequest,
            string.IsNullOrWhiteSpace(grpc.BusinessKey) ? null : grpc.BusinessKey,
            new TenantId(grpc.TenantId),
            new SolutionId(grpc.SolutionId),
            grpc.SourceId,
            grpc.AuthorizationScope,
            string.IsNullOrWhiteSpace(grpc.SessionAffinityKey) ? null : grpc.SessionAffinityKey,
            grpc.Priority,
            dueAt,
            deadline,
            dedup,
            retry,
            grpc.ParentTaskId > 0 ? new GlobalTaskId(grpc.ParentTaskId) : null);
    }

    private static TaskSpecGrpc ToGrpc(TaskSpec spec)
    {
        TaskSpecGrpc grpc = new()
        {
            Kind = (int)spec.Kind,
            SpiderId = spec.SpiderId.Value,
            Version = spec.SpiderVersion.ToString(),
            TargetName = spec.TargetName,
            InputTypeName = spec.SchemaId,
            InputBytes = ByteString.CopyFrom(spec.InputUtf8Json.Span),
            DeclarativeRequestJson = spec.DeclarativeRequest is null ? string.Empty : ClusterRequestSpecJsonCodec.Serialize(spec.DeclarativeRequest),
            BusinessKey = spec.BusinessKey ?? string.Empty,
            TenantId = spec.TenantId.Value,
            SolutionId = spec.SolutionId.Value,
            SourceId = spec.SourceId,
            AuthorizationScope = spec.AuthorizationScope,
            SessionAffinityKey = spec.SessionAffinityKey ?? string.Empty,
            Priority = spec.Priority,
            MaxAttempts = spec.RetryPolicy.MaxAttempts,
            PartitionId = 0,
            ParentTaskId = spec.ParentTaskId?.Value ?? 0,
            Depth = 0,
            DueAtUtc = spec.DueAtUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture) ?? string.Empty,
            DeadlineUtc = spec.DeadlineUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture) ?? string.Empty,
            DedupPolicy = new DedupPolicyGrpc
            {
                ScopeKind = (int)spec.DedupPolicy.ScopeKind,
                Enabled = spec.DedupPolicy.Enabled,
                CustomScopeId = spec.DedupPolicy.CustomScopeId ?? string.Empty,
                RefreshIntervalMs = spec.DedupPolicy.RefreshInterval.HasValue ? (long)spec.DedupPolicy.RefreshInterval.Value.TotalMilliseconds : -1L,
            },
            RetryPolicy = new RetryPolicyGrpc
            {
                MaxAttempts = spec.RetryPolicy.MaxAttempts,
                InitialDelayMs = (long)spec.RetryPolicy.InitialDelay.TotalMilliseconds,
                MaxDelayMs = (long)spec.RetryPolicy.MaxDelay.TotalMilliseconds,
                BackoffMultiplier = spec.RetryPolicy.BackoffMultiplier,
                RespectRetryAfter = spec.RetryPolicy.RespectRetryAfter,
                MaxTotalDurationMs = spec.RetryPolicy.MaxTotalDuration.HasValue ? (long)spec.RetryPolicy.MaxTotalDuration.Value.TotalMilliseconds : -1L,
            },
        };

        if (spec.LargeInputRef is not null)
        {
            grpc.LargeInputRef = new StoredObjectRefGrpc
            {
                StoreId = spec.LargeInputRef.StoreId,
                Bucket = spec.LargeInputRef.Bucket,
                Key = spec.LargeInputRef.Key,
                Digest = spec.LargeInputRef.Digest?.Value ?? string.Empty,
                LengthBytes = spec.LargeInputRef.LengthBytes,
                ContentType = spec.LargeInputRef.ContentType ?? string.Empty,
                VersionId = spec.LargeInputRef.VersionId ?? string.Empty,
            };
        }

        return grpc;
    }

    /// <summary>
    /// Persists captured HTTP/HTTPS exchange records to the Coordinator/API authoritative store over gRPC (Schema V13).
    /// </summary>
    public async ValueTask WriteHttpExchangesAsync(
        WorkerIdentity worker,
        IReadOnlyList<HttpExchangeRecord> exchanges,
        CancellationToken ct = default)
    {
        if (exchanges is null || exchanges.Count == 0)
        {
            return;
        }

        WriteHttpExchangesGrpcRequest req = new()
        {
            WorkerId = worker.WorkerId.Value,
            Incarnation = worker.Incarnation,
        };

        foreach (HttpExchangeRecord ex in exchanges)
        {
            HttpExchangeGrpc g = new()
            {
                ExchangeId = ex.ExchangeId,
                TenantId = ex.TenantId,
                RunId = ex.RunId,
                TaskId = ex.TaskId,
                AttemptEpoch = ex.AttemptEpoch,
                HopIndex = ex.HopIndex,
                WorkerId = ex.WorkerId,
                WorkerIncarnation = ex.WorkerIncarnation,
                WorkerHost = ex.WorkerHost,
                WorkerIp = ex.WorkerIp ?? string.Empty,
                PartitionId = ex.PartitionId,
                Scheme = ex.Scheme,
                Method = ex.Method,
                Url = ex.Url,
                OriginHost = ex.OriginHost,
                FinalUrl = ex.FinalUrl ?? string.Empty,
                RemoteIp = ex.RemoteIp ?? string.Empty,
                ProtocolVersion = ex.ProtocolVersion ?? string.Empty,
                RequestHeadersJson = ex.RequestHeadersJson,
                RequestContentType = ex.RequestContentType ?? string.Empty,
                RequestBytes = ex.RequestBytes,
                RequestBody = ex.RequestBody ?? string.Empty,
                HasRequestBody = ex.RequestBody is not null,
                RequestBodyTruncated = ex.RequestBodyTruncated,
                ResponseHeadersJson = ex.ResponseHeadersJson ?? string.Empty,
                HasResponseHeaders = ex.ResponseHeadersJson is not null,
                ResponseContentType = ex.ResponseContentType ?? string.Empty,
                ResponseBytes = ex.ResponseBytes,
                ResponseBody = ex.ResponseBody ?? string.Empty,
                HasResponseBody = ex.ResponseBody is not null,
                ResponseBodyTruncated = ex.ResponseBodyTruncated,
                StartedAtUtc = ex.StartedAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
                CompletedAtUtc = ex.CompletedAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
                DurationMs = ex.DurationMs,
                ErrorCategory = ex.ErrorCategory ?? string.Empty,
                ErrorMessage = ex.ErrorMessage ?? string.Empty,
                ExpiresAtUtc = ex.ExpiresAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            };
            if (ex.StatusCode.HasValue)
            {
                g.StatusCode = ex.StatusCode.Value;
            }

            if (ex.AdmissionWaitMs.HasValue)
            {
                g.AdmissionWaitMs = ex.AdmissionWaitMs.Value;
            }

            if (ex.ConnectHeadersMs.HasValue)
            {
                g.ConnectHeadersMs = ex.ConnectHeadersMs.Value;
            }

            if (ex.BodyReadMs.HasValue)
            {
                g.BodyReadMs = ex.BodyReadMs.Value;
            }

            req.Exchanges.Add(g);
        }

        await _client.WriteHttpExchangesAsync(req, CreateMetadata(), cancellationToken: ct)
            .ResponseAsync
            .ConfigureAwait(false);
    }

    private static CommitBatchItemGrpc ToGrpc(CommitBatchItem item)
    {
        CommitBatchItemGrpc grpc = new()
        {
            RunId = 0,
            RunGeneration = item.ExpectedRunGeneration.Value,
            TaskId = item.TaskId.Value,
            AttemptEpoch = item.AttemptEpoch.Value,
            OutcomeKind = (int)item.Outcome.Kind,
            RetryDelayMs = item.Outcome.RetryAfter.HasValue ? (long)item.Outcome.RetryAfter.Value.TotalMilliseconds : -1L,
            ErrorCategory = item.Outcome.ErrorCategory ?? string.Empty,
            ErrorMessage = item.Outcome.ErrorMessage ?? string.Empty,
            CompletedAtUtc = item.Outcome.CompletedAtUtc == default
                ? string.Empty
                : item.Outcome.CompletedAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
        };

        if (item.Outcome.PhaseTimings is { } pt)
        {
            if (pt.QueueWaitMs.HasValue)
            {
                grpc.QueueWaitMs = pt.QueueWaitMs.Value;
            }

            if (pt.QuotaWaitMs.HasValue)
            {
                grpc.QuotaWaitMs = pt.QuotaWaitMs.Value;
            }

            if (pt.HttpMs.HasValue)
            {
                grpc.HttpMs = pt.HttpMs.Value;
            }

            if (pt.PlaywrightMs.HasValue)
            {
                grpc.PlaywrightMs = pt.PlaywrightMs.Value;
            }

            if (pt.DownloadMs.HasValue)
            {
                grpc.DownloadMs = pt.DownloadMs.Value;
            }

            if (pt.ParseMs.HasValue)
            {
                grpc.ParseMs = pt.ParseMs.Value;
            }

            if (pt.CommitMs.HasValue)
            {
                grpc.CommitMs = pt.CommitMs.Value;
            }

            if (pt.HttpStatusCode.HasValue)
            {
                grpc.HttpStatusCode = pt.HttpStatusCode.Value;
            }

            if (pt.ResponseBytes.HasValue)
            {
                grpc.ResponseBytes = pt.ResponseBytes.Value;
            }

            if (pt.PrimaryExchangeId.HasValue)
            {
                grpc.PrimaryExchangeId = pt.PrimaryExchangeId.Value;
            }
        }

        foreach (ResultEffect result in item.Outcome.Effects.Results)
        {
            grpc.Results.Add(new ResultEffectGrpc
            {
                SchemaId = result.SchemaId,
                PayloadUtf8Json = ByteString.CopyFrom(result.PayloadUtf8Json.Span),
                BusinessKey = result.BusinessKey ?? string.Empty,
                IdempotencyKey = result.IdempotencyKey ?? string.Empty,
            });
        }

        foreach (ChildTaskEffect child in item.Outcome.Effects.ChildTasks)
        {
            ChildTaskEffectGrpc childGrpc = new()
            {
                Task = ToGrpc(child.Task),
            };
            if (child.ExplicitDedupKey is { } key)
            {
                ulong hi = (ulong)(key.Fingerprint >> 64);
                ulong lo = unchecked((ulong)key.Fingerprint);
                childGrpc.ExplicitDedupKey = new ExplicitDedupKeyGrpc
                {
                    TenantId = key.Scope.TenantId.Value,
                    ScopeKind = (int)key.Scope.Kind,
                    ScopeId = key.Scope.ScopeId,
                    SourceId = key.Scope.SourceId,
                    AuthorizationScope = key.Scope.AuthorizationScope,
                    TaskKind = key.Scope.TaskKind,
                    CanonicalKeyBytes = ByteString.CopyFrom(key.CanonicalKeyBytes.Span),
                    FingerprintHigh = hi,
                    FingerprintLow = lo,
                };
            }

            grpc.ChildTasks.Add(childGrpc);
        }

        foreach (StagedAssetCommitRecord asset in item.Outcome.Effects.StagedAssets)
        {
            grpc.AssetRefs.Add(new StagedAssetCommitGrpc
            {
                ObjectId = asset.ObjectId,
                TenantId = asset.TenantId.Value,
                StoreId = asset.StoreId,
                StorageKey = asset.StorageKey,
                ContentSha256 = asset.ContentSha256,
                SizeBytes = asset.SizeBytes,
                ContentType = asset.ContentType,
                FileName = asset.FileName ?? string.Empty,
                BusinessKey = asset.BusinessKey ?? string.Empty,
                IdempotencyKey = asset.IdempotencyKey,
                Bucket = asset.Bucket,
                SourceUri = asset.SourceUri ?? string.Empty,
                AuthorizationScope = asset.AuthorizationScope ?? string.Empty,
                Etag = asset.ETag ?? string.Empty,
                ReusedFromNotModified = asset.ReusedFromNotModified,
            });
        }

        foreach (DomainEventEffect ev in item.Outcome.Effects.DomainEvents)
        {
            grpc.OutboxEvents.Add(new DomainEventEffectGrpc
            {
                EventId = ev.EventId.Value,
                EventType = ev.EventType,
                PayloadUtf8Json = ByteString.CopyFrom(ev.PayloadUtf8Json.Span),
                OccurredAtUtc = ev.OccurredAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            });
        }

        foreach (CheckpointEffect cp in item.Outcome.Effects.Checkpoints)
        {
            grpc.Checkpoints.Add(new CheckpointEffectGrpc
            {
                CursorName = cp.CursorName,
                CursorStateUtf8Json = ByteString.CopyFrom(cp.CursorStateUtf8Json.Span),
                SequenceNumber = cp.SequenceNumber,
            });
        }

        return grpc;
    }

    private static ShardTransferGrpc ToGrpc(ShardTransferRecord transfer)
    {
        ulong hi = (ulong)(transfer.DedupKey.Fingerprint >> 64);
        ulong lo = unchecked((ulong)transfer.DedupKey.Fingerprint);
        return new ShardTransferGrpc
        {
            TransferId = transfer.TransferId,
            RunId = transfer.RunId.Value,
            SourceTaskId = transfer.SourceTaskId.Value,
            SourceShardId = transfer.SourceShardId,
            TargetShardId = transfer.TargetShardId,
            TargetPartitionId = transfer.TargetPartitionId.Value,
            Task = ToGrpc(transfer.Task),
            DedupKey = new ExplicitDedupKeyGrpc
            {
                TenantId = transfer.DedupKey.Scope.TenantId.Value,
                ScopeKind = (int)transfer.DedupKey.Scope.Kind,
                ScopeId = transfer.DedupKey.Scope.ScopeId,
                SourceId = transfer.DedupKey.Scope.SourceId,
                AuthorizationScope = transfer.DedupKey.Scope.AuthorizationScope,
                TaskKind = transfer.DedupKey.Scope.TaskKind,
                CanonicalKeyBytes = ByteString.CopyFrom(transfer.DedupKey.CanonicalKeyBytes.Span),
                FingerprintHigh = hi,
                FingerprintLow = lo,
            },
            Status = (int)transfer.Status,
            CreatedAtUtc = transfer.CreatedAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            AcknowledgedAtUtc = transfer.AcknowledgedAtUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture) ?? string.Empty,
        };
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _channel.Dispose();
        }
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}

/// <summary>
/// Worker-facing <see cref="IFrontierStore"/> and <see cref="IPartitionFencedFrontierStore"/> adapter forwarding
/// task claim, lease renewal, release, and batch commit operations over <see cref="GrpcClusterClient"/> (<c>Q-07</c>).
/// </summary>
public sealed class GrpcRemoteFrontierDataPlane : IFrontierStore, IPartitionFencedFrontierStore
{
    private readonly GrpcClusterClient _client;
    private readonly WorkerIdentity _workerIdentity;

    /// <summary>
    /// Initializes a new <see cref="GrpcRemoteFrontierDataPlane"/>.
    /// </summary>
    public GrpcRemoteFrontierDataPlane(GrpcClusterClient client, WorkerIdentity workerIdentity)
    {
        ArgumentNullException.ThrowIfNull(client);
        _client = client;
        _workerIdentity = workerIdentity;
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<LeasedTask>> ClaimAsync(
        TaskClaimRequest request,
        TimeSpan leaseDuration,
        CancellationToken ct = default) =>
        _client.PullTasksAsync(request, leaseDuration, ct: ct);

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<LeasedTask>> ClaimFencedAsync(
        TaskClaimRequest request,
        WorkerId expectedOwner,
        OwnerEpoch expectedOwnerEpoch,
        TimeSpan leaseDuration,
        CancellationToken ct = default) =>
        _client.PullTasksAsync(request, leaseDuration, expectedOwner, expectedOwnerEpoch, ct);

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<LeaseRenewResult>> RenewLeasesAsync(
        WorkerIdentity worker,
        IReadOnlyList<LeaseRenewItem> items,
        TimeSpan leaseExtension,
        CancellationToken ct = default) =>
        _client.RenewLeasesAsync(worker, items, leaseExtension, ct);

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(
        IReadOnlyList<CommitBatchItem> items,
        CancellationToken ct = default)
    {
        CommitBatchGrpcResult res = await _client.CommitBatchAsync(_workerIdentity, items, ct: ct).ConfigureAwait(false);
        return res.Results;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchFencedAsync(
        PartitionId partitionId,
        WorkerId expectedOwner,
        OwnerEpoch expectedOwnerEpoch,
        IReadOnlyList<CommitBatchItem> items,
        IReadOnlyList<ShardTransferRecord>? outgoingTransfers = null,
        CancellationToken ct = default)
    {
        WorkerIdentity effectiveWorker = expectedOwner == _workerIdentity.WorkerId
            ? _workerIdentity
            : new WorkerIdentity(expectedOwner, _workerIdentity.Incarnation);
        CommitBatchGrpcResult res = await _client
            .CommitBatchAsync(effectiveWorker, items, partitionId, expectedOwnerEpoch, ct, outgoingTransfers)
            .ConfigureAwait(false);
        return res.Results;
    }

    /// <inheritdoc />
    public ValueTask<bool> ReleaseOrFailAsync(
        GlobalTaskId taskId,
        AttemptEpoch epoch,
        AttemptOutcome outcome,
        CancellationToken ct = default) =>
        _client.ReleaseOrFailAsync(taskId, epoch, _workerIdentity, outcome, ct);

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<TaskSubmissionReceipt>> SubmitAsync(
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        CancellationToken ct = default) =>
        throw new NotSupportedException("Task submission is a control-plane operation; use the Open Control API or local frontier store.");

    /// <inheritdoc />
    public ValueTask<int> RecoverExpiredLeasesAsync(
        DateTimeOffset utcNow,
        int maxBatch,
        CancellationToken ct = default) =>
        throw new NotSupportedException("Expired lease recovery runs on the Coordinator.");

    /// <inheritdoc />
    public ValueTask<TaskQueryRecord?> QueryTaskAsync(
        GlobalTaskId taskId,
        CancellationToken ct = default) =>
        throw new NotSupportedException("Task inspection is a control-plane operation; use the Open Control API.");

    /// <inheritdoc />
    public ValueTask<RunProgressSnapshot?> GetRunProgressAsync(
        RunId runId,
        CancellationToken ct = default) =>
        throw new NotSupportedException("Run progress inspection is a control-plane operation; use the Open Control API.");
}

/// <summary>
/// Remote worker <see cref="IHttpExchangeStore"/> forwarding captured HTTP/HTTPS exchanges to the
/// Coordinator/API authoritative store over gRPC before task commit (Schema V13).
/// </summary>
public sealed class GrpcRemoteHttpExchangeStore : IHttpExchangeStore
{
    private readonly GrpcClusterClient _client;
    private readonly WorkerIdentity _workerIdentity;

    /// <summary>
    /// Initializes a new <see cref="GrpcRemoteHttpExchangeStore"/>.
    /// </summary>
    public GrpcRemoteHttpExchangeStore(GrpcClusterClient client, WorkerIdentity workerIdentity)
    {
        ArgumentNullException.ThrowIfNull(client);
        _client = client;
        _workerIdentity = workerIdentity;
    }

    /// <inheritdoc />
    public ValueTask WriteBatchAsync(IReadOnlyList<HttpExchangeRecord> exchanges, CancellationToken ct = default) =>
        _client.WriteHttpExchangesAsync(_workerIdentity, exchanges, ct);

    /// <inheritdoc />
    public ValueTask<HttpExchangePage> QueryRunExchangesAsync(HttpExchangeQuery query, CancellationToken ct = default) =>
        throw new NotSupportedException("HTTP exchange queries run on the API/Coordinator.");

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<HttpExchangeRecord>> QueryTaskExchangesAsync(long taskId, IReadOnlyList<string>? allowedTenantIds = null, CancellationToken ct = default) =>
        throw new NotSupportedException("HTTP exchange queries run on the API/Coordinator.");

    /// <inheritdoc />
    public ValueTask<HttpExchangeRecord?> GetExchangeAsync(long exchangeId, IReadOnlyList<string>? allowedTenantIds = null, CancellationToken ct = default) =>
        throw new NotSupportedException("HTTP exchange queries run on the API/Coordinator.");

    /// <inheritdoc />
    public ValueTask<long> PurgeExpiredAsync(DateTimeOffset? olderThanUtc = null, CancellationToken ct = default) =>
        throw new NotSupportedException("HTTP exchange retention purge runs on the API/Coordinator.");
}
