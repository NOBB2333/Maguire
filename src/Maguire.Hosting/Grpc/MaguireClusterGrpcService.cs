using System.Globalization;
using System.Text;
using System.Text.Json;
using Google.Protobuf;
using Grpc.Core;
using Maguire.Abstractions;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Hosting.Api;
using Maguire.Hosting.Server;

namespace Maguire.Hosting.Grpc;

/// <summary>
/// gRPC <c>MaguireClusterControl</c> endpoint implementing worker registration, heartbeats,
/// partition lease acquisition/renewal, capability discovery, run event streaming, and
/// cluster data-plane task claim/renew/release/commit RPCs
/// (<c>TECHNICAL-SPEC.md</c> §12.4, §13.1, <c>ADR-0006</c>, <c>ADR-0015</c>, <c>Q-07</c>).
/// </summary>
internal sealed class MaguireClusterGrpcService : MaguireClusterControl.MaguireClusterControlBase
{
    private static readonly JsonSerializerOptions TelemetryJsonOptions = new(JsonSerializerDefaults.Web);
    private readonly IClusterCoordinator _coordinator;
    private readonly IOpenControlStore _openControlStore;
    private readonly IRunStore _runStore;
    private readonly MaguireApiSecurityOptions _securityOptions;
    private readonly IFrontierStore? _frontierStore;
    private readonly RunCompletionNotifier? _notifier;
    private readonly IHttpExchangeStore? _httpExchangeStore;

    public MaguireClusterGrpcService(
        IClusterCoordinator coordinator,
        IOpenControlStore openControlStore,
        IRunStore runStore,
        MaguireApiSecurityOptions securityOptions,
        IFrontierStore? frontierStore = null,
        RunCompletionNotifier? notifier = null,
        IHttpExchangeStore? httpExchangeStore = null)
    {
        _coordinator = coordinator;
        _openControlStore = openControlStore;
        _runStore = runStore;
        _securityOptions = securityOptions;
        _frontierStore = frontierStore;
        _notifier = notifier;
        _httpExchangeStore = httpExchangeStore;
    }

    public override async Task<RegisterWorkerReply> RegisterWorker(
        RegisterWorkerRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "worker_id and positive incarnation are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());

        List<SpiderVersionId> versions = [];
        foreach (string raw in request.PluginVersions)
        {
            if (TryParsePluginVersion(raw, out SpiderVersionId? parsed) && parsed is not null)
            {
                versions.Add(parsed);
            }
        }

        string? zone = string.IsNullOrWhiteSpace(request.Zone) ? null : request.Zone.Trim();
        WorkerState state = await _coordinator.RegisterWorkerAsync(
            new WorkerIdentity(new WorkerId(request.WorkerId.Trim()), request.Incarnation),
            versions,
            context.CancellationToken,
            zone).ConfigureAwait(false);

        return new RegisterWorkerReply
        {
            State = state.ToString(),
            ConfigRevision = 1,
        };
    }

    public override async Task<HeartbeatReply> Heartbeat(
        HeartbeatRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "worker_id and positive incarnation are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());

        bool accepted = await _coordinator.HeartbeatAsync(
            new WorkerIdentity(new WorkerId(request.WorkerId.Trim()), request.Incarnation),
            request.TelemetrySequence,
            context.CancellationToken).ConfigureAwait(false);

        return new HeartbeatReply { Accepted = accepted };
    }

    public override async Task<ReportWorkerTelemetryReply> ReportWorkerTelemetry(
        ReportWorkerTelemetryRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0 || request.TelemetrySequence <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "worker_id, positive incarnation, and positive telemetry_sequence are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());

        if (string.IsNullOrWhiteSpace(request.ActivityJson) || request.ActivityJson.Length > 1024 * 1024)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "activity_json must be non-empty and <= 1 MiB."));
        }

        WorkerTelemetryReport? report;
        try
        {
            report = JsonSerializer.Deserialize<WorkerTelemetryReport>(request.ActivityJson, TelemetryJsonOptions);
        }
        catch (JsonException)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Malformed activity_json payload."));
        }

        if (report is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "activity_json deserialized to null."));
        }

        // Authoritative identity/sequence taken strictly from validated envelope fields to prevent spoofing.
        WorkerTelemetryReport normalized = report with
        {
            WorkerId = new WorkerId(request.WorkerId.Trim()),
            Incarnation = request.Incarnation,
            TelemetrySequence = request.TelemetrySequence,
        };

        bool accepted = await _coordinator
            .ReportWorkerTelemetryAsync(normalized, context.CancellationToken)
            .ConfigureAwait(false);

        return new ReportWorkerTelemetryReply { Accepted = accepted };
    }

    public override async Task<AcquirePartitionReply> AcquirePartition(
        AcquirePartitionRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0 || request.PartitionId < 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Valid worker_id, positive incarnation, and non-negative partition_id are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());

        TimeSpan lease = request.LeaseDurationMs > 0
            ? TimeSpan.FromMilliseconds(request.LeaseDurationMs)
            : TimeSpan.FromSeconds(30);

        PartitionOwnership? owned = await _coordinator.AcquirePartitionAsync(
            new PartitionId(request.PartitionId),
            new WorkerIdentity(new WorkerId(request.WorkerId.Trim()), request.Incarnation),
            lease,
            context.CancellationToken).ConfigureAwait(false);

        if (owned is null)
        {
            return new AcquirePartitionReply
            {
                Acquired = false,
                PartitionId = request.PartitionId,
            };
        }

        return new AcquirePartitionReply
        {
            Acquired = true,
            PartitionId = owned.PartitionId.Value,
            OwnerWorkerId = owned.OwnerWorkerId.Value,
            OwnerEpoch = owned.OwnerEpoch.Value,
            LeaseExpiresAtUtc = owned.LeaseExpiresAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            Phase = owned.Phase.ToString(),
        };
    }

    public override async Task<RenewPartitionReply> RenewPartition(
        RenewPartitionRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0 || request.ExpectedEpoch <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Valid worker_id, incarnation, and expected_epoch are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());

        TimeSpan ext = request.LeaseExtensionMs > 0
            ? TimeSpan.FromMilliseconds(request.LeaseExtensionMs)
            : TimeSpan.FromSeconds(30);

        PartitionOwnership? renewed = await _coordinator.RenewPartitionAsync(
            new PartitionId(request.PartitionId),
            new WorkerIdentity(new WorkerId(request.WorkerId.Trim()), request.Incarnation),
            new OwnerEpoch(request.ExpectedEpoch),
            ext,
            context.CancellationToken).ConfigureAwait(false);

        if (renewed is null)
        {
            return new RenewPartitionReply { Renewed = false };
        }

        return new RenewPartitionReply
        {
            Renewed = true,
            OwnerEpoch = renewed.OwnerEpoch.Value,
            LeaseExpiresAtUtc = renewed.LeaseExpiresAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
        };
    }

    public override async Task<ListPartitionsReply> ListPartitions(
        ListPartitionsRequest request,
        ServerCallContext context)
    {
        AuthenticateCaller(context, requireClusterWrite: false);

        IReadOnlyList<PartitionOwnership> partitions = await _coordinator
            .GetPartitionsAsync(context.CancellationToken)
            .ConfigureAwait(false);

        ListPartitionsReply reply = new();
        foreach (PartitionOwnership p in partitions)
        {
            reply.Partitions.Add(new PartitionOwnershipGrpc
            {
                PartitionId = p.PartitionId.Value,
                OwnerWorkerId = p.OwnerWorkerId.Value,
                OwnerEpoch = p.OwnerEpoch.Value,
                LeaseExpiresAtUtc = p.LeaseExpiresAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
                Phase = p.Phase.ToString(),
            });
        }

        return reply;
    }

    public override Task<GetCapabilitiesReply> GetCapabilities(
        GetCapabilitiesRequest request,
        ServerCallContext context)
    {
        AuthenticateCaller(context, requireClusterWrite: false);

        GetCapabilitiesReply reply = new()
        {
            ProductName = MaguireFrameworkVersion.ProductName,
            TargetFramework = MaguireFrameworkVersion.TargetFramework,
            ProtocolVersion = "v1",
        };
        reply.Capabilities.Add("rest-v1");
        reply.Capabilities.Add("sse-last-event-id");
        reply.Capabilities.Add("grpc-cluster-v1");
        reply.Capabilities.Add("grpc-dataplane-v1");
        reply.Capabilities.Add("prometheus-metrics");
        reply.Capabilities.Add("collectible-alc-plugins");
        reply.Capabilities.Add("http-trace");
        reply.Capabilities.Add("datasets");
        return Task.FromResult(reply);
    }

    public override async Task WatchRun(
        WatchRunRequest request,
        IServerStreamWriter<WatchRunEvent> responseStream,
        ServerCallContext context)
    {
        CallerPrincipal caller = AuthenticateCaller(context, requireClusterWrite: false);

        if (!RunId.TryParse(request.RunId, CultureInfo.InvariantCulture, out RunId runId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid decimal run_id."));
        }

        RunRecord? run = await _runStore.GetRunAsync(runId, context.CancellationToken).ConfigureAwait(false);
        if (run is null)
        {
            throw new RpcException(new Status(StatusCode.NotFound, $"Run '{request.RunId}' was not found."));
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Access to another tenant's run stream is forbidden."));
        }

        if (!caller.IsOperatorAdmin &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Caller lacks runs:read permission for WatchRun."));
        }

        long cursor = Math.Max(0L, request.AfterEventSeq);
        int idleDelayMs = 100;
        while (!context.CancellationToken.IsCancellationRequested)
        {
            IReadOnlyList<RunEventRecord> events = await _openControlStore
                .QueryRunEventsAsync(runId, cursor, 100, context.CancellationToken)
                .ConfigureAwait(false);

            if (events.Count > 0)
            {
                foreach (RunEventRecord ev in events)
                {
                    cursor = ev.EventSeq;
                    await responseStream.WriteAsync(new WatchRunEvent
                    {
                        EventSeq = ev.EventSeq,
                        RunId = ev.RunId.ToString(),
                        EventType = ev.EventType,
                        PayloadJson = Encoding.UTF8.GetString(ev.PayloadUtf8Json.Span),
                        OccurredAtUtc = ev.OccurredAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
                    }, context.CancellationToken).ConfigureAwait(false);
                }

                idleDelayMs = 100;
                continue;
            }

            RunRecord? latestRun = await _runStore.GetRunAsync(runId, context.CancellationToken).ConfigureAwait(false);
            if (latestRun is null || RunStateMachine.IsTerminal(latestRun.State))
            {
                IReadOnlyList<RunEventRecord> trailing = await _openControlStore
                    .QueryRunEventsAsync(runId, cursor, 100, context.CancellationToken)
                    .ConfigureAwait(false);

                if (trailing.Count > 0)
                {
                    foreach (RunEventRecord ev in trailing)
                    {
                        cursor = ev.EventSeq;
                        await responseStream.WriteAsync(new WatchRunEvent
                        {
                            EventSeq = ev.EventSeq,
                            RunId = ev.RunId.ToString(),
                            EventType = ev.EventType,
                            PayloadJson = Encoding.UTF8.GetString(ev.PayloadUtf8Json.Span),
                            OccurredAtUtc = ev.OccurredAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
                        }, context.CancellationToken).ConfigureAwait(false);
                    }

                    idleDelayMs = 100;
                    continue;
                }

                break;
            }

            bool woken = false;
            if (_notifier is not null)
            {
                woken = await _notifier
                    .WaitForUpdateAsync(runId, TimeSpan.FromMilliseconds(idleDelayMs), context.CancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                await Task.Delay(idleDelayMs, context.CancellationToken).ConfigureAwait(false);
            }

            idleDelayMs = woken
                ? 100
                : idleDelayMs switch
                {
                    < 250 => 250,
                    < 500 => 500,
                    _ => 1000,
                };
        }
    }

    public override async Task<PullTasksGrpcReply> PullTasks(
        PullTasksGrpcRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0 || request.PartitionId < 0 || request.MaxBatch <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Valid worker_id, positive incarnation, non-negative partition_id, and positive max_batch are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());
        IFrontierStore frontier = RequireFrontierStore();

        RunId? runId = null;
        if (!string.IsNullOrWhiteSpace(request.RunId))
        {
            if (!RunId.TryParse(request.RunId, CultureInfo.InvariantCulture, out RunId parsedRunId))
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid decimal run_id."));
            }

            runId = parsedRunId;
        }

        TaskKind[]? allowedKinds = null;
        if (request.AllowedKinds.Count > 0)
        {
            allowedKinds = new TaskKind[request.AllowedKinds.Count];
            for (int i = 0; i < request.AllowedKinds.Count; i++)
            {
                TaskKind kind = (TaskKind)request.AllowedKinds[i];
                if (!Enum.IsDefined(kind))
                {
                    throw new RpcException(new Status(StatusCode.InvalidArgument, $"Invalid TaskKind {request.AllowedKinds[i]}."));
                }

                allowedKinds[i] = kind;
            }
        }

        List<SpiderVersionId>? availableVersions = null;
        if (request.AvailablePluginVersions.Count > 0)
        {
            availableVersions = new List<SpiderVersionId>(request.AvailablePluginVersions.Count);
            foreach (string raw in request.AvailablePluginVersions)
            {
                if (TryParsePluginVersion(raw, out SpiderVersionId? parsed) && parsed is not null)
                {
                    availableVersions.Add(parsed);
                }
            }
        }

        WorkerIdentity worker = new(new WorkerId(request.WorkerId.Trim()), request.Incarnation);
        int partitionId = request.HasPartitionFence ? request.FencedPartitionId : request.PartitionId;
        if (partitionId < 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "fenced_partition_id must be non-negative."));
        }

        TaskClaimRequest claimRequest = new(
            new PartitionId(partitionId),
            worker,
            request.MaxBatch,
            allowedKinds,
            runId,
            availableVersions);

        TimeSpan leaseDuration = request.LeaseDurationMs > 0
            ? TimeSpan.FromMilliseconds(request.LeaseDurationMs)
            : TimeSpan.FromSeconds(30);

        IReadOnlyList<LeasedTask> leased;
        if (frontier is IPartitionFencedFrontierStore fencedStore)
        {
            if (!request.HasPartitionFence || request.FencedPartitionId < 0 || request.FencedOwnerEpoch <= 0)
            {
                throw new RpcException(new Status(
                    StatusCode.FailedPrecondition,
                    "Partition fence (has_partition_fence, non-negative fenced_partition_id, positive fenced_owner_epoch) is required by this partitioned frontier store."));
            }

            leased = await fencedStore.ClaimFencedAsync(
                claimRequest,
                worker.WorkerId,
                new OwnerEpoch(request.FencedOwnerEpoch),
                leaseDuration,
                context.CancellationToken).ConfigureAwait(false);
        }
        else if (request.HasPartitionFence)
        {
            if (request.FencedPartitionId < 0 || request.FencedOwnerEpoch <= 0)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, "Non-negative fenced_partition_id and positive fenced_owner_epoch are required."));
            }

            bool fenceValid = await VerifyCoordinatorPartitionFenceAsync(
                new PartitionId(request.FencedPartitionId),
                worker.WorkerId,
                new OwnerEpoch(request.FencedOwnerEpoch),
                context.CancellationToken).ConfigureAwait(false);
            leased = fenceValid
                ? await frontier.ClaimAsync(claimRequest, leaseDuration, context.CancellationToken).ConfigureAwait(false)
                : [];
        }
        else
        {
            leased = await frontier.ClaimAsync(claimRequest, leaseDuration, context.CancellationToken).ConfigureAwait(false);
        }

        PullTasksGrpcReply reply = new();
        foreach (LeasedTask task in leased)
        {
            reply.Tasks.Add(ToGrpc(task));
        }

        return reply;
    }

    public override async Task<RenewLeasesGrpcReply> RenewLeases(
        RenewLeasesGrpcRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Valid worker_id and positive incarnation are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());
        IFrontierStore frontier = RequireFrontierStore();

        List<LeaseRenewItem> items = new(request.Leases.Count);
        foreach (LeaseRenewItemGrpc item in request.Leases)
        {
            if (item.TaskId <= 0 || item.AttemptEpoch <= 0)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, "Each lease renewal item requires positive task_id and attempt_epoch."));
            }

            items.Add(new LeaseRenewItem(new GlobalTaskId(item.TaskId), new AttemptEpoch(item.AttemptEpoch)));
        }

        TimeSpan extension = request.LeaseExtensionMs > 0
            ? TimeSpan.FromMilliseconds(request.LeaseExtensionMs)
            : TimeSpan.FromSeconds(30);

        IReadOnlyList<LeaseRenewResult> results = await frontier.RenewLeasesAsync(
            new WorkerIdentity(new WorkerId(request.WorkerId.Trim()), request.Incarnation),
            items,
            extension,
            context.CancellationToken).ConfigureAwait(false);

        RenewLeasesGrpcReply reply = new();
        foreach (LeaseRenewResult r in results)
        {
            reply.Results.Add(new LeaseRenewResultGrpc
            {
                TaskId = r.TaskId.Value,
                AttemptEpoch = r.AttemptEpoch.Value,
                Renewed = r.Renewed,
                RejectionReason = r.RejectionReason ?? string.Empty,
            });
        }

        return reply;
    }

    public override async Task<ReleaseTaskGrpcReply> ReleaseTask(
        ReleaseTaskGrpcRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0 || request.TaskId <= 0 || request.AttemptEpoch <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Valid worker_id, positive incarnation, task_id, and attempt_epoch are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());
        IFrontierStore frontier = RequireFrontierStore();

        AttemptOutcomeKind outcomeKind = (AttemptOutcomeKind)request.OutcomeKind;
        if (!Enum.IsDefined(outcomeKind))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, $"Invalid outcome_kind {request.OutcomeKind}."));
        }

        AttemptOutcome outcome = new(
            outcomeKind,
            TaskEffects.Empty,
            string.IsNullOrWhiteSpace(request.ErrorCategory) ? null : request.ErrorCategory,
            string.IsNullOrWhiteSpace(request.ErrorMessage) ? null : request.ErrorMessage,
            request.RetryDelayMs >= 0 ? TimeSpan.FromMilliseconds(request.RetryDelayMs) : null,
            DateTimeOffset.UtcNow);

        bool released = await frontier.ReleaseOrFailAsync(
            new GlobalTaskId(request.TaskId),
            new AttemptEpoch(request.AttemptEpoch),
            outcome,
            context.CancellationToken).ConfigureAwait(false);

        if (released)
        {
            _notifier?.NotifyTaskWorkAvailable();
        }

        return new ReleaseTaskGrpcReply { Released = released };
    }

    public override async Task<CommitBatchGrpcReply> CommitBatch(
        CommitBatchGrpcRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Valid worker_id and positive incarnation are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());
        IFrontierStore frontier = RequireFrontierStore();

        List<CommitBatchItem> items = new(request.Items.Count);
        foreach (CommitBatchItemGrpc item in request.Items)
        {
            items.Add(FromGrpc(item));
        }

        List<ShardTransferRecord>? outgoingTransfers = null;
        if (request.OutgoingTransfers.Count > 0)
        {
            outgoingTransfers = new List<ShardTransferRecord>(request.OutgoingTransfers.Count);
            foreach (ShardTransferGrpc transfer in request.OutgoingTransfers)
            {
                outgoingTransfers.Add(FromGrpc(transfer));
            }
        }

        IReadOnlyList<CommitItemResult> results;
        if (frontier is IPartitionFencedFrontierStore fencedStore)
        {
            if (!request.HasPartitionFence || request.FencedPartitionId < 0 || request.FencedOwnerEpoch <= 0)
            {
                throw new RpcException(new Status(
                    StatusCode.FailedPrecondition,
                    "Partition fence (has_partition_fence, non-negative fenced_partition_id, positive fenced_owner_epoch) is required by this partitioned frontier store."));
            }

            results = await fencedStore.CommitBatchFencedAsync(
                new PartitionId(request.FencedPartitionId),
                new WorkerId(request.WorkerId.Trim()),
                new OwnerEpoch(request.FencedOwnerEpoch),
                items,
                outgoingTransfers,
                context.CancellationToken).ConfigureAwait(false);
        }
        else
        {
            if (outgoingTransfers is { Count: > 0 })
            {
                throw new RpcException(new Status(
                    StatusCode.FailedPrecondition,
                    "Outgoing cross-shard transfers cannot be durably fenced on a non-partitioned frontier store."));
            }

            if (request.HasPartitionFence)
            {
                if (request.FencedPartitionId < 0 || request.FencedOwnerEpoch <= 0)
                {
                    throw new RpcException(new Status(StatusCode.InvalidArgument, "Non-negative fenced_partition_id and positive fenced_owner_epoch are required."));
                }

                bool fenceValid = await VerifyCoordinatorPartitionFenceAsync(
                    new PartitionId(request.FencedPartitionId),
                    new WorkerId(request.WorkerId.Trim()),
                    new OwnerEpoch(request.FencedOwnerEpoch),
                    context.CancellationToken).ConfigureAwait(false);
                if (!fenceValid)
                {
                    results = items.Select(static i => new CommitItemResult(i.TaskId, i.AttemptEpoch, false, "partition_fence_rejected")).ToArray();
                }
                else
                {
                    results = await frontier.CommitBatchAsync(items, context.CancellationToken).ConfigureAwait(false);
                }
            }
            else
            {
                results = await frontier.CommitBatchAsync(items, context.CancellationToken).ConfigureAwait(false);
            }
        }

        CommitBatchGrpcReply reply = new();
        foreach (CommitItemResult r in results)
        {
            reply.Results.Add(new CommitItemResultGrpc
            {
                TaskId = r.TaskId.Value,
                AttemptEpoch = r.AttemptEpoch.Value,
                Committed = r.Committed,
                RejectionReason = r.RejectionReason ?? string.Empty,
            });

            if (r.Committed)
            {
                reply.AcceptedTaskIds.Add(r.TaskId.Value);
            }
            else if (IsFencingRejection(r.RejectionReason))
            {
                reply.FencedTaskIds.Add(r.TaskId.Value);
            }
            else
            {
                reply.RejectedTaskIds.Add(r.TaskId.Value);
            }
        }

        if (reply.AcceptedTaskIds.Count > 0)
        {
            _notifier?.NotifyTaskWorkAvailable();
        }

        return reply;
    }

    private IFrontierStore RequireFrontierStore() =>
        _frontierStore ?? throw new RpcException(new Status(StatusCode.FailedPrecondition, "Frontier store is not configured on this gRPC host."));

    private static bool IsFencingRejection(string? reason)
    {
        if (string.IsNullOrWhiteSpace(reason))
        {
            return false;
        }

        return reason.Contains("fenc", StringComparison.OrdinalIgnoreCase) ||
               reason.Contains("epoch", StringComparison.OrdinalIgnoreCase) ||
               reason.Contains("lease", StringComparison.OrdinalIgnoreCase) ||
               reason.Contains("generation", StringComparison.OrdinalIgnoreCase) ||
               reason.Contains("owner", StringComparison.OrdinalIgnoreCase) ||
               reason.Contains("incarnation", StringComparison.OrdinalIgnoreCase);
    }

    private static LeasedTaskGrpc ToGrpc(LeasedTask task) =>
        new()
        {
            TaskId = task.TaskId.Value,
            AttemptEpoch = task.AttemptEpoch.Value,
            LeaseExpiresAtUtc = task.LeaseExpiresAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            Spec = ToGrpc(task.Spec),
            RunId = task.RunId?.Value ?? 0,
            RunGeneration = task.RunGeneration?.Value ?? 0,
        };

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

    public override async Task<WriteHttpExchangesGrpcReply> WriteHttpExchanges(
        WriteHttpExchangesGrpcRequest request,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(request.WorkerId) || request.Incarnation <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "worker_id and positive incarnation are required."));
        }

        AuthenticateCaller(context, requireClusterWrite: true, requiredWorkerId: request.WorkerId.Trim());

        if (_httpExchangeStore is null || request.Exchanges.Count == 0)
        {
            return new WriteHttpExchangesGrpcReply { WrittenCount = 0 };
        }

        List<HttpExchangeRecord> rows = new(request.Exchanges.Count);
        foreach (HttpExchangeGrpc g in request.Exchanges)
        {
            DateTimeOffset started = DateTimeOffset.Parse(g.StartedAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
            DateTimeOffset completed = DateTimeOffset.Parse(g.CompletedAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
            DateTimeOffset expires = DateTimeOffset.Parse(g.ExpiresAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
            rows.Add(new HttpExchangeRecord(
                ExchangeId: g.ExchangeId,
                TenantId: g.TenantId,
                RunId: g.RunId,
                TaskId: g.TaskId,
                AttemptEpoch: g.AttemptEpoch,
                HopIndex: (short)g.HopIndex,
                WorkerId: g.WorkerId,
                WorkerIncarnation: g.WorkerIncarnation,
                WorkerHost: g.WorkerHost,
                WorkerIp: string.IsNullOrEmpty(g.WorkerIp) ? null : g.WorkerIp,
                PartitionId: g.PartitionId,
                Scheme: g.Scheme,
                Method: g.Method,
                Url: g.Url,
                OriginHost: g.OriginHost,
                FinalUrl: string.IsNullOrEmpty(g.FinalUrl) ? null : g.FinalUrl,
                RemoteIp: string.IsNullOrEmpty(g.RemoteIp) ? null : g.RemoteIp,
                ProtocolVersion: string.IsNullOrEmpty(g.ProtocolVersion) ? null : g.ProtocolVersion,
                RequestHeadersJson: g.RequestHeadersJson,
                RequestContentType: string.IsNullOrEmpty(g.RequestContentType) ? null : g.RequestContentType,
                RequestBytes: g.RequestBytes,
                RequestBody: g.HasRequestBody ? g.RequestBody : null,
                RequestBodyTruncated: g.RequestBodyTruncated,
                StatusCode: g.HasStatusCode ? g.StatusCode : null,
                ResponseHeadersJson: g.HasResponseHeaders ? g.ResponseHeadersJson : null,
                ResponseContentType: string.IsNullOrEmpty(g.ResponseContentType) ? null : g.ResponseContentType,
                ResponseBytes: g.ResponseBytes,
                ResponseBody: g.HasResponseBody ? g.ResponseBody : null,
                ResponseBodyTruncated: g.ResponseBodyTruncated,
                StartedAtUtc: started,
                CompletedAtUtc: completed,
                AdmissionWaitMs: g.HasAdmissionWaitMs ? g.AdmissionWaitMs : null,
                ConnectHeadersMs: g.HasConnectHeadersMs ? g.ConnectHeadersMs : null,
                BodyReadMs: g.HasBodyReadMs ? g.BodyReadMs : null,
                DurationMs: g.DurationMs,
                ErrorCategory: string.IsNullOrEmpty(g.ErrorCategory) ? null : g.ErrorCategory,
                ErrorMessage: string.IsNullOrEmpty(g.ErrorMessage) ? null : g.ErrorMessage,
                ExpiresAtUtc: expires));
        }

        await _httpExchangeStore.WriteBatchAsync(rows, context.CancellationToken).ConfigureAwait(false);
        return new WriteHttpExchangesGrpcReply { WrittenCount = rows.Count };
    }

    private static CommitBatchItem FromGrpc(CommitBatchItemGrpc item)
    {
        if (item.TaskId <= 0 || item.AttemptEpoch <= 0 || item.RunGeneration <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "CommitBatch item requires positive task_id, attempt_epoch, and run_generation."));
        }

        AttemptOutcomeKind outcomeKind = (AttemptOutcomeKind)item.OutcomeKind;
        if (!Enum.IsDefined(outcomeKind))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, $"Invalid outcome_kind {item.OutcomeKind}."));
        }

        ResultEffect[] results = new ResultEffect[item.Results.Count];
        for (int i = 0; i < item.Results.Count; i++)
        {
            ResultEffectGrpc r = item.Results[i];
            results[i] = new ResultEffect(
                r.SchemaId,
                r.PayloadUtf8Json.ToByteArray(),
                string.IsNullOrWhiteSpace(r.BusinessKey) ? null : r.BusinessKey,
                string.IsNullOrWhiteSpace(r.IdempotencyKey) ? null : r.IdempotencyKey);
        }

        ChildTaskEffect[] childTasks = new ChildTaskEffect[item.ChildTasks.Count];
        for (int i = 0; i < item.ChildTasks.Count; i++)
        {
            ChildTaskEffectGrpc c = item.ChildTasks[i];
            TaskSpec spec = FromGrpc(c.Task);
            DedupKey? explicitKey = null;
            if (c.ExplicitDedupKey is { } k && !string.IsNullOrWhiteSpace(k.TenantId))
            {
                DedupScope scope = new(
                    new TenantId(k.TenantId),
                    (DedupScopeKind)k.ScopeKind,
                    k.ScopeId,
                    k.SourceId,
                    k.AuthorizationScope,
                    k.TaskKind);
                UInt128 fp = new(k.FingerprintHigh, k.FingerprintLow);
                explicitKey = new DedupKey(scope, k.CanonicalKeyBytes.ToByteArray(), fp);
            }

            childTasks[i] = new ChildTaskEffect(spec, explicitKey);
        }

        StagedAssetCommitRecord[] stagedAssets = new StagedAssetCommitRecord[item.AssetRefs.Count];
        for (int i = 0; i < item.AssetRefs.Count; i++)
        {
            StagedAssetCommitGrpc a = item.AssetRefs[i];
            stagedAssets[i] = new StagedAssetCommitRecord(
                a.ObjectId,
                new TenantId(a.TenantId),
                a.StoreId,
                a.StorageKey,
                a.ContentSha256,
                a.SizeBytes,
                a.ContentType,
                string.IsNullOrWhiteSpace(a.FileName) ? null : a.FileName,
                string.IsNullOrWhiteSpace(a.BusinessKey) ? null : a.BusinessKey,
                a.IdempotencyKey,
                string.IsNullOrWhiteSpace(a.Bucket) ? "assets" : a.Bucket,
                string.IsNullOrWhiteSpace(a.SourceUri) ? null : a.SourceUri,
                string.IsNullOrWhiteSpace(a.AuthorizationScope) ? null : a.AuthorizationScope,
                string.IsNullOrWhiteSpace(a.Etag) ? null : a.Etag)
            {
                ReusedFromNotModified = a.ReusedFromNotModified,
            };
        }

        DomainEventEffect[] domainEvents = new DomainEventEffect[item.OutboxEvents.Count];
        for (int i = 0; i < item.OutboxEvents.Count; i++)
        {
            DomainEventEffectGrpc e = item.OutboxEvents[i];
            DateTimeOffset occurredAt = string.IsNullOrWhiteSpace(e.OccurredAtUtc)
                ? DateTimeOffset.UtcNow
                : DateTimeOffset.Parse(e.OccurredAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
            domainEvents[i] = new DomainEventEffect(
                new EventId(e.EventId),
                e.EventType,
                e.PayloadUtf8Json.ToByteArray(),
                occurredAt);
        }

        CheckpointEffect[] checkpoints = new CheckpointEffect[item.Checkpoints.Count];
        for (int i = 0; i < item.Checkpoints.Count; i++)
        {
            CheckpointEffectGrpc cp = item.Checkpoints[i];
            checkpoints[i] = new CheckpointEffect(cp.CursorName, cp.CursorStateUtf8Json.ToByteArray(), cp.SequenceNumber);
        }

        TaskEffects effects = new(
            results,
            childTasks,
            Array.Empty<RemoteAssetEffect>(),
            Array.Empty<InlineAssetEffect>(),
            domainEvents,
            checkpoints,
            stagedAssets);

        DateTimeOffset completedAt = string.IsNullOrWhiteSpace(item.CompletedAtUtc)
            ? DateTimeOffset.UtcNow
            : DateTimeOffset.Parse(item.CompletedAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

        AttemptPhaseTimings? phaseTimings =
            item.HasQueueWaitMs || item.HasQuotaWaitMs || item.HasHttpMs || item.HasPlaywrightMs ||
            item.HasDownloadMs || item.HasParseMs || item.HasCommitMs || item.HasHttpStatusCode ||
            item.HasResponseBytes || item.HasPrimaryExchangeId
                ? new AttemptPhaseTimings(
                    QueueWaitMs: item.HasQueueWaitMs ? item.QueueWaitMs : null,
                    QuotaWaitMs: item.HasQuotaWaitMs ? item.QuotaWaitMs : null,
                    HttpMs: item.HasHttpMs ? item.HttpMs : null,
                    PlaywrightMs: item.HasPlaywrightMs ? item.PlaywrightMs : null,
                    DownloadMs: item.HasDownloadMs ? item.DownloadMs : null,
                    ParseMs: item.HasParseMs ? item.ParseMs : null,
                    CommitMs: item.HasCommitMs ? item.CommitMs : null,
                    HttpStatusCode: item.HasHttpStatusCode ? item.HttpStatusCode : null,
                    ResponseBytes: item.HasResponseBytes ? item.ResponseBytes : null,
                    PrimaryExchangeId: item.HasPrimaryExchangeId ? item.PrimaryExchangeId : null)
                : null;

        AttemptOutcome outcome = new(
            outcomeKind,
            effects,
            string.IsNullOrWhiteSpace(item.ErrorCategory) ? null : item.ErrorCategory,
            string.IsNullOrWhiteSpace(item.ErrorMessage) ? null : item.ErrorMessage,
            item.RetryDelayMs >= 0 ? TimeSpan.FromMilliseconds(item.RetryDelayMs) : null,
            completedAt,
            phaseTimings);

        return new CommitBatchItem(
            new GlobalTaskId(item.TaskId),
            new AttemptEpoch(item.AttemptEpoch),
            new RunGeneration(item.RunGeneration),
            outcome);
    }

    private static TaskSpec FromGrpc(TaskSpecGrpc grpc)
    {
        if (!TryParsePluginVersion(grpc.Version, out SpiderVersionId? version) || version is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, $"Invalid SpiderVersionId '{grpc.Version}'."));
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

    private async ValueTask<bool> VerifyCoordinatorPartitionFenceAsync(
        PartitionId partitionId,
        WorkerId expectedOwner,
        OwnerEpoch expectedEpoch,
        CancellationToken ct)
    {
        IReadOnlyList<PartitionOwnership> partitions = await _coordinator.GetPartitionsAsync(ct).ConfigureAwait(false);
        DateTimeOffset now = DateTimeOffset.UtcNow;
        foreach (PartitionOwnership p in partitions)
        {
            if (p.PartitionId == partitionId)
            {
                return p.OwnerWorkerId == expectedOwner &&
                       p.OwnerEpoch == expectedEpoch &&
                       p.LeaseExpiresAtUtc > now &&
                       p.Phase == RebalancePhase.Active;
            }
        }

        return false;
    }

    private static ShardTransferRecord FromGrpc(ShardTransferGrpc transfer)
    {
        if (transfer.RunId <= 0 ||
            transfer.SourceTaskId <= 0 ||
            string.IsNullOrWhiteSpace(transfer.SourceShardId) ||
            string.IsNullOrWhiteSpace(transfer.TargetShardId) ||
            transfer.TargetPartitionId < 0 ||
            transfer.Task is null ||
            transfer.DedupKey is null ||
            string.IsNullOrWhiteSpace(transfer.DedupKey.TenantId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid outgoing shard transfer payload."));
        }

        TaskSpec taskSpec = FromGrpc(transfer.Task);
        DedupScope scope = new(
            new TenantId(transfer.DedupKey.TenantId),
            (DedupScopeKind)transfer.DedupKey.ScopeKind,
            transfer.DedupKey.ScopeId,
            transfer.DedupKey.SourceId,
            transfer.DedupKey.AuthorizationScope,
            transfer.DedupKey.TaskKind);
        DedupKey dedupKey = new(
            scope,
            transfer.DedupKey.CanonicalKeyBytes.ToByteArray(),
            new UInt128(transfer.DedupKey.FingerprintHigh, transfer.DedupKey.FingerprintLow));
        DateTimeOffset createdAt = string.IsNullOrWhiteSpace(transfer.CreatedAtUtc)
            ? DateTimeOffset.UtcNow
            : DateTimeOffset.Parse(transfer.CreatedAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
        DateTimeOffset? ackAt = string.IsNullOrWhiteSpace(transfer.AcknowledgedAtUtc)
            ? null
            : DateTimeOffset.Parse(transfer.AcknowledgedAtUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

        return new ShardTransferRecord(
            transfer.TransferId,
            new RunId(transfer.RunId),
            new GlobalTaskId(transfer.SourceTaskId),
            transfer.SourceShardId.Trim(),
            transfer.TargetShardId.Trim(),
            new PartitionId(transfer.TargetPartitionId),
            taskSpec,
            dedupKey,
            (ShardTransferStatus)transfer.Status,
            createdAt,
            ackAt);
    }

    private CallerPrincipal AuthenticateCaller(ServerCallContext context, bool requireClusterWrite, string? requiredWorkerId = null)
    {
        if (_securityOptions.ApiKeys.Count == 0)
        {
            throw new RpcException(new Status(StatusCode.Unauthenticated, "Cluster gRPC authentication failed: no API keys are configured (fail-closed)."));
        }

        string? token = MaguireAuthHttpContextExtensions.ExtractCredentialToken(context.GetHttpContext().Request);
        if (string.IsNullOrWhiteSpace(token))
        {
            Metadata.Entry? authEntry = context.RequestHeaders.FirstOrDefault(
                static h => string.Equals(h.Key, "authorization", StringComparison.OrdinalIgnoreCase));
            if (authEntry is not null && authEntry.Value.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
            {
                token = authEntry.Value[7..].Trim();
            }
            else
            {
                Metadata.Entry? keyEntry = context.RequestHeaders.FirstOrDefault(
                    static h => string.Equals(h.Key, "x-maguire-api-key", StringComparison.OrdinalIgnoreCase));
                token = keyEntry?.Value.Trim();
            }
        }

        if (!_securityOptions.TryAuthenticate(token, out CallerPrincipal? principal) || principal is null)
        {
            throw new RpcException(new Status(StatusCode.Unauthenticated, "Valid cluster credentials required."));
        }

        if (requireClusterWrite && !principal.HasScope("cluster:write"))
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Caller lacks cluster:write permission."));
        }

        if (!string.IsNullOrWhiteSpace(requiredWorkerId) && !principal.CanActAsWorker(requiredWorkerId))
        {
            throw new RpcException(new Status(
                StatusCode.PermissionDenied,
                $"Caller is not authorized to act as worker '{requiredWorkerId}'."));
        }

        return principal;
    }

    internal static bool TryParsePluginVersion(string? raw, out SpiderVersionId? parsed) =>
        ClusterRequestSpecJsonCodec.TryParseSpiderVersion(raw, out parsed);
}
