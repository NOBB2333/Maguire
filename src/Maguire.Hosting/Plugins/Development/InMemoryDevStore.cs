using System.Collections.Concurrent;
using System.Globalization;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Hosting.Plugins.Development;

/// <summary>
/// Lightweight in-memory <see cref="IFrontierStore"/>, <see cref="IRunStore"/>, and <see cref="IPluginRegistryStore"/>
/// used by <see cref="SpiderDevHost.CreateEmbedded"/> when no SQLite/PostgreSQL adapter is wired
/// (<c>07-DEVELOPMENT.md</c> §1, keeping <c>Maguire.Hosting</c> independent of persistence adapters).
/// </summary>
internal sealed class InMemoryDevStore : IFrontierStore, IRunStore, IPluginRegistryStore
{
    private readonly Lock _gate = new();
    private long _nextRunId = 1;
    private long _nextTaskId = 1;
    private long _nextResultId = 1;
    private readonly Dictionary<long, RunRecord> _runs = new();
    private readonly Dictionary<long, TaskEntry> _tasks = new();
    private readonly Dictionary<long, List<CommittedResultRecord>> _results = new();
    private readonly Dictionary<long, List<TaskAttemptRecord>> _attempts = new();
    private readonly HashSet<string> _dedupKeys = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, PluginVersionRecord> _plugins = new(StringComparer.Ordinal);

    public ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            long rid = request.RunId?.Value ?? _nextRunId++;
            DateTimeOffset now = DateTimeOffset.UtcNow;
            RunRecord run = new(
                new RunId(rid),
                request.TenantId,
                request.SolutionId,
                request.SpiderId,
                request.SpiderVersion,
                request.InitialState,
                PauseMode: null,
                RunGeneration.Initial,
                new CommandRevision(1),
                request.IsInputSealed,
                request.IdempotencyKey,
                0,
                0,
                now,
                now,
                StartedAtUtc: request.InitialState == RunState.Running ? now : null,
                TerminalAtUtc: null,
                SourceKind: string.IsNullOrWhiteSpace(request.SourceKind) ? null : request.SourceKind.Trim(),
                PlanId: string.IsNullOrWhiteSpace(request.PlanId) ? null : request.PlanId.Trim(),
                RoutingPolicyJson: string.IsNullOrWhiteSpace(request.RoutingPolicyJson) ? null : request.RoutingPolicyJson.Trim());
            _runs[rid] = run;
            return ValueTask.FromResult(run);
        }
    }

    public ValueTask<RunRecord> StartRunAsync(RunId runId, string? idempotencyKey = null, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            RunRecord run = _runs[runId.Value];
            DateTimeOffset now = DateTimeOffset.UtcNow;
            RunRecord updated = run with
            {
                State = RunState.Running,
                StartedAtUtc = run.StartedAtUtc ?? now,
                UpdatedAtUtc = now,
            };
            _runs[runId.Value] = updated;
            return ValueTask.FromResult(updated);
        }
    }

    public ValueTask<PauseBarrierResult> RequestPauseAsync(RunId runId, PauseMode mode, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            RunRecord run = _runs[runId.Value];
            RunRecord updated = run with
            {
                State = RunState.Paused,
                PauseMode = mode,
                CommandRevision = run.CommandRevision.Next(),
                UpdatedAtUtc = DateTimeOffset.UtcNow,
            };
            _runs[runId.Value] = updated;
            return ValueTask.FromResult(new PauseBarrierResult(runId, RunState.Paused, mode, updated.CommandRevision, true, 0));
        }
    }

    public ValueTask<PauseBarrierResult> CompletePauseIfDrainedAsync(RunId runId, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            RunRecord run = _runs[runId.Value];
            return ValueTask.FromResult(new PauseBarrierResult(runId, run.State, run.PauseMode ?? PauseMode.Drain, run.CommandRevision, run.State == RunState.Paused, 0));
        }
    }

    public ValueTask<RunRecord> ResumeRunAsync(RunId runId, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            RunRecord run = _runs[runId.Value];
            DateTimeOffset now = DateTimeOffset.UtcNow;
            RunRecord updated = run with
            {
                State = RunState.Running,
                PauseMode = null,
                Generation = run.Generation.Next(),
                CommandRevision = run.CommandRevision.Next(),
                StartedAtUtc = run.StartedAtUtc ?? now,
                UpdatedAtUtc = now,
            };
            _runs[runId.Value] = updated;
            return ValueTask.FromResult(updated);
        }
    }

    public ValueTask<RunRecord> CancelRunAsync(RunId runId, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            RunRecord run = _runs[runId.Value];
            DateTimeOffset now = DateTimeOffset.UtcNow;
            RunRecord updated = run with
            {
                State = RunState.Cancelled,
                CommandRevision = run.CommandRevision.Next(),
                TerminalAtUtc = run.TerminalAtUtc ?? now,
                UpdatedAtUtc = now,
            };
            _runs[runId.Value] = updated;
            return ValueTask.FromResult(updated);
        }
    }

    public ValueTask<RunRecord> SealInputAsync(RunId runId, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            RunRecord run = _runs[runId.Value];
            RunRecord updated = run with { IsInputSealed = true, UpdatedAtUtc = DateTimeOffset.UtcNow };
            _runs[runId.Value] = updated;
            return ValueTask.FromResult(updated);
        }
    }

    public ValueTask<RunRecord?> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            if (!_runs.TryGetValue(runId.Value, out RunRecord? run) || !run.IsInputSealed || run.State != RunState.Running)
            {
                return ValueTask.FromResult<RunRecord?>(null);
            }

            bool anyPending = _tasks.Values.Any(t =>
                t.RunId.Value == runId.Value &&
                t.State is TaskState.Ready or TaskState.Leased or TaskState.Running or TaskState.RetryWait or TaskState.Blocked);
            if (anyPending)
            {
                return ValueTask.FromResult<RunRecord?>(null);
            }

            bool anyDead = _tasks.Values.Any(t => t.RunId.Value == runId.Value && t.State == TaskState.Dead);
            DateTimeOffset now = DateTimeOffset.UtcNow;
            RunRecord finalized = run with
            {
                State = anyDead ? RunState.CompletedWithErrors : RunState.Succeeded,
                TerminalAtUtc = run.TerminalAtUtc ?? now,
                UpdatedAtUtc = now,
            };
            _runs[runId.Value] = finalized;
            return ValueTask.FromResult<RunRecord?>(finalized);
        }
    }

    public ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            return ValueTask.FromResult(_runs.TryGetValue(runId.Value, out RunRecord? run) ? run : null);
        }
    }

    public ValueTask<IReadOnlyList<CommittedResultRecord>> QueryResultsAsync(RunId runId, string? businessKey = null, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            if (!_results.TryGetValue(runId.Value, out List<CommittedResultRecord>? list))
            {
                return ValueTask.FromResult<IReadOnlyList<CommittedResultRecord>>(Array.Empty<CommittedResultRecord>());
            }

            IReadOnlyList<CommittedResultRecord> filtered = string.IsNullOrWhiteSpace(businessKey)
                ? list.ToArray()
                : list.Where(r => string.Equals(r.BusinessKey, businessKey, StringComparison.Ordinal)).ToArray();
            return ValueTask.FromResult(filtered);
        }
    }

    public ValueTask<IReadOnlyList<TaskAttemptRecord>> QueryAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            return ValueTask.FromResult<IReadOnlyList<TaskAttemptRecord>>(
                _attempts.TryGetValue(taskId.Value, out List<TaskAttemptRecord>? list)
                    ? list.ToArray()
                    : Array.Empty<TaskAttemptRecord>());
        }
    }

    public ValueTask<IReadOnlyList<TaskSubmissionReceipt>> SubmitAsync(RunId runId, IReadOnlyList<TaskSubmissionItem> items, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            return ValueTask.FromResult<IReadOnlyList<TaskSubmissionReceipt>>(SubmitCore(runId, items));
        }
    }

    private List<TaskSubmissionReceipt> SubmitCore(RunId runId, IReadOnlyList<TaskSubmissionItem> items)
    {
        List<TaskSubmissionReceipt> receipts = new(items.Count);
        foreach (TaskSubmissionItem item in items)
        {
            string keyStr = $"{runId.Value}:{Convert.ToHexStringLower(item.DedupKey.CanonicalKeyBytes.Span)}";
            if (!_dedupKeys.Add(keyStr))
            {
                receipts.Add(new TaskSubmissionReceipt(new GlobalTaskId(0), item.DedupKey, false));
                continue;
            }

            long tid = _nextTaskId++;
            DateTimeOffset now = DateTimeOffset.UtcNow;
            _tasks[tid] = new TaskEntry(new GlobalTaskId(tid), runId, item.Task, TaskState.Ready, new AttemptEpoch(0), now, now);
            receipts.Add(new TaskSubmissionReceipt(new GlobalTaskId(tid), item.DedupKey, true));
        }

        return receipts;
    }

    public ValueTask<IReadOnlyList<LeasedTask>> ClaimAsync(TaskClaimRequest request, TimeSpan leaseDuration, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            List<LeasedTask> leased = [];
            DateTimeOffset now = DateTimeOffset.UtcNow;
            DateTimeOffset leaseUntil = now + leaseDuration;

            foreach (TaskEntry entry in _tasks.Values.OrderBy(t => t.TaskId.Value))
            {
                if (leased.Count >= request.MaxBatch)
                {
                    break;
                }

                if (entry.State != TaskState.Ready)
                {
                    continue;
                }

                if (request.RunId.HasValue && entry.RunId != request.RunId.Value)
                {
                    continue;
                }

                if (!_runs.TryGetValue(entry.RunId.Value, out RunRecord? run) || run.State != RunState.Running)
                {
                    continue;
                }

                if (!RunRoutingPolicy.IsWorkerEligible(run.RoutingPolicyJson, request.Worker.WorkerId.Value, workerZone: null))
                {
                    continue;
                }

                entry.State = TaskState.Leased;
                entry.Epoch = new AttemptEpoch(entry.Epoch.Value + 1);
                entry.UpdatedAtUtc = now;

                if (!_attempts.TryGetValue(entry.TaskId.Value, out List<TaskAttemptRecord>? attList))
                {
                    attList = [];
                    _attempts[entry.TaskId.Value] = attList;
                }

                attList.Add(new TaskAttemptRecord(
                    entry.TaskId,
                    entry.Epoch,
                    entry.RunId,
                    request.Worker.WorkerId,
                    request.Worker.Incarnation,
                    null,
                    null,
                    null,
                    now,
                    null));

                leased.Add(new LeasedTask(entry.TaskId, entry.Epoch, entry.Spec, leaseUntil, entry.RunId, run.Generation));
            }

            return ValueTask.FromResult<IReadOnlyList<LeasedTask>>(leased);
        }
    }

    public ValueTask<IReadOnlyList<LeaseRenewResult>> RenewLeasesAsync(WorkerIdentity worker, IReadOnlyList<LeaseRenewItem> items, TimeSpan leaseExtension, CancellationToken ct = default) =>
        ValueTask.FromResult<IReadOnlyList<LeaseRenewResult>>(
            items.Select(i => new LeaseRenewResult(i.TaskId, i.AttemptEpoch, true)).ToArray());

    public ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(IReadOnlyList<CommitBatchItem> items, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            List<CommitItemResult> results = new(items.Count);
            DateTimeOffset now = DateTimeOffset.UtcNow;

            foreach (CommitBatchItem item in items)
            {
                if (!_tasks.TryGetValue(item.TaskId.Value, out TaskEntry? task) || task.Epoch != item.AttemptEpoch)
                {
                    results.Add(new CommitItemResult(item.TaskId, item.AttemptEpoch, false, "Fenced"));
                    continue;
                }

                task.State = item.Outcome.Kind switch
                {
                    AttemptOutcomeKind.Succeeded => TaskState.Succeeded,
                    AttemptOutcomeKind.Cancelled => TaskState.Cancelled,
                    AttemptOutcomeKind.RetryableFailure => TaskState.Ready,
                    _ => TaskState.Dead,
                };
                task.UpdatedAtUtc = now;

                if (!_results.TryGetValue(task.RunId.Value, out List<CommittedResultRecord>? resList))
                {
                    resList = [];
                    _results[task.RunId.Value] = resList;
                }

                int idx = 0;
                foreach (ResultEffect res in item.Outcome.Effects.Results)
                {
                    string idem = res.IdempotencyKey ?? $"{item.TaskId.Value}:{item.AttemptEpoch.Value}:{idx++}";
                    resList.Add(new CommittedResultRecord(_nextResultId++, task.RunId, item.TaskId, idem, res.BusinessKey, res.SchemaId, res.PayloadUtf8Json, now));
                }

                if (item.Outcome.Effects.ChildTasks.Count > 0)
                {
                    List<TaskSubmissionItem> children = [];
                    int childIdx = 0;
                    foreach (ChildTaskEffect child in item.Outcome.Effects.ChildTasks)
                    {
                        DedupScope scope = new(child.Task.TenantId, DedupScopeKind.Run, task.RunId.Value.ToString(CultureInfo.InvariantCulture), child.Task.SourceId, child.Task.AuthorizationScope, child.Task.TargetName);
                        DedupKey key = child.ExplicitDedupKey ?? new DedupKey(scope, System.Text.Encoding.UTF8.GetBytes($"{item.TaskId.Value}:{childIdx++}:{child.Task.BusinessKey ?? child.Task.TargetName}"), new UInt128(1, (ulong)childIdx));
                        children.Add(new TaskSubmissionItem(child.Task, key));
                    }

                    SubmitCore(task.RunId, children);
                }

                results.Add(new CommitItemResult(item.TaskId, item.AttemptEpoch, true));
            }

            return ValueTask.FromResult<IReadOnlyList<CommitItemResult>>(results);
        }
    }

    public ValueTask<bool> ReleaseOrFailAsync(GlobalTaskId taskId, AttemptEpoch epoch, AttemptOutcome outcome, CancellationToken ct = default) =>
        ValueTask.FromResult(true);

    public ValueTask<int> RecoverExpiredLeasesAsync(DateTimeOffset utcNow, int maxBatch, CancellationToken ct = default) =>
        ValueTask.FromResult(0);

    public ValueTask<TaskQueryRecord?> QueryTaskAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            if (!_tasks.TryGetValue(taskId.Value, out TaskEntry? t))
            {
                return ValueTask.FromResult<TaskQueryRecord?>(null);
            }

            return ValueTask.FromResult<TaskQueryRecord?>(new TaskQueryRecord(t.TaskId, t.RunId, t.State, t.Epoch, t.Spec, t.CreatedAtUtc, t.UpdatedAtUtc));
        }
    }

    public ValueTask<RunProgressSnapshot?> GetRunProgressAsync(RunId runId, CancellationToken ct = default)
    {
        using (_gate.EnterScope())
        {
            if (!_runs.TryGetValue(runId.Value, out RunRecord? run))
            {
                return ValueTask.FromResult<RunProgressSnapshot?>(null);
            }

            TaskEntry[] runTasks = _tasks.Values.Where(t => t.RunId == runId).ToArray();
            return ValueTask.FromResult<RunProgressSnapshot?>(new RunProgressSnapshot(
                runId,
                run.State,
                run.DiscoveredCount,
                runTasks.Length,
                run.DuplicateCount,
                runTasks.Count(t => t.State == TaskState.Ready),
                runTasks.Count(t => t.State == TaskState.Leased),
                runTasks.Count(t => t.State == TaskState.Running),
                runTasks.Count(t => t.State == TaskState.RetryWait),
                runTasks.Count(t => t.State == TaskState.Succeeded),
                runTasks.Count(t => t.State == TaskState.Dead),
                runTasks.Count(t => t.State == TaskState.Cancelled),
                0,
                0,
                run.IsInputSealed));
        }
    }

    public ValueTask<PluginVersionRecord> RegisterVersionAsync(PluginVersionRegistration registration, CancellationToken ct = default)
    {
        string key = PluginKey(registration.VersionId);
        PluginVersionRecord rec = new(
            registration.VersionId,
            registration.SdkVersion,
            registration.EntryAssembly,
            registration.EntryType,
            registration.ManifestJson,
            registration.ArtifactPath,
            registration.SpiderIds,
            registration.InitialState,
            IsDefaultActive: false,
            registration.IsDevSession,
            registration.DevSessionId,
            registration.ExpiresAtUtc,
            FailureReason: null,
            Revision: 1,
            DateTimeOffset.UtcNow,
            registration.OperationsMetadataJson);

        _plugins.TryAdd(key, rec);
        return ValueTask.FromResult(_plugins[key]);
    }

    public ValueTask UpdateOperationsMetadataAsync(
        SpiderVersionId versionId,
        string operationsMetadataJson,
        CancellationToken ct = default)
    {
        string key = PluginKey(versionId);
        _plugins.AddOrUpdate(
            key,
            _ => throw new PluginVersionConflictException($"Unknown version '{versionId}'."),
            (_, cur) => cur with { OperationsMetadataJson = operationsMetadataJson, Revision = cur.Revision + 1, UpdatedAtUtc = DateTimeOffset.UtcNow });
        return ValueTask.CompletedTask;
    }

    public ValueTask<PluginVersionRecord> TransitionStateAsync(PluginVersionId id, PluginLifecycleState targetState, string? failureReason = null, long? expectedRevision = null, CancellationToken ct = default) =>
        throw new NotSupportedException();

    public ValueTask<PluginVersionRecord> TransitionStateAsync(SpiderVersionId versionId, PluginLifecycleState targetState, string? failureReason = null, long? expectedRevision = null, CancellationToken ct = default)
    {
        string key = PluginKey(versionId);
        PluginVersionRecord updated = _plugins.AddOrUpdate(
            key,
            _ => throw new PluginVersionConflictException($"Unknown version '{versionId}'."),
            (_, cur) =>
            {
                if (cur.State == targetState)
                {
                    return cur;
                }

                PluginStateMachine.Transition(cur.State, targetState);
                return cur with
                {
                    State = targetState,
                    FailureReason = failureReason,
                    Revision = cur.Revision + 1,
                    UpdatedAtUtc = DateTimeOffset.UtcNow,
                };
            });
        return ValueTask.FromResult(updated);
    }

    public ValueTask<PluginVersionRecord> ActivateVersionAsync(SpiderVersionId versionId, PluginActivationMode mode = PluginActivationMode.GracefulDrain, CancellationToken ct = default) =>
        throw new PluginVersionConflictException("Dev store does not activate production defaults.");

    public ValueTask<PluginVersionRecord> FreezeVersionAsync(SpiderVersionId versionId, string? reason = null, CancellationToken ct = default) =>
        TransitionStateAsync(versionId, PluginLifecycleState.Frozen, reason, null, ct);

    public ValueTask<PluginVersionRecord?> GetVersionAsync(SpiderVersionId versionId, CancellationToken ct = default) =>
        ValueTask.FromResult(_plugins.TryGetValue(PluginKey(versionId), out PluginVersionRecord? rec) ? rec : null);

    public ValueTask<PluginVersionRecord?> ResolveDefaultVersionAsync(SpiderId spiderId, CancellationToken ct = default) =>
        ValueTask.FromResult<PluginVersionRecord?>(null);

    public ValueTask<PluginVersionRecord?> ResolvePinnedVersionAsync(SpiderVersionId versionId, CancellationToken ct = default) =>
        GetVersionAsync(versionId, ct);

    public ValueTask<IReadOnlyList<PluginVersionRecord>> ListVersionsAsync(string? packageId = null, bool includeDevSessions = false, CancellationToken ct = default)
    {
        IReadOnlyList<PluginVersionRecord> list = _plugins.Values
            .Where(v => (includeDevSessions || !v.IsDevSession) && (packageId is null || v.VersionId.PackageId == packageId))
            .ToArray();
        return ValueTask.FromResult(list);
    }

    public ValueTask<int> CleanupExpiredDevSessionsAsync(DateTimeOffset utcNow, CancellationToken ct = default)
    {
        int removed = 0;
        foreach ((string k, PluginVersionRecord v) in _plugins)
        {
            if (v.IsDevSession && v.ExpiresAtUtc.HasValue && v.ExpiresAtUtc.Value <= utcNow && _plugins.TryRemove(k, out _))
            {
                removed++;
            }
        }

        return ValueTask.FromResult(removed);
    }

    public ValueTask<(long MaxRevision, int ActiveOrDrainingCount)> GetRegistryRevisionWatermarkAsync(CancellationToken ct = default)
    {
        long maxRev = 0;
        int activeOrDraining = 0;
        foreach (PluginVersionRecord v in _plugins.Values)
        {
            if (v.Revision > maxRev)
            {
                maxRev = v.Revision;
            }

            if (v.State is PluginLifecycleState.Active or PluginLifecycleState.Draining)
            {
                activeOrDraining++;
            }
        }

        return ValueTask.FromResult((maxRev, activeOrDraining));
    }

    private static string PluginKey(SpiderVersionId id) => $"{id.PackageId}|{id.Version}|{id.ContentHash}";

    private sealed class TaskEntry(GlobalTaskId taskId, RunId runId, TaskSpec spec, TaskState state, AttemptEpoch epoch, DateTimeOffset createdAtUtc, DateTimeOffset updatedAtUtc)
    {
        public GlobalTaskId TaskId { get; } = taskId;
        public RunId RunId { get; } = runId;
        public TaskSpec Spec { get; } = spec;
        public TaskState State { get; set; } = state;
        public AttemptEpoch Epoch { get; set; } = epoch;
        public DateTimeOffset CreatedAtUtc { get; } = createdAtUtc;
        public DateTimeOffset UpdatedAtUtc { get; set; } = updatedAtUtc;
    }

    internal readonly record struct PluginVersionId(string PackageId, string Version, string ContentHash);
}
