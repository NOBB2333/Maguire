using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;

namespace Maguire.Cluster;

/// <summary>
/// Orchestrates graceful (<c>Active → Draining → Checkpointed → OwnerTransferred → Active</c>)
/// and forced (<c>Expired → Fenced → Recovering → Active</c>) partition ownership transfers
/// backed by durable <c>cluster.rebalance</c> journal recovery (<c>TECHNICAL-SPEC.md</c> §12.4, <c>R15</c>).
/// </summary>
public sealed class RebalanceCoordinator
{
    private readonly IClusterRebalanceStore _store;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new <see cref="RebalanceCoordinator"/>.
    /// </summary>
    public RebalanceCoordinator(IClusterRebalanceStore store, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        _store = store;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Executes a graceful partition handoff from <paramref name="oldOwner"/> to <paramref name="newOwner"/>
    /// with optional fault injection hook invoked before each durable phase transition.
    /// </summary>
    public async ValueTask<RebalanceOperationRecord> ExecuteGracefulTransferAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId oldOwner,
        WorkerId newOwner,
        OwnerEpoch oldEpoch,
        string checkpointJson,
        TimeSpan leaseDuration,
        Func<RebalancePhase, ValueTask>? beforeTransition = null,
        CancellationToken ct = default,
        long sourceIncarnation = 0,
        long targetIncarnation = 0)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        ArgumentException.ThrowIfNullOrWhiteSpace(checkpointJson);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);

        OwnerEpoch newEpoch = oldEpoch.Next();
        RebalanceOperationRecord op = new(
            operationId.Trim(),
            partitionId,
            oldOwner,
            newOwner,
            oldEpoch,
            newEpoch,
            RebalancePhase.Active,
            CheckpointJson: null,
            _timeProvider.GetUtcNow().ToUniversalTime(),
            SourceIncarnation: sourceIncarnation,
            SourceEpoch: oldEpoch.Value,
            TargetIncarnation: targetIncarnation);

        op = await _store.BeginRebalanceAsync(op, ct).ConfigureAwait(false);
        return await DriveGracefulFromPhaseAsync(op, checkpointJson, leaseDuration, beforeTransition, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes a forced crash takeover (<c>Expired → Fenced → Recovering → Active</c>)
    /// with optional fault injection hook invoked before each durable phase transition.
    /// </summary>
    public async ValueTask<RebalanceOperationRecord> ExecuteForcedTakeoverAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId? oldOwner,
        WorkerId newOwner,
        OwnerEpoch oldEpoch,
        TimeSpan leaseDuration,
        Func<RebalancePhase, ValueTask>? beforeTransition = null,
        CancellationToken ct = default,
        long sourceIncarnation = 0,
        long targetIncarnation = 0)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);

        OwnerEpoch newEpoch = oldEpoch.Next();
        RebalanceOperationRecord op = new(
            operationId.Trim(),
            partitionId,
            oldOwner,
            newOwner,
            oldEpoch,
            newEpoch,
            RebalancePhase.Active,
            CheckpointJson: null,
            _timeProvider.GetUtcNow().ToUniversalTime(),
            SourceIncarnation: sourceIncarnation,
            SourceEpoch: oldEpoch.Value,
            TargetIncarnation: targetIncarnation);

        op = await _store.BeginRebalanceAsync(op, ct).ConfigureAwait(false);
        return await DriveForcedFromPhaseAsync(op, leaseDuration, beforeTransition, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Recovers and replays all interrupted <c>cluster.rebalance</c> journal entries left by a crashed coordinator
    /// until each reaches <see cref="RebalancePhase.Active"/> with monotonic <c>new_epoch</c>
    /// or is cleanly marked <see cref="RebalancePhase.Aborted"/> when superseded.
    /// </summary>
    public async ValueTask<IReadOnlyList<RebalanceOperationRecord>> RecoverPendingRebalancesAsync(
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        IReadOnlyList<RebalanceOperationRecord> pending = await _store.ListPendingRebalancesAsync(ct).ConfigureAwait(false);
        List<RebalanceOperationRecord> completed = new(pending.Count);

        foreach (RebalanceOperationRecord op in pending)
        {
            if (op.Phase == RebalancePhase.Aborted)
            {
                continue;
            }

            try
            {
                RebalanceOperationRecord finished = op.Phase switch
                {
                    RebalancePhase.Active =>
                        await DriveForcedFromPhaseAsync(op, leaseDuration, null, ct).ConfigureAwait(false),
                    RebalancePhase.Draining or RebalancePhase.Checkpointed or RebalancePhase.OwnerTransferred =>
                        await DriveGracefulFromPhaseAsync(op, op.CheckpointJson ?? "{}", leaseDuration, null, ct).ConfigureAwait(false),
                    RebalancePhase.Expired or RebalancePhase.Fenced or RebalancePhase.Recovering =>
                        await DriveForcedFromPhaseAsync(op, leaseDuration, null, ct).ConfigureAwait(false),
                    _ => op,
                };

                completed.Add(finished);
            }
            catch (InvalidStateTransitionException)
            {
                RebalanceOperationRecord? latest = await _store.GetRebalanceAsync(op.OperationId, ct).ConfigureAwait(false);
                if (latest is { Phase: RebalancePhase.Aborted })
                {
                    completed.Add(latest);
                    continue;
                }

                throw;
            }
        }

        return completed;
    }

    private async ValueTask<RebalanceOperationRecord> DriveGracefulFromPhaseAsync(
        RebalanceOperationRecord op,
        string checkpointJson,
        TimeSpan leaseDuration,
        Func<RebalancePhase, ValueTask>? beforeTransition,
        CancellationToken ct)
    {
        if (op.Phase == RebalancePhase.Active)
        {
            if (beforeTransition is not null)
            {
                await beforeTransition(RebalancePhase.Draining).ConfigureAwait(false);
            }

            op = await _store.AdvanceRebalanceAsync(
                op.OperationId,
                RebalancePhase.Active,
                RebalancePhase.Draining,
                op.CheckpointJson,
                expectedEpoch: op.OldEpoch,
                ct: ct).ConfigureAwait(false);
        }

        if (op.Phase == RebalancePhase.Draining)
        {
            if (beforeTransition is not null)
            {
                await beforeTransition(RebalancePhase.Checkpointed).ConfigureAwait(false);
            }

            op = await _store.AdvanceRebalanceAsync(
                op.OperationId,
                RebalancePhase.Draining,
                RebalancePhase.Checkpointed,
                checkpointJson,
                expectedEpoch: op.OldEpoch,
                ct: ct).ConfigureAwait(false);
        }

        if (op.Phase == RebalancePhase.Checkpointed)
        {
            if (beforeTransition is not null)
            {
                await beforeTransition(RebalancePhase.OwnerTransferred).ConfigureAwait(false);
            }

            op = await _store.AdvanceRebalanceAsync(
                op.OperationId,
                RebalancePhase.Checkpointed,
                RebalancePhase.OwnerTransferred,
                op.CheckpointJson ?? checkpointJson,
                committedOwner: op.NewOwner,
                expectedEpoch: op.OldEpoch,
                newEpoch: op.NewEpoch,
                leaseDuration: leaseDuration,
                ct: ct).ConfigureAwait(false);
        }

        if (op.Phase == RebalancePhase.OwnerTransferred)
        {
            if (beforeTransition is not null)
            {
                await beforeTransition(RebalancePhase.Active).ConfigureAwait(false);
            }

            op = await _store.AdvanceRebalanceAsync(
                op.OperationId,
                RebalancePhase.OwnerTransferred,
                RebalancePhase.Active,
                op.CheckpointJson ?? checkpointJson,
                committedOwner: op.NewOwner,
                expectedEpoch: op.NewEpoch,
                newEpoch: op.NewEpoch,
                leaseDuration: leaseDuration,
                ct: ct).ConfigureAwait(false);
        }

        return op;
    }

    private async ValueTask<RebalanceOperationRecord> DriveForcedFromPhaseAsync(
        RebalanceOperationRecord op,
        TimeSpan leaseDuration,
        Func<RebalancePhase, ValueTask>? beforeTransition,
        CancellationToken ct)
    {
        if (op.Phase is RebalancePhase.Active or RebalancePhase.Draining or RebalancePhase.Checkpointed)
        {
            if (beforeTransition is not null)
            {
                await beforeTransition(RebalancePhase.Expired).ConfigureAwait(false);
            }

            op = await _store.AdvanceRebalanceAsync(
                op.OperationId,
                op.Phase,
                RebalancePhase.Expired,
                op.CheckpointJson,
                expectedEpoch: op.OldEpoch,
                ct: ct).ConfigureAwait(false);
        }

        if (op.Phase == RebalancePhase.Expired)
        {
            if (beforeTransition is not null)
            {
                await beforeTransition(RebalancePhase.Fenced).ConfigureAwait(false);
            }

            op = await _store.AdvanceRebalanceAsync(
                op.OperationId,
                RebalancePhase.Expired,
                RebalancePhase.Fenced,
                op.CheckpointJson,
                committedOwner: op.NewOwner,
                expectedEpoch: op.OldEpoch,
                newEpoch: op.NewEpoch,
                leaseDuration: leaseDuration,
                ct: ct).ConfigureAwait(false);
        }

        if (op.Phase == RebalancePhase.Fenced)
        {
            if (beforeTransition is not null)
            {
                await beforeTransition(RebalancePhase.Recovering).ConfigureAwait(false);
            }

            op = await _store.AdvanceRebalanceAsync(
                op.OperationId,
                RebalancePhase.Fenced,
                RebalancePhase.Recovering,
                op.CheckpointJson,
                expectedEpoch: op.NewEpoch,
                ct: ct).ConfigureAwait(false);
        }

        if (op.Phase == RebalancePhase.Recovering)
        {
            if (beforeTransition is not null)
            {
                await beforeTransition(RebalancePhase.Active).ConfigureAwait(false);
            }

            op = await _store.AdvanceRebalanceAsync(
                op.OperationId,
                RebalancePhase.Recovering,
                RebalancePhase.Active,
                op.CheckpointJson,
                committedOwner: op.NewOwner,
                expectedEpoch: op.NewEpoch,
                newEpoch: op.NewEpoch,
                leaseDuration: leaseDuration,
                ct: ct).ConfigureAwait(false);
        }

        return op;
    }
}
