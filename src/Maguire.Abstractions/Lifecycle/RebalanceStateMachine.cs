namespace Maguire.Abstractions.Lifecycle;

/// <summary>
/// Partition ownership rebalance phases matching <c>TECHNICAL-SPEC.md</c> §12.4.
/// </summary>
public enum RebalancePhase
{
    /// <summary>
    /// Partition is actively owned and serving claims.
    /// </summary>
    Active = 0,

    /// <summary>
    /// Graceful transfer initiated; stopping new grants on old owner.
    /// </summary>
    Draining = 1,

    /// <summary>
    /// Cursors and ready references checkpointed for transfer.
    /// </summary>
    Checkpointed = 2,

    /// <summary>
    /// Owner and incremented <c>OwnerEpoch</c> committed in authoritative store.
    /// </summary>
    OwnerTransferred = 3,

    /// <summary>
    /// Previous partition lease expired without graceful handoff.
    /// </summary>
    Expired = 4,

    /// <summary>
    /// Old owner fenced via monotonic <c>OwnerEpoch</c>.
    /// </summary>
    Fenced = 5,

    /// <summary>
    /// Recovering ready state and expired leases from L2 authoritative store.
    /// </summary>
    Recovering = 6,

    /// <summary>
    /// Rebalance operation was aborted or superseded by a newer owner epoch/incarnation.
    /// </summary>
    Aborted = 7,
}

/// <summary>
/// Deterministic state machine for partition ownership rebalance and forced failover (<c>TECHNICAL-SPEC.md</c> §12.4).
/// </summary>
public static class RebalanceStateMachine
{
    /// <summary>
    /// Determines whether transitioning from <paramref name="from"/> to <paramref name="to"/> is legal.
    /// </summary>
    /// <param name="from">Current rebalance phase.</param>
    /// <param name="to">Target rebalance phase.</param>
    /// <returns><see langword="true"/> if legal; otherwise <see langword="false"/>.</returns>
    public static bool CanTransition(RebalancePhase from, RebalancePhase to) =>
        (from, to) switch
        {
            // Graceful path: Active -> Draining -> Checkpointed -> OwnerTransferred -> Active
            (RebalancePhase.Active, RebalancePhase.Draining) => true,
            (RebalancePhase.Draining, RebalancePhase.Checkpointed) => true,
            (RebalancePhase.Checkpointed, RebalancePhase.OwnerTransferred) => true,
            (RebalancePhase.OwnerTransferred, RebalancePhase.Active) => true,

            // Forced recovery path: Active/Draining/Checkpointed -> Expired -> Fenced -> Recovering -> Active
            (RebalancePhase.Active, RebalancePhase.Expired) => true,
            (RebalancePhase.Draining, RebalancePhase.Expired) => true,
            (RebalancePhase.Checkpointed, RebalancePhase.Expired) => true,
            (RebalancePhase.Draining, RebalancePhase.Fenced) => true,
            (RebalancePhase.Checkpointed, RebalancePhase.Fenced) => true,
            (RebalancePhase.Expired, RebalancePhase.Fenced) => true,
            (RebalancePhase.Fenced, RebalancePhase.Recovering) => true,
            (RebalancePhase.Recovering, RebalancePhase.Active) => true,

            // Any non-aborted transfer may be aborted when superseded by a newer incarnation or epoch
            (not RebalancePhase.Aborted, RebalancePhase.Aborted) => true,

            _ => false,
        };

    /// <summary>
    /// Validates and returns <paramref name="to"/> if transitioning from <paramref name="from"/> is legal.
    /// </summary>
    /// <param name="from">Current rebalance phase.</param>
    /// <param name="to">Target rebalance phase.</param>
    /// <returns>The validated target phase.</returns>
    public static RebalancePhase Transition(RebalancePhase from, RebalancePhase to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException($"Illegal RebalancePhase transition: {from} -> {to}.");
        }

        return to;
    }
}
