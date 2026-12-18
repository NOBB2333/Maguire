namespace Maguire.Abstractions.Lifecycle;

/// <summary>
/// Cluster lifecycle states for a Worker node.
/// </summary>
public enum WorkerState
{
    /// <summary>
    /// Worker is registering capabilities and plugin versions before entering service.
    /// </summary>
    Joining = 0,

    /// <summary>
    /// Worker is healthy and eligible to claim and execute tasks.
    /// </summary>
    Active = 1,

    /// <summary>
    /// Worker stopped claiming new work and is draining active leases.
    /// </summary>
    Draining = 2,

    /// <summary>
    /// Worker completed graceful shutdown.
    /// </summary>
    Offline = 3,

    /// <summary>
    /// Worker missed heartbeat TTL and is fenced from cluster operations.
    /// </summary>
    Expired = 4,
}

/// <summary>
/// Deterministic lifecycle state machine for cluster Worker nodes.
/// </summary>
public static class WorkerStateMachine
{
    /// <summary>
    /// Determines whether transitioning from <paramref name="from"/> to <paramref name="to"/> is legal.
    /// </summary>
    /// <param name="from">Current worker state.</param>
    /// <param name="to">Target worker state.</param>
    /// <returns><see langword="true"/> if legal; otherwise <see langword="false"/>.</returns>
    public static bool CanTransition(WorkerState from, WorkerState to) =>
        (from, to) switch
        {
            (WorkerState.Joining, WorkerState.Active) => true,
            (WorkerState.Joining, WorkerState.Offline) => true,
            (WorkerState.Joining, WorkerState.Expired) => true,

            (WorkerState.Active, WorkerState.Draining) => true,
            (WorkerState.Active, WorkerState.Offline) => true,
            (WorkerState.Active, WorkerState.Expired) => true,

            (WorkerState.Draining, WorkerState.Offline) => true,
            (WorkerState.Draining, WorkerState.Expired) => true,

            (WorkerState.Offline, WorkerState.Joining) => true,
            (WorkerState.Expired, WorkerState.Joining) => true,

            _ => false,
        };

    /// <summary>
    /// Validates and returns <paramref name="to"/> if transitioning from <paramref name="from"/> is legal.
    /// </summary>
    /// <param name="from">Current worker state.</param>
    /// <param name="to">Target worker state.</param>
    /// <returns>The validated target state.</returns>
    public static WorkerState Transition(WorkerState from, WorkerState to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException($"Illegal WorkerState transition: {from} -> {to}.");
        }

        return to;
    }

    /// <summary>
    /// Determines whether a worker in <paramref name="state"/> is eligible to claim new work.
    /// </summary>
    /// <param name="state">The worker state.</param>
    /// <returns><see langword="true"/> if <see cref="WorkerState.Active"/>; otherwise <see langword="false"/>.</returns>
    public static bool CanAcceptWork(WorkerState state) => state == WorkerState.Active;
}
