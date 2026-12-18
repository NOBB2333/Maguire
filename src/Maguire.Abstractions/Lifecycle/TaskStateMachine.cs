using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Lifecycle;

/// <summary>
/// Authoritative lifecycle states for a durable logical Task.
/// </summary>
public enum TaskState
{
    /// <summary>
    /// Waiting on explicit upstream dependencies or paused barrier.
    /// </summary>
    Blocked = 0,

    /// <summary>
    /// Eligible for scheduling and Worker claim.
    /// </summary>
    Ready = 1,

    /// <summary>
    /// Claimed by a Worker with an active lease epoch.
    /// </summary>
    Leased = 2,

    /// <summary>
    /// Actively executing on a Worker.
    /// </summary>
    Running = 3,

    /// <summary>
    /// Completed and committed atomically (terminal).
    /// </summary>
    Succeeded = 4,

    /// <summary>
    /// Waiting for retry backoff due time.
    /// </summary>
    RetryWait = 5,

    /// <summary>
    /// Permanently failed or retry budget exhausted (terminal).
    /// </summary>
    Dead = 6,

    /// <summary>
    /// Cancelled before terminal commit (terminal).
    /// </summary>
    Cancelled = 7,
}

/// <summary>
/// Deterministic lifecycle state machine for durable Tasks enforcing claim epoch increments,
/// lease expiry recovery, and terminal fencing (R03).
/// </summary>
public static class TaskStateMachine
{
    /// <summary>
    /// Determines whether <paramref name="state"/> is a terminal Task state.
    /// </summary>
    /// <param name="state">The state to check.</param>
    /// <returns><see langword="true"/> if terminal; otherwise <see langword="false"/>.</returns>
    public static bool IsTerminal(TaskState state) =>
        state is TaskState.Succeeded or TaskState.Dead or TaskState.Cancelled;

    /// <summary>
    /// Determines whether transitioning from <paramref name="from"/> to <paramref name="to"/> is legal.
    /// </summary>
    /// <param name="from">The current state.</param>
    /// <param name="to">The target state.</param>
    /// <returns><see langword="true"/> if legal; otherwise <see langword="false"/>.</returns>
    public static bool CanTransition(TaskState from, TaskState to) =>
        (from, to) switch
        {
            (TaskState.Blocked, TaskState.Ready) => true,
            (TaskState.Blocked, TaskState.Cancelled) => true,

            (TaskState.Ready, TaskState.Leased) => true,
            (TaskState.Ready, TaskState.Cancelled) => true,

            (TaskState.Leased, TaskState.Running) => true,
            (TaskState.Leased, TaskState.Ready) => true,
            (TaskState.Leased, TaskState.Succeeded) => true,
            (TaskState.Leased, TaskState.RetryWait) => true,
            (TaskState.Leased, TaskState.Dead) => true,
            (TaskState.Leased, TaskState.Cancelled) => true,

            (TaskState.Running, TaskState.Succeeded) => true,
            (TaskState.Running, TaskState.RetryWait) => true,
            (TaskState.Running, TaskState.Dead) => true,
            (TaskState.Running, TaskState.Cancelled) => true,
            (TaskState.Running, TaskState.Ready) => true,

            (TaskState.RetryWait, TaskState.Ready) => true,
            (TaskState.RetryWait, TaskState.Cancelled) => true,

            _ => false,
        };

    /// <summary>
    /// Validates and returns <paramref name="to"/> if transitioning from <paramref name="from"/> is legal.
    /// </summary>
    /// <param name="from">The current state.</param>
    /// <param name="to">The target state.</param>
    /// <returns>The validated target state.</returns>
    public static TaskState Transition(TaskState from, TaskState to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException($"Illegal TaskState transition: {from} -> {to}.");
        }

        return to;
    }

    /// <summary>
    /// Claims a <see cref="TaskState.Ready"/> task into <see cref="TaskState.Leased"/> and increments its <see cref="AttemptEpoch"/>.
    /// </summary>
    /// <param name="currentState">Current task state (must be <see cref="TaskState.Ready"/>).</param>
    /// <param name="currentEpoch">Current attempt epoch.</param>
    /// <returns>The new state (<see cref="TaskState.Leased"/>) and incremented <see cref="AttemptEpoch"/>.</returns>
    public static (TaskState State, AttemptEpoch Epoch) Claim(TaskState currentState, AttemptEpoch currentEpoch)
    {
        if (currentState != TaskState.Ready)
        {
            throw new InvalidStateTransitionException($"Cannot claim task from state {currentState}; expected Ready.");
        }

        return (TaskState.Leased, currentEpoch.Next());
    }

    /// <summary>
    /// Recovers a task whose lease expired (<see cref="TaskState.Leased"/> or <see cref="TaskState.Running"/>) back to <see cref="TaskState.Ready"/>.
    /// </summary>
    /// <param name="currentState">Current task state.</param>
    /// <returns><see cref="TaskState.Ready"/>.</returns>
    public static TaskState RecoverExpiredLease(TaskState currentState)
    {
        if (currentState is not (TaskState.Leased or TaskState.Running))
        {
            throw new InvalidStateTransitionException(
                $"Cannot recover expired lease from state {currentState}; expected Leased or Running.");
        }

        return TaskState.Ready;
    }

    /// <summary>
    /// Validates whether a worker presenting <paramref name="commitEpoch"/> is authorized to commit an outcome
    /// against a task currently in <paramref name="currentState"/> with <paramref name="authoritativeEpoch"/> (R03).
    /// </summary>
    /// <param name="currentState">Authoritative task state.</param>
    /// <param name="authoritativeEpoch">Authoritative task attempt epoch.</param>
    /// <param name="commitEpoch">Attempt epoch presented by the committing worker.</param>
    /// <returns><see langword="true"/> if authorized; <see langword="false"/> if fenced or already terminal.</returns>
    public static bool CanCommit(TaskState currentState, AttemptEpoch authoritativeEpoch, AttemptEpoch commitEpoch) =>
        currentState is TaskState.Leased or TaskState.Running
        && authoritativeEpoch.ValidateFence(commitEpoch);

    /// <summary>
    /// Enforces terminal and attempt-epoch fencing for a commit, throwing <see cref="InvalidStateTransitionException"/> if fenced.
    /// </summary>
    /// <param name="currentState">Authoritative task state.</param>
    /// <param name="authoritativeEpoch">Authoritative task attempt epoch.</param>
    /// <param name="commitEpoch">Attempt epoch presented by the committing worker.</param>
    public static void EnsureCanCommit(TaskState currentState, AttemptEpoch authoritativeEpoch, AttemptEpoch commitEpoch)
    {
        if (IsTerminal(currentState))
        {
            throw new InvalidStateTransitionException(
                $"Task is already in terminal state {currentState}; commit fenced.");
        }

        if (currentState is not (TaskState.Leased or TaskState.Running))
        {
            throw new InvalidStateTransitionException(
                $"Task cannot be committed from state {currentState}; expected Leased or Running.");
        }

        if (!authoritativeEpoch.ValidateFence(commitEpoch))
        {
            throw new InvalidStateTransitionException(
                $"AttemptEpoch fence mismatch: authoritative={authoritativeEpoch.Value}, commit={commitEpoch.Value}.");
        }
    }
}
