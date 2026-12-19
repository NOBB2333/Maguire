using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Lifecycle;

/// <summary>
/// Authoritative lifecycle states for a collection Run.
/// </summary>
public enum RunState
{
    /// <summary>
    /// Run created but not yet started.
    /// </summary>
    Created = 0,

    /// <summary>
    /// Run is actively scheduling and executing tasks.
    /// </summary>
    Running = 1,

    /// <summary>
    /// Pause command accepted; draining or fencing in-flight tasks before entering <see cref="Paused"/>.
    /// </summary>
    Pausing = 2,

    /// <summary>
    /// Pause barrier has completed across all target partitions.
    /// </summary>
    Paused = 3,

    /// <summary>
    /// Cancellation command accepted; hard-fencing new claims and awaiting barrier completion.
    /// </summary>
    Cancelling = 4,

    /// <summary>
    /// Run cancelled (terminal).
    /// </summary>
    Cancelled = 5,

    /// <summary>
    /// Run sealed and completed with zero failed tasks (terminal).
    /// </summary>
    Succeeded = 6,

    /// <summary>
    /// Run sealed and completed according to terminal failure policy with partial errors (terminal).
    /// </summary>
    CompletedWithErrors = 7,

    /// <summary>
    /// Run terminated due to fatal failure (terminal).
    /// </summary>
    Failed = 8,
}

/// <summary>
/// Pause barrier semantics when transitioning a Run from <see cref="RunState.Running"/> to <see cref="RunState.Paused"/>.
/// </summary>
public enum PauseMode
{
    /// <summary>
    /// Stops new claims while allowing active leases to complete and commit pending child tasks in paused state.
    /// </summary>
    Drain = 0,

    /// <summary>
    /// Explicitly cancels or releases active leases and fences stale epoch commits immediately.
    /// </summary>
    HardPause = 1,
}

/// <summary>
/// Immutable snapshot of Run lifecycle state, generation, and command revision.
/// </summary>
/// <param name="State">The current Run lifecycle state.</param>
/// <param name="Generation">The monotonic Run generation (<c>&gt;= 1</c>).</param>
/// <param name="CommandRevision">The latest applied command revision.</param>
/// <param name="ActivePauseMode">The active pause mode when pausing or paused, otherwise <see langword="null"/>.</param>
public sealed record RunLifecycleSnapshot(
    RunState State,
    RunGeneration Generation,
    CommandRevision CommandRevision,
    PauseMode? ActivePauseMode = null);

/// <summary>
/// Deterministic lifecycle state machine for Runs enforcing terminal finality, <see cref="RunGeneration"/>
/// increment on <see cref="RunState.Paused"/> -&gt; <see cref="RunState.Running"/> resume, and monotonic <see cref="CommandRevision"/>.
/// </summary>
public static class RunStateMachine
{
    /// <summary>
    /// Determines whether <paramref name="state"/> is a terminal Run state.
    /// </summary>
    /// <param name="state">The state to check.</param>
    /// <returns><see langword="true"/> if terminal; otherwise <see langword="false"/>.</returns>
    public static bool IsTerminal(RunState state) =>
        state is RunState.Cancelled or RunState.Succeeded or RunState.CompletedWithErrors or RunState.Failed;

    /// <summary>
    /// Determines whether transitioning from <paramref name="from"/> to <paramref name="to"/> is permitted.
    /// </summary>
    /// <param name="from">The current state.</param>
    /// <param name="to">The target state.</param>
    /// <returns><see langword="true"/> if the transition is legal; otherwise <see langword="false"/>.</returns>
    public static bool CanTransition(RunState from, RunState to) =>
        (from, to) switch
        {
            (RunState.Created, RunState.Running) => true,
            (RunState.Created, RunState.Cancelling) => true,
            (RunState.Created, RunState.Failed) => true,

            (RunState.Running, RunState.Pausing) => true,
            (RunState.Running, RunState.Cancelling) => true,
            (RunState.Running, RunState.Succeeded) => true,
            (RunState.Running, RunState.CompletedWithErrors) => true,
            (RunState.Running, RunState.Failed) => true,

            (RunState.Pausing, RunState.Paused) => true,
            (RunState.Pausing, RunState.Cancelling) => true,
            (RunState.Pausing, RunState.Succeeded) => true,
            (RunState.Pausing, RunState.CompletedWithErrors) => true,
            (RunState.Pausing, RunState.Failed) => true,

            (RunState.Paused, RunState.Running) => true,
            (RunState.Paused, RunState.Cancelling) => true,
            (RunState.Paused, RunState.Failed) => true,

            (RunState.Cancelling, RunState.Cancelled) => true,
            (RunState.Cancelling, RunState.Failed) => true,

            _ => false,
        };

    /// <summary>
    /// Validates and returns <paramref name="to"/> if transitioning from <paramref name="from"/> is legal.
    /// </summary>
    /// <param name="from">The current state.</param>
    /// <param name="to">The target state.</param>
    /// <returns>The validated target state.</returns>
    public static RunState Transition(RunState from, RunState to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException($"Illegal RunState transition: {from} -> {to}.");
        }

        return to;
    }

    /// <summary>
    /// Applies a full Run lifecycle transition with <see cref="CommandRevision"/> monotonicity and
    /// <see cref="RunGeneration"/> increment on resume (<see cref="RunState.Paused"/> -&gt; <see cref="RunState.Running"/>).
    /// </summary>
    /// <param name="current">The current Run lifecycle snapshot.</param>
    /// <param name="targetState">The requested target state.</param>
    /// <param name="incomingRevision">The strictly greater command revision.</param>
    /// <param name="pauseMode">Pause mode required when transitioning to <see cref="RunState.Pausing"/>.</param>
    /// <returns>The updated <see cref="RunLifecycleSnapshot"/>.</returns>
    public static RunLifecycleSnapshot ApplyTransition(
        RunLifecycleSnapshot current,
        RunState targetState,
        CommandRevision incomingRevision,
        PauseMode? pauseMode = null)
    {
        ArgumentNullException.ThrowIfNull(current);

        if (incomingRevision.Value <= current.CommandRevision.Value)
        {
            throw new InvalidStateTransitionException(
                $"Stale or non-monotonic CommandRevision: incoming={incomingRevision.Value}, current={current.CommandRevision.Value}.");
        }

        RunState validated = Transition(current.State, targetState);
        RunGeneration nextGeneration = (current.State, validated) switch
        {
            (RunState.Paused, RunState.Running) => current.Generation.Next(),
            _ => current.Generation,
        };

        PauseMode? nextPauseMode = validated switch
        {
            RunState.Pausing => pauseMode ?? PauseMode.Drain,
            RunState.Paused => current.ActivePauseMode ?? pauseMode ?? PauseMode.Drain,
            _ => null,
        };

        return new RunLifecycleSnapshot(validated, nextGeneration, incomingRevision, nextPauseMode);
    }
}
