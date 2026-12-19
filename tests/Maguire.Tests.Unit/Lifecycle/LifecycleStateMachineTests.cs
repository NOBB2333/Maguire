using FsCheck;
using FsCheck.Xunit;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Xunit;

namespace Maguire.Tests.Unit.Lifecycle;

public sealed class LifecycleStateMachineTests
{
    [Fact]
    public void RunStateMachine_Enforces_Valid_Transitions_Generation_And_CommandRevision()
    {
        RunLifecycleSnapshot created = new(RunState.Created, RunGeneration.Initial, CommandRevision.Zero);

        RunLifecycleSnapshot running = RunStateMachine.ApplyTransition(created, RunState.Running, new CommandRevision(1));
        Assert.Equal(RunState.Running, running.State);
        Assert.Equal(1, running.Generation.Value);

        RunLifecycleSnapshot pausing = RunStateMachine.ApplyTransition(running, RunState.Pausing, new CommandRevision(2), PauseMode.Drain);
        Assert.Equal(RunState.Pausing, pausing.State);
        Assert.Equal(PauseMode.Drain, pausing.ActivePauseMode);

        RunLifecycleSnapshot paused = RunStateMachine.ApplyTransition(pausing, RunState.Paused, new CommandRevision(3));
        Assert.Equal(RunState.Paused, paused.State);
        Assert.Equal(1, paused.Generation.Value);

        // Resume increments RunGeneration
        RunLifecycleSnapshot resumed = RunStateMachine.ApplyTransition(paused, RunState.Running, new CommandRevision(4));
        Assert.Equal(RunState.Running, resumed.State);
        Assert.Equal(2, resumed.Generation.Value);
        Assert.Null(resumed.ActivePauseMode);

        // Stale or equal CommandRevision rejected
        Assert.Throws<InvalidStateTransitionException>(() =>
            RunStateMachine.ApplyTransition(resumed, RunState.Pausing, new CommandRevision(4), PauseMode.HardPause));
        Assert.Throws<InvalidStateTransitionException>(() =>
            RunStateMachine.ApplyTransition(resumed, RunState.Pausing, new CommandRevision(2), PauseMode.HardPause));

        // Illegal skip Paused -> Succeeded rejected
        Assert.Throws<InvalidStateTransitionException>(() =>
            RunStateMachine.ApplyTransition(paused, RunState.Succeeded, new CommandRevision(5)));

        // Terminal states reject all further transitions
        RunLifecycleSnapshot succeeded = RunStateMachine.ApplyTransition(resumed, RunState.Succeeded, new CommandRevision(5));
        Assert.True(RunStateMachine.IsTerminal(succeeded.State));
        foreach (RunState target in Enum.GetValues<RunState>())
        {
            Assert.False(RunStateMachine.CanTransition(succeeded.State, target));
        }
    }

    [Fact]
    public void TaskStateMachine_Enforces_ClaimEpoch_Recovery_And_Terminal_Fencing_R03()
    {
        AttemptEpoch epoch = AttemptEpoch.Zero;

        (TaskState claimedState, AttemptEpoch epoch1) = TaskStateMachine.Claim(TaskState.Ready, epoch);
        Assert.Equal(TaskState.Leased, claimedState);
        Assert.Equal(1, epoch1.Value);

        TaskState running = TaskStateMachine.Transition(claimedState, TaskState.Running);
        Assert.True(TaskStateMachine.CanCommit(running, epoch1, epoch1));

        // Lease expires -> recovers to Ready, preserving epoch1 until next Claim increments to epoch2
        TaskState recovered = TaskStateMachine.RecoverExpiredLease(running);
        Assert.Equal(TaskState.Ready, recovered);
        Assert.False(TaskStateMachine.CanCommit(recovered, epoch1, epoch1));

        (TaskState reclaimedState, AttemptEpoch epoch2) = TaskStateMachine.Claim(recovered, epoch1);
        Assert.Equal(TaskState.Leased, reclaimedState);
        Assert.Equal(2, epoch2.Value);

        // Old worker with epoch1 MUST be fenced out (R03)
        Assert.False(TaskStateMachine.CanCommit(reclaimedState, epoch2, epoch1));
        Assert.Throws<InvalidStateTransitionException>(() =>
            TaskStateMachine.EnsureCanCommit(reclaimedState, epoch2, epoch1));

        // New worker with epoch2 commits Succeeded
        TaskStateMachine.EnsureCanCommit(reclaimedState, epoch2, epoch2);
        TaskState terminal = TaskStateMachine.Transition(reclaimedState, TaskState.Succeeded);
        Assert.True(TaskStateMachine.IsTerminal(terminal));
        Assert.False(TaskStateMachine.CanCommit(terminal, epoch2, epoch2));
        Assert.Throws<InvalidStateTransitionException>(() =>
            TaskStateMachine.EnsureCanCommit(terminal, epoch2, epoch2));
    }

    [Fact]
    public void Worker_Plugin_And_Rebalance_StateMachines_Enforce_Spec_Transitions()
    {
        // WorkerStateMachine
        Assert.False(WorkerStateMachine.CanAcceptWork(WorkerState.Joining));
        Assert.True(WorkerStateMachine.CanAcceptWork(WorkerState.Active));
        Assert.False(WorkerStateMachine.CanAcceptWork(WorkerState.Draining));
        Assert.Equal(WorkerState.Draining, WorkerStateMachine.Transition(WorkerState.Active, WorkerState.Draining));
        Assert.Equal(WorkerState.Offline, WorkerStateMachine.Transition(WorkerState.Draining, WorkerState.Offline));
        Assert.Equal(WorkerState.Joining, WorkerStateMachine.Transition(WorkerState.Expired, WorkerState.Joining));
        Assert.Throws<InvalidStateTransitionException>(() =>
            WorkerStateMachine.Transition(WorkerState.Offline, WorkerState.Active));

        // PluginStateMachine (06-PLUGIN-RUNTIME.md §2)
        PluginLifecycleState p = PluginLifecycleState.Discovered;
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Validated);
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Loaded);
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Active);
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Frozen);
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Active);
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Draining);
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Unloading);
        p = PluginStateMachine.Transition(p, PluginLifecycleState.UnloadFailed);
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Unloading);
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Unloaded);
        Assert.False(PluginStateMachine.IsTerminal(p));
        Assert.True(PluginStateMachine.IsTerminal(PluginLifecycleState.ValidationFailed));
        Assert.True(PluginStateMachine.IsTerminal(PluginLifecycleState.LoadFailed));
        Assert.Throws<InvalidStateTransitionException>(() =>
            PluginStateMachine.Transition(PluginLifecycleState.Unloaded, PluginLifecycleState.Active));
        p = PluginStateMachine.Transition(p, PluginLifecycleState.Loaded);
        Assert.Equal(PluginLifecycleState.Loaded, p);

        // RebalanceStateMachine (TECHNICAL-SPEC.md §12.4)
        RebalancePhase g = RebalancePhase.Active;
        g = RebalanceStateMachine.Transition(g, RebalancePhase.Draining);
        g = RebalanceStateMachine.Transition(g, RebalancePhase.Checkpointed);
        g = RebalanceStateMachine.Transition(g, RebalancePhase.OwnerTransferred);
        g = RebalanceStateMachine.Transition(g, RebalancePhase.Active);
        Assert.Equal(RebalancePhase.Active, g);

        RebalancePhase f = RebalancePhase.Active;
        f = RebalanceStateMachine.Transition(f, RebalancePhase.Expired);
        f = RebalanceStateMachine.Transition(f, RebalancePhase.Fenced);
        f = RebalanceStateMachine.Transition(f, RebalancePhase.Recovering);
        f = RebalanceStateMachine.Transition(f, RebalancePhase.Active);
        Assert.Equal(RebalancePhase.Active, f);
        Assert.Throws<InvalidStateTransitionException>(() =>
            RebalanceStateMachine.Transition(RebalancePhase.Active, RebalancePhase.OwnerTransferred));
    }

    [Property(MaxTest = 200)]
    public bool Random_RunStateMachine_Walks_Preserve_Terminal_Finality_And_Generation_Invariants(NonNegativeInt[] steps)
    {
        RunState[] allStates = Enum.GetValues<RunState>();
        RunLifecycleSnapshot current = new(RunState.Created, RunGeneration.Initial, CommandRevision.Zero);
        long rev = 0;

        foreach (NonNegativeInt step in steps)
        {
            RunState candidate = allStates[step.Get % allStates.Length];
            bool expectedLegal = RunStateMachine.CanTransition(current.State, candidate);
            if (!expectedLegal)
            {
                if (RunStateMachine.IsTerminal(current.State))
                {
                    return true;
                }

                continue;
            }

            long prevGen = current.Generation.Value;
            RunState prevState = current.State;
            current = RunStateMachine.ApplyTransition(current, candidate, new CommandRevision(++rev), PauseMode.Drain);

            if (prevState == RunState.Paused && current.State == RunState.Running)
            {
                if (current.Generation.Value != prevGen + 1)
                {
                    return false;
                }
            }
            else if (current.Generation.Value != prevGen)
            {
                return false;
            }
        }

        return true;
    }

    [Property(MaxTest = 200)]
    public bool Random_TaskStateMachine_Walks_Maintain_Monotonic_Epoch_And_Terminal_Fencing(NonNegativeInt[] steps)
    {
        TaskState state = TaskState.Ready;
        AttemptEpoch epoch = AttemptEpoch.Zero;
        AttemptEpoch? previousStaleEpoch = null;

        foreach (NonNegativeInt step in steps)
        {
            if (TaskStateMachine.IsTerminal(state))
            {
                return !TaskStateMachine.CanCommit(state, epoch, epoch);
            }

            int op = step.Get % 4;
            if (op == 0 && state == TaskState.Ready)
            {
                (state, epoch) = TaskStateMachine.Claim(state, epoch);
                if (previousStaleEpoch is { } stale && TaskStateMachine.CanCommit(state, epoch, stale))
                {
                    return false;
                }
            }
            else if (op == 1 && state == TaskState.Leased)
            {
                state = TaskStateMachine.Transition(state, TaskState.Running);
            }
            else if (op == 2 && state is TaskState.Leased or TaskState.Running)
            {
                previousStaleEpoch = epoch;
                state = TaskStateMachine.RecoverExpiredLease(state);
            }
            else if (op == 3 && state == TaskState.Running)
            {
                state = TaskStateMachine.Transition(state, TaskState.Succeeded);
            }
        }

        return true;
    }
}
