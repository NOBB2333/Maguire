namespace Maguire.Abstractions.Lifecycle;

/// <summary>
/// Lifecycle states for a Spider plugin package version matching <c>06-PLUGIN-RUNTIME.md</c> §2.
/// </summary>
public enum PluginLifecycleState
{
    /// <summary>
    /// Artifact discovered on disk or registry.
    /// </summary>
    Discovered = 0,

    /// <summary>
    /// Manifest, signature, hash, and schema validated.
    /// </summary>
    Validated = 1,

    /// <summary>
    /// Validation failed (terminal).
    /// </summary>
    ValidationFailed = 2,

    /// <summary>
    /// Loaded into an isolated collectible <c>AssemblyLoadContext</c>.
    /// </summary>
    Loaded = 3,

    /// <summary>
    /// Assembly loading or registration initialization failed (terminal).
    /// </summary>
    LoadFailed = 4,

    /// <summary>
    /// Active and eligible for new Runs and Invocations.
    /// </summary>
    Active = 5,

    /// <summary>
    /// Frozen: stops new claims and preserves pending state/package for resume.
    /// </summary>
    Frozen = 6,

    /// <summary>
    /// Draining: rejects new Runs/Invocations while allowing accepted work and required child derivations to finish.
    /// </summary>
    Draining = 7,

    /// <summary>
    /// Cooperative unload initiated.
    /// </summary>
    Unloading = 8,

    /// <summary>
    /// Collectible ALC reclaimed cleanly; retained disk artifact may be reloaded on demand (<c>06-PLUGIN-RUNTIME.md</c> §2).
    /// </summary>
    Unloaded = 9,

    /// <summary>
    /// Cooperative unload failed (retained strong reference); may retry <see cref="Unloading"/> or quarantine worker.
    /// </summary>
    UnloadFailed = 10,
}

/// <summary>
/// Deterministic lifecycle state machine for Spider plugin packages (<c>06-PLUGIN-RUNTIME.md</c> §2).
/// </summary>
public static class PluginStateMachine
{
    /// <summary>
    /// Determines whether <paramref name="state"/> is a terminal plugin lifecycle state.
    /// <see cref="PluginLifecycleState.Unloaded"/> is not terminal because retained artifacts may be reloaded on demand (<c>06-PLUGIN-RUNTIME.md</c> §2).
    /// </summary>
    /// <param name="state">The state to check.</param>
    /// <returns><see langword="true"/> if terminal; otherwise <see langword="false"/>.</returns>
    public static bool IsTerminal(PluginLifecycleState state) =>
        state is PluginLifecycleState.ValidationFailed or PluginLifecycleState.LoadFailed;

    /// <summary>
    /// Determines whether transitioning from <paramref name="from"/> to <paramref name="to"/> is legal.
    /// </summary>
    /// <param name="from">Current plugin lifecycle state.</param>
    /// <param name="to">Target plugin lifecycle state.</param>
    /// <returns><see langword="true"/> if legal; otherwise <see langword="false"/>.</returns>
    public static bool CanTransition(PluginLifecycleState from, PluginLifecycleState to) =>
        (from, to) switch
        {
            (PluginLifecycleState.Discovered, PluginLifecycleState.Validated) => true,
            (PluginLifecycleState.Discovered, PluginLifecycleState.ValidationFailed) => true,

            (PluginLifecycleState.Validated, PluginLifecycleState.Loaded) => true,
            (PluginLifecycleState.Validated, PluginLifecycleState.LoadFailed) => true,

            (PluginLifecycleState.Loaded, PluginLifecycleState.Active) => true,
            (PluginLifecycleState.Loaded, PluginLifecycleState.Unloading) => true,

            (PluginLifecycleState.Active, PluginLifecycleState.Frozen) => true,
            (PluginLifecycleState.Active, PluginLifecycleState.Draining) => true,

            (PluginLifecycleState.Frozen, PluginLifecycleState.Active) => true,
            (PluginLifecycleState.Frozen, PluginLifecycleState.Draining) => true,
            (PluginLifecycleState.Frozen, PluginLifecycleState.Unloading) => true,

            (PluginLifecycleState.Draining, PluginLifecycleState.Unloading) => true,

            (PluginLifecycleState.Unloading, PluginLifecycleState.Unloaded) => true,
            (PluginLifecycleState.Unloading, PluginLifecycleState.UnloadFailed) => true,

            (PluginLifecycleState.UnloadFailed, PluginLifecycleState.Unloading) => true,

            (PluginLifecycleState.Unloaded, PluginLifecycleState.Loaded) => true,
            (PluginLifecycleState.Unloaded, PluginLifecycleState.LoadFailed) => true,

            _ => false,
        };

    /// <summary>
    /// Validates and returns <paramref name="to"/> if transitioning from <paramref name="from"/> is legal.
    /// </summary>
    /// <param name="from">Current plugin lifecycle state.</param>
    /// <param name="to">Target plugin lifecycle state.</param>
    /// <returns>The validated target state.</returns>
    public static PluginLifecycleState Transition(PluginLifecycleState from, PluginLifecycleState to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException($"Illegal PluginLifecycleState transition: {from} -> {to}.");
        }

        return to;
    }
}
