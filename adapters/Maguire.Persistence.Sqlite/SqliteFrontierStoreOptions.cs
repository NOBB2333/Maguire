namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Configuration options for <see cref="SqliteFrontierStore"/>.
/// </summary>
public sealed class SqliteFrontierStoreOptions
{
    /// <summary>
    /// Gets the number of logical partitions used to route submitted tasks (defaults to <c>1</c>).
    /// </summary>
    public int PartitionCount { get; init; } = 1;

    /// <summary>
    /// Gets the <see cref="System.TimeProvider"/> used for timestamps and lease deadlines.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>
    /// Optional fault-injection hook invoked inside write transactions immediately before commit.
    /// </summary>
    internal Func<string, ValueTask>? BeforeCommitHook { get; set; }
}
