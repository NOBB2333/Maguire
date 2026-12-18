namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Configuration options for <see cref="PostgresFrontierStore"/>.
/// </summary>
public sealed class PostgresFrontierStoreOptions
{
    /// <summary>
    /// Gets the number of logical partitions used to route submitted tasks (defaults to <c>1</c>).
    /// </summary>
    public int PartitionCount { get; init; } = 1;

    /// <summary>
    /// Gets the durable Hi/Lo block size reserved per <c>runtime.id_allocator</c> roundtrip (defaults to <c>1024</c>).
    /// </summary>
    public int HiLoBlockSize { get; init; } = 1024;

    /// <summary>
    /// Gets the batch size threshold at or above which <see cref="PostgresFrontierStore"/> uses binary
    /// <c>COPY</c> into a temporary staging table followed by SQL merge (defaults to <c>64</c>).
    /// </summary>
    public int CopyThreshold { get; init; } = 64;

    /// <summary>
    /// Optional fault-injection hook invoked inside write transactions immediately before commit.
    /// </summary>
    internal Func<string, ValueTask>? BeforeCommitHook { get; set; }
}
