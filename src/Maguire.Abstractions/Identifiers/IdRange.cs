namespace Maguire.Abstractions.Identifiers;

/// <summary>
/// Contiguous half-open positive 64-bit ID range <c>[StartInclusive, EndExclusive)</c> allocated by Hi/Lo block allocators.
/// </summary>
public readonly record struct IdRange
{
    /// <summary>
    /// Initializes a new <see cref="IdRange"/>.
    /// </summary>
    /// <param name="startInclusive">Inclusive positive starting ID.</param>
    /// <param name="endExclusive">Exclusive ending ID strictly greater than <paramref name="startInclusive"/>.</param>
    public IdRange(long startInclusive, long endExclusive)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(startInclusive);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(endExclusive, startInclusive);
        StartInclusive = startInclusive;
        EndExclusive = endExclusive;
    }

    /// <summary>
    /// Gets the inclusive starting identifier.
    /// </summary>
    public long StartInclusive { get; }

    /// <summary>
    /// Gets the exclusive ending identifier.
    /// </summary>
    public long EndExclusive { get; }

    /// <summary>
    /// Gets the number of identifiers contained in this range.
    /// </summary>
    public long Count => EndExclusive - StartInclusive;

    /// <summary>
    /// Determines whether <paramref name="id"/> falls within this range.
    /// </summary>
    /// <param name="id">The identifier to test.</param>
    /// <returns><see langword="true"/> if contained; otherwise <see langword="false"/>.</returns>
    public bool Contains(long id) => id >= StartInclusive && id < EndExclusive;
}

/// <summary>
/// Port for allocating monotonic non-overlapping 64-bit identifier ranges and single IDs.
/// </summary>
public interface IIdAllocator
{
    /// <summary>
    /// Allocates a contiguous non-overlapping block of identifiers in <paramref name="namespace"/>.
    /// </summary>
    /// <param name="namespace">Logical ID namespace (e.g., <c>task</c>, <c>run</c>, <c>event</c>).</param>
    /// <param name="blockSize">Positive number of IDs to reserve.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The allocated <see cref="IdRange"/>.</returns>
    ValueTask<IdRange> AllocateRangeAsync(string @namespace, int blockSize, CancellationToken ct = default);

    /// <summary>
    /// Allocates the next available positive 64-bit identifier in <paramref name="namespace"/>.
    /// </summary>
    /// <param name="namespace">Logical ID namespace.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The allocated positive 64-bit identifier.</returns>
    ValueTask<long> NextIdAsync(string @namespace, CancellationToken ct = default);
}
