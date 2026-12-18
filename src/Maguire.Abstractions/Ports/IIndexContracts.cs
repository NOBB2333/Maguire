using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Exact semantic deduplication key index port (<c>TECHNICAL-SPEC.md</c> §6.3).
/// </summary>
public interface IExactKeyIndex
{
    /// <summary>
    /// Checks whether <paramref name="key"/> exists using full canonical byte comparison.
    /// </summary>
    ValueTask<bool> ContainsAsync(DedupKey key, CancellationToken ct = default);

    /// <summary>
    /// Atomically inserts <paramref name="key"/> mapped to <paramref name="taskId"/> if absent.
    /// </summary>
    ValueTask<bool> TryAddAsync(DedupKey key, GlobalTaskId taskId, CancellationToken ct = default);

    /// <summary>
    /// Looks up the authoritative <see cref="GlobalTaskId"/> for <paramref name="key"/> if present.
    /// </summary>
    ValueTask<GlobalTaskId?> TryGetTaskIdAsync(DedupKey key, CancellationToken ct = default);
}

/// <summary>
/// Read-only probabilistic pre-filter attached to an immutable cold L3 segment (<c>TECHNICAL-SPEC.md</c> §6.2.4, §6.3).
/// Positive hits MUST be verified against exact durable storage; negative hits are only valid when version-verified.
/// </summary>
public interface IReadOnlySegmentFilter
{
    /// <summary>
    /// Gets the immutable segment identifier guarded by this filter.
    /// </summary>
    SegmentId SegmentId { get; }

    /// <summary>
    /// Tests whether <paramref name="key"/> may be present in the segment (false positives allowed, false negatives forbidden).
    /// </summary>
    bool MayContain(in DedupKey key);
}

/// <summary>
/// Bounded mutable hot cache of recent exact deduplication keys (<c>TECHNICAL-SPEC.md</c> §6.3).
/// </summary>
public interface IMutableKeyCache
{
    /// <summary>
    /// Gets the current number of cached entries.
    /// </summary>
    int Count { get; }

    /// <summary>
    /// Gets the hard upper capacity of this cache.
    /// </summary>
    int Capacity { get; }

    /// <summary>
    /// Attempts to look up an exact key in the bounded hot cache.
    /// </summary>
    bool TryGet(in DedupKey key, out GlobalTaskId taskId);

    /// <summary>
    /// Attempts to insert or update an exact key mapping within bounded capacity.
    /// </summary>
    bool TryPut(in DedupKey key, GlobalTaskId taskId);

    /// <summary>
    /// Removes an exact key from the hot cache.
    /// </summary>
    bool TryRemove(in DedupKey key);
}
