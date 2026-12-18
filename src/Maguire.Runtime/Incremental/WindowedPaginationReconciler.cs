namespace Maguire.Runtime.Incremental;

/// <summary>
/// Overlapping cursor pagination state and conservative deletion reconciliation (<c>TECHNICAL-SPEC.md</c> §11.1 #2).
/// Never treats a single missed page item as deleted without an explicit delete event or full sweep reconciliation.
/// </summary>
public sealed class WindowedPaginationReconciler
{
    private readonly int _overlapWindowSize;
    private readonly Queue<string> _recentWindow = new();
    private readonly HashSet<string> _recentSet = new(StringComparer.Ordinal);
    private readonly HashSet<string> _observedInSweep = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new <see cref="WindowedPaginationReconciler"/>.
    /// </summary>
    /// <param name="overlapWindowSize">Number of trailing item keys retained to absorb unstable page shifts.</param>
    public WindowedPaginationReconciler(int overlapWindowSize = 16)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(overlapWindowSize);
        _overlapWindowSize = overlapWindowSize;
    }

    /// <summary>
    /// Gets the deduplicated keys observed in the current reconciliation sweep.
    /// </summary>
    public IReadOnlySet<string> ObservedSweepKeys => _observedInSweep;

    /// <summary>
    /// Filters an incoming page's keys against the sliding overlap window and records them for full-sweep reconciliation,
    /// returning only keys not recently seen in the overlap window.
    /// </summary>
    public IReadOnlyList<string> AcceptPage(IEnumerable<string> pageKeys)
    {
        ArgumentNullException.ThrowIfNull(pageKeys);
        List<string> newlySeen = [];

        foreach (string rawKey in pageKeys)
        {
            if (string.IsNullOrWhiteSpace(rawKey))
            {
                continue;
            }

            string key = rawKey.Trim();
            _observedInSweep.Add(key);

            if (_recentSet.Add(key))
            {
                newlySeen.Add(key);
                if (_overlapWindowSize > 0)
                {
                    _recentWindow.Enqueue(key);
                    while (_recentWindow.Count > _overlapWindowSize)
                    {
                        string evicted = _recentWindow.Dequeue();
                        _recentSet.Remove(evicted);
                    }
                }
                else
                {
                    _recentSet.Clear();
                }
            }
        }

        return newlySeen;
    }

    /// <summary>
    /// Computes confirmed deletions strictly from explicit delete events or a completed full sweep.
    /// Partial page misses never produce deletions.
    /// </summary>
    public IReadOnlySet<string> ComputeConfirmedDeletions(
        IReadOnlySet<string> previouslyKnownKeys,
        bool isFullSweepCompleted,
        IEnumerable<string>? explicitDeleteEvents = null)
    {
        ArgumentNullException.ThrowIfNull(previouslyKnownKeys);
        HashSet<string> deletions = new(StringComparer.Ordinal);

        if (explicitDeleteEvents is not null)
        {
            foreach (string key in explicitDeleteEvents)
            {
                if (!string.IsNullOrWhiteSpace(key))
                {
                    deletions.Add(key.Trim());
                }
            }
        }

        if (isFullSweepCompleted)
        {
            foreach (string known in previouslyKnownKeys)
            {
                if (!_observedInSweep.Contains(known))
                {
                    deletions.Add(known);
                }
            }
        }

        return deletions;
    }

    /// <summary>
    /// Resets sweep tracking for the next full-sweep cycle while optionally preserving overlap window keys.
    /// </summary>
    public void ResetSweep(bool clearOverlapWindow = true)
    {
        _observedInSweep.Clear();
        if (clearOverlapWindow)
        {
            _recentWindow.Clear();
            _recentSet.Clear();
        }
    }
}
