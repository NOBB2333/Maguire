using System.Globalization;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Active healthy worker candidate considered during Bounded-Load HRW partition rebalancing.
/// </summary>
/// <param name="WorkerId">Logical worker identifier.</param>
/// <param name="Incarnation">Current authoritative worker incarnation.</param>
/// <param name="Zone">Optional worker zone label.</param>
public sealed record ActiveWorkerCandidate(
    WorkerId WorkerId,
    long Incarnation,
    string? Zone = null);

/// <summary>
/// Deterministic Bounded-Load Highest Random Weight (HRW) partition assignment helper using pure-BCL
/// <c>XXH3</c> hashing (<see cref="DedupKeyFingerprint.ComputeXxHash128"/>).
/// Ensures every active worker holds between <c>floor(P / N)</c> and <c>ceil(P / N)</c> partitions
/// while minimizing partition movement when cluster membership changes.
/// </summary>
public static class BoundedLoadHrwPartitionBalancer
{
    /// <summary>
    /// Computes deterministic bounded-load HRW partition assignments across <paramref name="activeWorkers"/>.
    /// </summary>
    public static IReadOnlyDictionary<int, ActiveWorkerCandidate> ComputeAssignments(
        int partitionCount,
        IReadOnlyList<ActiveWorkerCandidate> activeWorkers)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitionCount);
        ArgumentNullException.ThrowIfNull(activeWorkers);

        if (activeWorkers.Count == 0)
        {
            return new Dictionary<int, ActiveWorkerCandidate>();
        }

        // Deduplicate by WorkerId and sort canonically for cross-node determinism.
        Dictionary<string, ActiveWorkerCandidate> unique = new(activeWorkers.Count, StringComparer.Ordinal);
        foreach (ActiveWorkerCandidate candidate in activeWorkers)
        {
            if (string.IsNullOrWhiteSpace(candidate.WorkerId.Value))
            {
                continue;
            }

            if (!unique.TryGetValue(candidate.WorkerId.Value, out ActiveWorkerCandidate? existing) ||
                candidate.Incarnation > existing.Incarnation)
            {
                unique[candidate.WorkerId.Value] = candidate;
            }
        }

        if (unique.Count == 0)
        {
            return new Dictionary<int, ActiveWorkerCandidate>();
        }

        ActiveWorkerCandidate[] sorted = unique.Values
            .OrderBy(static w => w.WorkerId.Value, StringComparer.Ordinal)
            .ToArray();

        int workerCount = sorted.Length;
        int minPerWorker = partitionCount / workerCount;
        int maxPerWorker = (partitionCount + workerCount - 1) / workerCount;
        int remainder = partitionCount % workerCount;
        int workersAtMax = 0;
        int[] assignedCounts = new int[workerCount];
        Dictionary<int, ActiveWorkerCandidate> assignments = new(partitionCount);

        for (int p = 0; p < partitionCount; p++)
        {
            int bestIndex = -1;
            double bestScore = double.NegativeInfinity;
            ulong bestHash = 0;

            for (int i = 0; i < workerCount; i++)
            {
                int curCount = assignedCounts[i];
                bool eligible = curCount < minPerWorker ||
                                (curCount < maxPerWorker && workersAtMax < remainder);
                if (!eligible)
                {
                    continue;
                }

                string input = string.Create(CultureInfo.InvariantCulture, $"partition:{p}\u001fworker:{sorted[i].WorkerId.Value}");
                ulong hash = unchecked((ulong)DedupKeyFingerprint.ComputeXxHash128(Encoding.UTF8.GetBytes(input)));
                double u = ((hash >> 12) + 0.5) / (1UL << 52);
                double score = -1.0 / Math.Log(u);

                if (bestIndex < 0 ||
                    score > bestScore ||
                    (score == bestScore && hash > bestHash))
                {
                    bestIndex = i;
                    bestScore = score;
                    bestHash = hash;
                }
            }

            int nextCount = ++assignedCounts[bestIndex];
            if (maxPerWorker > minPerWorker && nextCount == maxPerWorker)
            {
                workersAtMax++;
            }

            assignments[p] = sorted[bestIndex];
        }

        return assignments;
    }

    /// <summary>
    /// Computes a deterministic membership fingerprint for detecting active worker set changes.
    /// </summary>
    public static string ComputeWorkerSetFingerprint(IReadOnlyList<ActiveWorkerCandidate> activeWorkers)
    {
        if (activeWorkers.Count == 0)
        {
            return string.Empty;
        }

        return string.Join(
            '|',
            activeWorkers
                .OrderBy(static w => w.WorkerId.Value, StringComparer.Ordinal)
                .Select(static w => $"{w.WorkerId.Value}:{w.Incarnation}:{w.Zone ?? string.Empty}"));
    }

    /// <summary>
    /// Returns <see langword="true"/> when current partition ownership is incomplete, expired,
    /// owned by an inactive worker, or imbalanced outside <c>[floor(P / N), ceil(P / N)]</c>.
    /// </summary>
    public static bool NeedsRebalance(
        int partitionCount,
        IReadOnlyList<ActiveWorkerCandidate> activeWorkers,
        IReadOnlyList<PartitionOwnership> currentPartitions,
        DateTimeOffset nowUtc)
    {
        if (partitionCount <= 0 || activeWorkers.Count == 0)
        {
            return false;
        }

        Dictionary<string, int> countsByWorker = new(activeWorkers.Count, StringComparer.Ordinal);
        foreach (ActiveWorkerCandidate worker in activeWorkers)
        {
            countsByWorker[worker.WorkerId.Value] = 0;
        }

        Dictionary<int, PartitionOwnership> byPartition = new(currentPartitions.Count);
        foreach (PartitionOwnership ownership in currentPartitions)
        {
            if (ownership.PartitionId.Value >= 0 && ownership.PartitionId.Value < partitionCount)
            {
                byPartition[ownership.PartitionId.Value] = ownership;
            }
        }

        for (int p = 0; p < partitionCount; p++)
        {
            if (!byPartition.TryGetValue(p, out PartitionOwnership? ownership))
            {
                return true;
            }

            if (ownership.Phase != RebalancePhase.Active || ownership.LeaseExpiresAtUtc <= nowUtc)
            {
                return true;
            }

            if (!countsByWorker.TryGetValue(ownership.OwnerWorkerId.Value, out int currentCount))
            {
                return true;
            }

            countsByWorker[ownership.OwnerWorkerId.Value] = currentCount + 1;
        }

        int workerCount = countsByWorker.Count;
        int minPerWorker = partitionCount / workerCount;
        int maxPerWorker = (int)Math.Ceiling((double)partitionCount / workerCount);

        foreach (int count in countsByWorker.Values)
        {
            if (count < minPerWorker || count > maxPerWorker)
            {
                return true;
            }
        }

        return false;
    }
}
