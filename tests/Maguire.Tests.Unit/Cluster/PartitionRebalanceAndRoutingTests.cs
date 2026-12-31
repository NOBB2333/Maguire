using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Xunit;

namespace Maguire.Tests.Unit.Cluster;

public sealed class PartitionRebalanceAndRoutingTests
{
    [Fact]
    public void BoundedLoadHrw_TwoWorkers_FourPartitions_IsStrictlyTwoAndTwo()
    {
        ActiveWorkerCandidate[] workers =
        [
            new(new WorkerId("worker-local-01"), 1, "zone-a"),
            new(new WorkerId("worker-local-02"), 1, "zone-b"),
        ];

        IReadOnlyDictionary<int, ActiveWorkerCandidate> assignments =
            BoundedLoadHrwPartitionBalancer.ComputeAssignments(partitionCount: 4, workers);

        Assert.Equal(4, assignments.Count);
        Dictionary<string, int> counts = assignments.Values
            .GroupBy(static w => w.WorkerId.Value, StringComparer.Ordinal)
            .ToDictionary(static g => g.Key, static g => g.Count(), StringComparer.Ordinal);

        Assert.Equal(2, counts["worker-local-01"]);
        Assert.Equal(2, counts["worker-local-02"]);
    }

    [Fact]
    public void BoundedLoadHrw_ThreeWorkers_SixPartitions_IsStrictlyTwoEach()
    {
        ActiveWorkerCandidate[] workers =
        [
            new(new WorkerId("w-1"), 10),
            new(new WorkerId("w-2"), 10),
            new(new WorkerId("w-3"), 10),
        ];

        IReadOnlyDictionary<int, ActiveWorkerCandidate> assignments =
            BoundedLoadHrwPartitionBalancer.ComputeAssignments(partitionCount: 6, workers);

        Assert.Equal(6, assignments.Count);
        foreach (string id in new[] { "w-1", "w-2", "w-3" })
        {
            Assert.Equal(2, assignments.Values.Count(w => w.WorkerId.Value == id));
        }
    }

    [Fact]
    public void BoundedLoadHrw_TenWorkers_SixteenPartitions_IsStrictlyOneToTwoEach()
    {
        ActiveWorkerCandidate[] workers = Enumerable.Range(1, 10)
            .Select(i => new ActiveWorkerCandidate(new WorkerId($"worker-{i:D2}"), 1))
            .ToArray();

        IReadOnlyDictionary<int, ActiveWorkerCandidate> assignments =
            BoundedLoadHrwPartitionBalancer.ComputeAssignments(partitionCount: 16, workers);

        Assert.Equal(16, assignments.Count);
        foreach (ActiveWorkerCandidate worker in workers)
        {
            int count = assignments.Values.Count(w => w.WorkerId.Value == worker.WorkerId.Value);
            Assert.InRange(count, 1, 2);
        }
    }

    [Fact]
    public void BoundedLoadHrw_IsDeterministicRegardlessOfInputOrder()
    {
        ActiveWorkerCandidate[] forward =
        [
            new(new WorkerId("worker-a"), 5, "east"),
            new(new WorkerId("worker-b"), 5, "west"),
            new(new WorkerId("worker-c"), 5, "north"),
        ];
        ActiveWorkerCandidate[] reversed = forward.Reverse().ToArray();

        IReadOnlyDictionary<int, ActiveWorkerCandidate> a =
            BoundedLoadHrwPartitionBalancer.ComputeAssignments(partitionCount: 16, forward);
        IReadOnlyDictionary<int, ActiveWorkerCandidate> b =
            BoundedLoadHrwPartitionBalancer.ComputeAssignments(partitionCount: 16, reversed);

        for (int p = 0; p < 16; p++)
        {
            Assert.Equal(a[p].WorkerId, b[p].WorkerId);
        }
    }

    [Fact]
    public void NeedsRebalance_DetectsImbalanceAndExpiredPartitions()
    {
        DateTimeOffset now = DateTimeOffset.UtcNow;
        ActiveWorkerCandidate[] workers =
        [
            new(new WorkerId("w1"), 1),
            new(new WorkerId("w2"), 1),
        ];

        // 4-0 imbalance -> must rebalance.
        PartitionOwnership[] imbalanced = Enumerable.Range(0, 4)
            .Select(p => new PartitionOwnership(new PartitionId(p), new WorkerId("w1"), new OwnerEpoch(1), now.AddMinutes(1), RebalancePhase.Active))
            .ToArray();
        Assert.True(BoundedLoadHrwPartitionBalancer.NeedsRebalance(4, workers, imbalanced, now));

        // 2-2 balanced and unexpired -> no rebalance needed.
        PartitionOwnership[] balanced =
        [
            new(new PartitionId(0), new WorkerId("w1"), new OwnerEpoch(1), now.AddMinutes(1), RebalancePhase.Active),
            new(new PartitionId(1), new WorkerId("w1"), new OwnerEpoch(1), now.AddMinutes(1), RebalancePhase.Active),
            new(new PartitionId(2), new WorkerId("w2"), new OwnerEpoch(1), now.AddMinutes(1), RebalancePhase.Active),
            new(new PartitionId(3), new WorkerId("w2"), new OwnerEpoch(1), now.AddMinutes(1), RebalancePhase.Active),
        ];
        Assert.False(BoundedLoadHrwPartitionBalancer.NeedsRebalance(4, workers, balanced, now));

        // Expired partition -> must rebalance.
        PartitionOwnership[] withExpired =
        [
            new(new PartitionId(0), new WorkerId("w1"), new OwnerEpoch(1), now.AddSeconds(-1), RebalancePhase.Active),
            new(new PartitionId(1), new WorkerId("w1"), new OwnerEpoch(1), now.AddMinutes(1), RebalancePhase.Active),
            new(new PartitionId(2), new WorkerId("w2"), new OwnerEpoch(1), now.AddMinutes(1), RebalancePhase.Active),
            new(new PartitionId(3), new WorkerId("w2"), new OwnerEpoch(1), now.AddMinutes(1), RebalancePhase.Active),
        ];
        Assert.True(BoundedLoadHrwPartitionBalancer.NeedsRebalance(4, workers, withExpired, now));
    }

    [Fact]
    public void RunRoutingPolicy_Eligibility_AndValidation_BehaveAsSpecified()
    {
        RunRoutingPolicy auto = RunRoutingPolicy.Normalize(new RunRoutingPolicy("autobalanced", ["ignored"], ["ignored-w"]));
        Assert.Equal(RunRoutingStrategy.AutoBalanced, auto.Strategy);
        Assert.Null(auto.TargetZones);
        Assert.Null(auto.TargetWorkerIds);
        Assert.Null(auto.SerializeOrNull());
        Assert.True(auto.IsWorkerEligible("any-worker", null));

        RunRoutingPolicy zone = RunRoutingPolicy.Normalize(new RunRoutingPolicy("zone", [" AZ-East ", "az-east", "az-west"]));
        Assert.Equal(RunRoutingStrategy.Zone, zone.Strategy);
        Assert.True(zone.IsWorkerEligible("w1", "az-east"));
        Assert.True(zone.IsWorkerEligible("w1", "AZ-WEST "));
        Assert.False(zone.IsWorkerEligible("w1", "az-north"));
        Assert.False(zone.IsWorkerEligible("w1", null));
        Assert.False(zone.IsWorkerEligible("w1", "   "));

        string zoneJson = zone.Serialize();
        RunRoutingPolicy? parsedZone = RunRoutingPolicy.TryParse(zoneJson);
        Assert.NotNull(parsedZone);
        Assert.True(RunRoutingPolicy.IsWorkerEligible(zoneJson, "w1", "AZ-EAST"));
        Assert.False(RunRoutingPolicy.IsWorkerEligible(zoneJson, "w1", "az-south"));

        RunRoutingPolicy pinned = RunRoutingPolicy.Normalize(new RunRoutingPolicy("pinnedworkers", TargetWorkerIds: [" worker-2 ", "worker-1", "worker-1"]));
        Assert.Equal(RunRoutingStrategy.PinnedWorkers, pinned.Strategy);
        Assert.True(pinned.IsWorkerEligible("worker-1", "zone-x"));
        Assert.True(pinned.IsWorkerEligible(" worker-2 ", null));
        Assert.False(pinned.IsWorkerEligible("WORKER-1", "zone-x"));
        Assert.False(pinned.IsWorkerEligible("worker-3", "zone-x"));

        Assert.False(RunRoutingPolicy.TryValidate(new RunRoutingPolicy("Zone", []), out _, out string? zoneErr));
        Assert.NotNull(zoneErr);
        Assert.False(RunRoutingPolicy.TryValidate(new RunRoutingPolicy("PinnedWorkers", TargetWorkerIds: ["  "]), out _, out string? pinErr));
        Assert.NotNull(pinErr);
        Assert.False(RunRoutingPolicy.TryValidate(new RunRoutingPolicy("Random"), out _, out string? badErr));
        Assert.NotNull(badErr);
    }
}
