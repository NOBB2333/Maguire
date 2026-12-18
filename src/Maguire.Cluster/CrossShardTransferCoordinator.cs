using Maguire.Abstractions.Ports;

namespace Maguire.Cluster;

/// <summary>
/// Reliably drains staged cross-shard child task transfers from a source shard's <c>frontier.shard_transfer</c>
/// outbox into target shard <c>frontier.shard_transfer_inbox</c> + exact deduplication store,
/// acknowledging source transfers ONLY after target shard durable commit (<c>TECHNICAL-SPEC.md</c> §5.2, §12.6).
/// </summary>
public sealed class CrossShardTransferCoordinator
{
    private readonly int _batchSize;

    /// <summary>
    /// Initializes a new <see cref="CrossShardTransferCoordinator"/>.
    /// </summary>
    public CrossShardTransferCoordinator(int batchSize = 64)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        _batchSize = batchSize;
    }

    /// <summary>
    /// Drains one batch of pending cross-shard transfers from <paramref name="sourceStore"/> to resolved target shards.
    /// Returns the number of transfers durably acknowledged.
    /// </summary>
    public async ValueTask<int> DrainOnceAsync(
        ICrossShardTransferStore sourceStore,
        Func<string, ICrossShardTransferStore> targetShardResolver,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(sourceStore);
        ArgumentNullException.ThrowIfNull(targetShardResolver);

        IReadOnlyList<ShardTransferRecord> pending = await sourceStore
            .ClaimPendingTransfersAsync(_batchSize, ct)
            .ConfigureAwait(false);

        if (pending.Count == 0)
        {
            return 0;
        }

        List<long> ackedIds = new(pending.Count);
        foreach (ShardTransferRecord transfer in pending)
        {
            ICrossShardTransferStore targetStore = targetShardResolver(transfer.TargetShardId)
                ?? throw new InvalidOperationException($"No ICrossShardTransferStore registered for target shard '{transfer.TargetShardId}'.");

            await targetStore.AcceptIncomingTransferAsync(transfer, ct).ConfigureAwait(false);
            ackedIds.Add(transfer.TransferId);
        }

        if (ackedIds.Count > 0)
        {
            await sourceStore.AcknowledgeTransfersAsync(ackedIds, ct).ConfigureAwait(false);
        }

        return ackedIds.Count;
    }
}
