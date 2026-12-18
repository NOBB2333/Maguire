using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Runtime.Incremental;

/// <summary>
/// Layer 4 business change evaluator coordinating <see cref="IIncrementalStateStore"/>
/// so unchanged business hashes update <c>last_checked_at</c> only without appending history or outbox events (<c>P16</c>).
/// </summary>
public sealed class IncrementalEntityEvaluator
{
    private readonly IIncrementalStateStore _store;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new <see cref="IncrementalEntityEvaluator"/>.
    /// </summary>
    public IncrementalEntityEvaluator(IIncrementalStateStore store, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        _store = store;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Evaluates an extracted entity against authoritative <c>runtime.entity_state</c> using its canonical <paramref name="businessHash"/>.
    /// </summary>
    public ValueTask<EntityUpsertOutcome> EvaluateAndUpsertAsync(
        TenantId tenantId,
        string sourceId,
        string entityType,
        string entityKey,
        string businessHash,
        int parserSchemaVersion,
        ReadOnlyMemory<byte> canonicalPayloadUtf8Json,
        RunId runId,
        GlobalTaskId taskId,
        EventId eventId,
        CancellationToken ct = default)
    {
        EntityUpsertRequest request = new(
            tenantId,
            sourceId,
            entityType,
            entityKey,
            businessHash,
            parserSchemaVersion,
            canonicalPayloadUtf8Json,
            runId,
            taskId,
            eventId,
            _timeProvider.GetUtcNow().ToUniversalTime());

        return _store.UpsertEntityStateAsync(request, ct);
    }
}
