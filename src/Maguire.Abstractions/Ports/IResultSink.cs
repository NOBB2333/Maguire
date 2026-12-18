using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Result delivery sink port invoked on the independent Pipeline branch (<c>TECHNICAL-SPEC.md</c> §4.3).
/// </summary>
public interface IResultSink
{
    /// <summary>
    /// Persists or delivers a batch of emitted <see cref="ResultEffect"/> records idempotently.
    /// </summary>
    ValueTask WriteBatchAsync(
        RunId runId,
        GlobalTaskId taskId,
        IReadOnlyList<ResultEffect> results,
        CancellationToken ct = default);
}
