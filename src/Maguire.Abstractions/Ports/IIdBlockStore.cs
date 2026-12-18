using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Authoritative durable block allocation store for Hi/Lo 64-bit identifier generation (<c>TECHNICAL-SPEC.md</c> §6.1.2).
/// </summary>
public interface IIdBlockStore
{
    /// <summary>
    /// Atomically allocates and commits a contiguous half-open positive 64-bit range
    /// <c>[StartInclusive, EndExclusive)</c> of length <paramref name="blockSize"/> for <paramref name="idNamespace"/>.
    /// </summary>
    /// <param name="idNamespace">Logical identifier namespace (e.g. <c>task</c>, <c>run</c>, <c>event</c>).</param>
    /// <param name="blockSize">Positive number of identifiers to reserve.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The durably committed <see cref="IdRange"/>.</returns>
    ValueTask<IdRange> AllocateBlockAsync(
        string idNamespace,
        int blockSize,
        CancellationToken ct = default);
}
