using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Execution context passed to <see cref="ITransport.SendAsync"/>.
/// </summary>
/// <param name="Target">Pre-admission target declaration.</param>
/// <param name="Worker">Executing worker identity.</param>
/// <param name="SessionId">Optional bound session identifier.</param>
/// <param name="RequestId">Physical request correlation identifier.</param>
/// <param name="TraceId">W3C trace identifier.</param>
/// <param name="MaxResponseBytes">Maximum buffered response bytes permitted for this request.</param>
/// <param name="TenantId">Optional owning tenant identifier for transport subrequest attribution.</param>
/// <param name="SolutionId">Optional owning solution identifier for transport subrequest attribution.</param>
/// <param name="SpiderId">Optional owning spider identifier for transport subrequest attribution.</param>
/// <param name="RunId">Optional owning run identifier for transport subrequest attribution.</param>
/// <param name="TryConsumePreAcquiredPrimaryPermit">Optional single-use callback consuming the caller's already-acquired primary HTTP permit for the initial physical request.</param>
/// <param name="TryTakePreAcquiredPrimaryPermit">Optional single-use callback transferring full ownership of the caller's pre-acquired primary <see cref="IResourcePermit"/> to the transport for the initial physical request.</param>
public sealed record TransportContext(
    RequestTarget Target,
    WorkerIdentity Worker,
    string? SessionId = null,
    long? RequestId = null,
    string? TraceId = null,
    long MaxResponseBytes = 16 * 1024 * 1024,
    TenantId? TenantId = null,
    SolutionId? SolutionId = null,
    SpiderId? SpiderId = null,
    RunId? RunId = null,
    Func<bool>? TryConsumePreAcquiredPrimaryPermit = null,
    Func<IResourcePermit?>? TryTakePreAcquiredPrimaryPermit = null);

/// <summary>
/// Transport execution port (<c>02-DOWNLOADER.md</c> §2).
/// </summary>
public interface ITransport
{
    /// <summary>
    /// Sends a prepared physical request and returns a single-owner <see cref="TransportResponse"/>.
    /// </summary>
    ValueTask<TransportResponse> SendAsync(
        PreparedRequest request,
        TransportContext context,
        CancellationToken ct = default);
}
