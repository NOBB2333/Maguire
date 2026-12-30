using Maguire.Abstractions.Ownership;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Monotonic stage timings captured for a single physical request execution.
/// </summary>
/// <param name="AdmissionWait">Time spent waiting for resource admission permits.</param>
/// <param name="ConnectAndHeaders">Time spent connecting and receiving response headers.</param>
/// <param name="BodyRead">Time spent reading or streaming the response body.</param>
/// <param name="TotalElapsed">Total elapsed time from admission intent to body completion.</param>
/// <param name="StartedAtUtc">UTC timestamp when request execution started.</param>
/// <param name="CompletedAtUtc">UTC timestamp when request headers or execution completed.</param>
public sealed record TransportTimings(
    TimeSpan AdmissionWait,
    TimeSpan ConnectAndHeaders,
    TimeSpan BodyRead,
    TimeSpan TotalElapsed,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset CompletedAtUtc);

/// <summary>
/// Response metadata separated from payload ownership (<c>TECHNICAL-SPEC.md</c> §10.1).
/// </summary>
/// <param name="StatusCode">HTTP or transport status code.</param>
/// <param name="FinalUri">Final resolved URI after any authorized redirects.</param>
/// <param name="Headers">Case-insensitive response headers.</param>
/// <param name="ContentType">Declared media type when present.</param>
/// <param name="ContentLength">Declared content length when known.</param>
/// <param name="ProtocolVersion">Negotiated transport protocol version (e.g., <c>HTTP/2</c>).</param>
/// <param name="Timings">Captured physical request timings.</param>
/// <param name="RemoteIp">Remote server IP address connected at the socket layer, when known (Schema V13).</param>
public sealed record TransportMetadata(
    int StatusCode,
    Uri FinalUri,
    IReadOnlyDictionary<string, IReadOnlyList<string>> Headers,
    string? ContentType,
    long? ContentLength,
    string ProtocolVersion,
    TransportTimings Timings,
    string? RemoteIp = null);

/// <summary>
/// Single-owner transport response pairing <see cref="TransportMetadata"/> with <see cref="ResponseBody"/>.
/// </summary>
public sealed class TransportResponse : IAsyncDisposable, IDisposable
{
    /// <summary>
    /// Initializes a new <see cref="TransportResponse"/>.
    /// </summary>
    /// <param name="metadata">Transport metadata.</param>
    /// <param name="body">Single-owner response body.</param>
    public TransportResponse(TransportMetadata metadata, ResponseBody body)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(body);
        Metadata = metadata;
        Body = body;
    }

    /// <summary>
    /// Gets the transport metadata.
    /// </summary>
    public TransportMetadata Metadata { get; }

    /// <summary>
    /// Gets the single-owner response body.
    /// </summary>
    public ResponseBody Body { get; }

    /// <inheritdoc />
    public void Dispose() => Body.Dispose();

    /// <inheritdoc />
    public ValueTask DisposeAsync() => Body.DisposeAsync();
}
