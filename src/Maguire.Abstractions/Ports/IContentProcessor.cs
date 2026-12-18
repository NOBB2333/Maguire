using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Metadata supplied to <see cref="IContentProcessor.ProcessAsync"/>.
/// </summary>
/// <param name="SpiderId">Owning spider identifier.</param>
/// <param name="SpiderVersion">Pinned spider version identity.</param>
/// <param name="HandlerId">Target handler identifier.</param>
/// <param name="SchemaId">Optional schema identifier.</param>
/// <param name="CancellationToken">Cancellation token.</param>
public sealed record ContentProcessingContext(
    SpiderId SpiderId,
    SpiderVersionId SpiderVersion,
    string HandlerId,
    string? SchemaId,
    CancellationToken CancellationToken);

/// <summary>
/// Content parsing/processing port routing by schema and media type (<c>TECHNICAL-SPEC.md</c> §10.1).
/// </summary>
public interface IContentProcessor
{
    /// <summary>
    /// Determines whether this processor supports the given content type or schema.
    /// </summary>
    bool CanProcess(string? contentType, string? schemaId);

    /// <summary>
    /// Parses a single-owner <see cref="TransportResponse"/> into non-mutually-exclusive <see cref="TaskEffects"/>.
    /// </summary>
    ValueTask<TaskEffects> ProcessAsync(
        TransportResponse response,
        ContentProcessingContext context);
}
