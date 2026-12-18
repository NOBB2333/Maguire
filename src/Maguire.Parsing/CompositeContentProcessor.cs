using System.Net.Mime;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Parsing;

/// <summary>
/// Composite <see cref="IContentProcessor"/> router dispatching explicitly by declared schema or normalized media type
/// (<c>TECHNICAL-SPEC.md</c> §10.1, §10.4). Never guesses format solely from payload prefix bytes.
/// </summary>
public sealed class CompositeContentProcessor : IContentProcessor
{
    private readonly IReadOnlyList<IContentProcessor> _processors;

    /// <summary>
    /// Initializes a new <see cref="CompositeContentProcessor"/>.
    /// </summary>
    public CompositeContentProcessor(IEnumerable<IContentProcessor> processors)
    {
        ArgumentNullException.ThrowIfNull(processors);
        _processors = processors.ToArray();
    }

    /// <summary>
    /// Normalizes a raw HTTP <c>Content-Type</c> header value to its lowercase media type without parameters.
    /// </summary>
    public static string? NormalizeMediaType(string? contentType)
    {
        if (string.IsNullOrWhiteSpace(contentType))
        {
            return null;
        }

        try
        {
            ContentType parsed = new(contentType);
            return parsed.MediaType.ToLowerInvariant();
        }
        catch (FormatException)
        {
            int semi = contentType.IndexOf(';', StringComparison.Ordinal);
            string raw = semi >= 0 ? contentType[..semi] : contentType;
            return raw.Trim().ToLowerInvariant();
        }
    }

    /// <inheritdoc />
    public bool CanProcess(string? contentType, string? schemaId)
    {
        string? normalized = NormalizeMediaType(contentType);
        foreach (IContentProcessor processor in _processors)
        {
            if (processor.CanProcess(normalized, schemaId))
            {
                return true;
            }
        }

        return false;
    }

    /// <inheritdoc />
    public ValueTask<TaskEffects> ProcessAsync(TransportResponse response, ContentProcessingContext context)
    {
        ArgumentNullException.ThrowIfNull(response);
        ArgumentNullException.ThrowIfNull(context);

        string? normalized = NormalizeMediaType(response.Metadata.ContentType);
        foreach (IContentProcessor processor in _processors)
        {
            if (processor.CanProcess(normalized, context.SchemaId))
            {
                return processor.ProcessAsync(response, context);
            }
        }

        throw new NotSupportedException(
            $"No registered IContentProcessor supports mediaType='{normalized ?? "<none>"}' and schemaId='{context.SchemaId ?? "<none>"}'.");
    }
}
