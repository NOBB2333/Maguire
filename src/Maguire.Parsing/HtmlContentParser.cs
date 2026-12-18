using AngleSharp;
using AngleSharp.Dom;
using AngleSharp.Html.Dom;
using AngleSharp.Html.Parser;
using Maguire.Abstractions.Ownership;

namespace Maguire.Parsing;

/// <summary>
/// Extension interface for evaluating read-only HTML fast-path extractors (e.g., <c>FastHtmlParser</c>)
/// against the AngleSharp HTML5 DOM baseline (<c>TECHNICAL-SPEC.md</c> §10.2, §10.4).
/// </summary>
public interface IHtmlFastReadOnlyExtractor
{
    /// <summary>
    /// Attempts to extract field values for <paramref name="fieldSelectors"/> from raw UTF-8 HTML bytes.
    /// Returns <see langword="false"/> to trigger immediate fallback to <see cref="HtmlContentParser"/>.
    /// </summary>
    bool TryExtract(
        ReadOnlySpan<byte> utf8Html,
        Uri? baseUri,
        IReadOnlyDictionary<string, string> fieldSelectors,
        out IReadOnlyDictionary<string, string?> values);
}

/// <summary>
/// Parsed AngleSharp HTML5 DOM document wrapper providing strict CSS selector extraction and relative URI resolution.
/// </summary>
public sealed class HtmlDocumentResult : IDisposable
{
    private readonly IHtmlDocument _document;
    private int _disposed;

    internal HtmlDocumentResult(IHtmlDocument document, Uri? baseUri)
    {
        _document = document;
        BaseUri = baseUri;
    }

    /// <summary>
    /// Gets the optional base URI used to resolve relative links.
    /// </summary>
    public Uri? BaseUri { get; }

    /// <summary>
    /// Gets the document title when present.
    /// </summary>
    public string? Title => _document.Title;

    /// <summary>
    /// Selects the normalized text content of the first element matching <paramref name="cssSelector"/>,
    /// or <see langword="null"/> if no element matches. Throws <see cref="FormatException"/> for invalid CSS syntax.
    /// </summary>
    public string? SelectText(string cssSelector)
    {
        IElement? element = QueryFirst(cssSelector);
        return element is null ? null : NormalizeText(element.TextContent);
    }

    /// <summary>
    /// Selects the normalized text content of all elements matching <paramref name="cssSelector"/>.
    /// Throws <see cref="FormatException"/> for invalid CSS syntax.
    /// </summary>
    public IReadOnlyList<string> SelectAllText(string cssSelector)
    {
        IHtmlCollection<IElement> elements = QueryAll(cssSelector);
        if (elements.Length == 0)
        {
            return Array.Empty<string>();
        }

        List<string> results = new(elements.Length);
        foreach (IElement element in elements)
        {
            results.Add(NormalizeText(element.TextContent));
        }

        return results;
    }

    /// <summary>
    /// Selects the attribute value of the first element matching <paramref name="cssSelector"/>.
    /// </summary>
    public string? SelectAttribute(string cssSelector, string attributeName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(attributeName);
        IElement? element = QueryFirst(cssSelector);
        return element?.GetAttribute(attributeName);
    }

    /// <summary>
    /// Selects all non-null attribute values for elements matching <paramref name="cssSelector"/>.
    /// </summary>
    public IReadOnlyList<string> SelectAttributes(string cssSelector, string attributeName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(attributeName);
        IHtmlCollection<IElement> elements = QueryAll(cssSelector);
        if (elements.Length == 0)
        {
            return Array.Empty<string>();
        }

        List<string> results = new(elements.Length);
        foreach (IElement element in elements)
        {
            string? value = element.GetAttribute(attributeName);
            if (value is not null)
            {
                results.Add(value);
            }
        }

        return results;
    }

    /// <summary>
    /// Extracts link attributes and resolves relative URLs against <see cref="BaseUri"/>.
    /// </summary>
    public IReadOnlyList<Uri> SelectResolvedLinks(string cssSelector = "a[href]", string attributeName = "href")
    {
        IReadOnlyList<string> rawLinks = SelectAttributes(cssSelector, attributeName);
        if (rawLinks.Count == 0)
        {
            return Array.Empty<Uri>();
        }

        List<Uri> resolved = new(rawLinks.Count);
        foreach (string raw in rawLinks)
        {
            string trimmed = raw.Trim();
            if (string.IsNullOrEmpty(trimmed))
            {
                continue;
            }

            if (BaseUri is not null)
            {
                if (Uri.TryCreate(BaseUri, trimmed, out Uri? combined) &&
                    combined.IsAbsoluteUri &&
                    IsAllowedLinkScheme(combined))
                {
                    resolved.Add(combined);
                }
            }
            else if (!trimmed.StartsWith('/') &&
                     Uri.TryCreate(trimmed, UriKind.Absolute, out Uri? abs) &&
                     IsAllowedLinkScheme(abs))
            {
                resolved.Add(abs);
            }
        }

        return resolved;
    }

    private static bool IsAllowedLinkScheme(Uri uri) =>
        !uri.IsFile &&
        !uri.Scheme.Equals("file", StringComparison.OrdinalIgnoreCase) &&
        !uri.Scheme.Equals("javascript", StringComparison.OrdinalIgnoreCase) &&
        !uri.Scheme.Equals("vbscript", StringComparison.OrdinalIgnoreCase) &&
        !uri.Scheme.Equals("data", StringComparison.OrdinalIgnoreCase) &&
        !uri.Scheme.Equals("mailto", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Extracts multiple named fields using CSS selectors, failing explicitly on invalid selectors.
    /// </summary>
    public IReadOnlyDictionary<string, string?> ExtractFields(IReadOnlyDictionary<string, string> fieldSelectors)
    {
        ArgumentNullException.ThrowIfNull(fieldSelectors);
        Dictionary<string, string?> result = new(fieldSelectors.Count, StringComparer.Ordinal);
        foreach ((string fieldName, string selector) in fieldSelectors)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(fieldName);
            result[fieldName] = SelectText(selector);
        }

        return result;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _document.Dispose();
        }
    }

    private IElement? QueryFirst(string cssSelector)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(cssSelector);
        try
        {
            return _document.QuerySelector(cssSelector);
        }
        catch (DomException ex)
        {
            throw new FormatException($"Invalid CSS selector '{cssSelector}': {ex.Message}", ex);
        }
    }

    private IHtmlCollection<IElement> QueryAll(string cssSelector)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(cssSelector);
        try
        {
            return _document.QuerySelectorAll(cssSelector);
        }
        catch (DomException ex)
        {
            throw new FormatException($"Invalid CSS selector '{cssSelector}': {ex.Message}", ex);
        }
    }

    private static string NormalizeText(string raw) => raw.Trim();
}

/// <summary>
/// Standard HTML5 DOM parser backed by <c>AngleSharp</c> (<c>TECHNICAL-SPEC.md</c> §10.2, §10.4).
/// </summary>
public sealed class HtmlContentParser : IDisposable
{
    private readonly IBrowsingContext _browsingContext;
    private readonly IHtmlParser _parser;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="HtmlContentParser"/>.
    /// </summary>
    public HtmlContentParser()
    {
        _browsingContext = BrowsingContext.New(Configuration.Default);
        _parser = _browsingContext.GetService<IHtmlParser>()
            ?? throw new InvalidOperationException("AngleSharp IHtmlParser service is unavailable.");
    }

    /// <summary>
    /// Parses a single-owner <see cref="ResponseBody"/> into an <see cref="HtmlDocumentResult"/>.
    /// </summary>
    public async ValueTask<HtmlDocumentResult> ParseAsync(
        ResponseBody body,
        Uri? baseUri = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(body);
        ct.ThrowIfCancellationRequested();

        return body.Kind switch
        {
            ResponseBodyKind.Empty => await ParseAsync(ReadOnlyMemory<byte>.Empty, baseUri, ct).ConfigureAwait(false),
            ResponseBodyKind.Buffered => await ParseAsync(body.ConsumeBuffered(), baseUri, ct).ConfigureAwait(false),
            ResponseBodyKind.Streaming => await ParseAsync(body.OpenStream(), baseUri, ct).ConfigureAwait(false),
            _ => throw new InvalidOperationException($"Cannot parse HTML from ResponseBodyKind '{body.Kind}'."),
        };
    }

    /// <summary>
    /// Parses UTF-8 HTML bytes directly into an <see cref="HtmlDocumentResult"/>.
    /// </summary>
    public async ValueTask<HtmlDocumentResult> ParseAsync(
        ReadOnlyMemory<byte> utf8Bytes,
        Uri? baseUri = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using MemoryStream stream = new(utf8Bytes.ToArray(), writable: false);
        return await ParseAsync(stream, baseUri, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Parses a readable UTF-8 HTML <see cref="Stream"/> directly into an <see cref="HtmlDocumentResult"/>.
    /// </summary>
    public async ValueTask<HtmlDocumentResult> ParseAsync(
        Stream utf8Stream,
        Uri? baseUri = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        IHtmlDocument document = await _parser.ParseDocumentAsync(utf8Stream, ct).ConfigureAwait(false);
        return new HtmlDocumentResult(document, baseUri);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _browsingContext.Dispose();
        }
    }
}
