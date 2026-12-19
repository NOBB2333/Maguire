using System.Buffers;
using System.Globalization;
using AngleSharp;
using AngleSharp.Dom;
using AngleSharp.Html.Dom;
using AngleSharp.Html.Parser;
using Maguire.Abstractions.Ownership;

namespace Maguire.Parsing;

/// <summary>
/// Options controlling HTML document size and CSS selector length limits.
/// </summary>
public sealed class HtmlParserOptions
{
    /// <summary>
    /// Gets the maximum permitted HTML document payload size in bytes (defaults to 16 MiB).
    /// </summary>
    public long MaxDocumentBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>
    /// Gets the maximum permitted CSS selector length in characters (defaults to 1024).
    /// </summary>
    public int MaxSelectorLength { get; init; } = 1024;
}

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
/// Parsed AngleSharp HTML5 DOM document wrapper providing strict CSS selector extraction,
/// hardened <c>&lt;base href&gt;</c> handling, and strict <c>http</c>/<c>https</c> relative URI resolution.
/// </summary>
public sealed class HtmlDocumentResult : IDisposable
{
    private readonly IHtmlDocument _document;
    private readonly int _maxSelectorLength;
    private readonly Uri? _effectiveBaseUri;
    private int _disposed;

    internal HtmlDocumentResult(IHtmlDocument document, Uri? baseUri, int maxSelectorLength = 1024)
    {
        _document = document;
        _maxSelectorLength = maxSelectorLength;
        BaseUri = baseUri;
        _effectiveBaseUri = ResolveEffectiveBaseUri(document, baseUri);
    }

    /// <summary>
    /// Gets the caller-supplied base URI when present.
    /// </summary>
    public Uri? BaseUri { get; }

    /// <summary>
    /// Gets the effective safe <c>http</c>/<c>https</c> base URI after applying any valid <c>&lt;base href&gt;</c> element.
    /// </summary>
    public Uri? EffectiveBaseUri => _effectiveBaseUri;

    /// <summary>
    /// Gets the document title when present.
    /// </summary>
    public string? Title => _document.Title;

    /// <summary>
    /// Selects the normalized text content of the first element matching <paramref name="cssSelector"/>,
    /// or <see langword="null"/> if no element matches. Throws <see cref="FormatException"/> for invalid or oversized CSS selectors.
    /// </summary>
    public string? SelectText(string cssSelector)
    {
        IElement? element = QueryFirst(cssSelector);
        return element is null ? null : NormalizeText(element.TextContent);
    }

    /// <summary>
    /// Selects the normalized text content of all elements matching <paramref name="cssSelector"/>.
    /// Throws <see cref="FormatException"/> for invalid or oversized CSS selectors.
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
    /// Extracts link attributes and resolves relative URLs against <see cref="EffectiveBaseUri"/>,
    /// strictly allowing ONLY <c>http</c> and <c>https</c> resolved URIs.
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
            Uri? candidate = ResolveLink(_effectiveBaseUri, raw);
            if (candidate is not null)
            {
                resolved.Add(candidate);
            }
        }

        return resolved;
    }

    /// <summary>
    /// Extracts multiple named fields using CSS selectors, failing explicitly on invalid or oversized selectors.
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
        ValidateSelector(cssSelector);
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
        ValidateSelector(cssSelector);
        try
        {
            return _document.QuerySelectorAll(cssSelector);
        }
        catch (DomException ex)
        {
            throw new FormatException($"Invalid CSS selector '{cssSelector}': {ex.Message}", ex);
        }
    }

    private void ValidateSelector(string cssSelector)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cssSelector);
        if (cssSelector.Length > _maxSelectorLength)
        {
            throw new FormatException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"CSS selector length ({cssSelector.Length}) exceeds MaxSelectorLength ({_maxSelectorLength})."));
        }
    }

    private static Uri? ResolveLink(Uri? effectiveBase, string raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return null;
        }

        string trimmed = raw.Trim();

        // Cross-platform handling for protocol-relative URLs (prevents Windows UNC file:// parsing).
        if (trimmed.StartsWith("//", StringComparison.Ordinal))
        {
            if (effectiveBase is null || !IsHttpOrHttps(effectiveBase))
            {
                return null;
            }

            string withScheme = string.Concat(effectiveBase.Scheme, ":", trimmed);
            return Uri.TryCreate(withScheme, UriKind.Absolute, out Uri? protocolRelative) && IsHttpOrHttps(protocolRelative)
                ? protocolRelative
                : null;
        }

        if (trimmed.StartsWith(@"\\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"/\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"\/", StringComparison.Ordinal))
        {
            return null;
        }

        if (!Uri.TryCreate(trimmed, UriKind.RelativeOrAbsolute, out Uri? parsed))
        {
            return null;
        }

        if (parsed.IsAbsoluteUri)
        {
            return IsHttpOrHttps(parsed) ? parsed : null;
        }

        if (effectiveBase is null || !IsHttpOrHttps(effectiveBase))
        {
            return null;
        }

        return Uri.TryCreate(effectiveBase, parsed, out Uri? combined) && IsHttpOrHttps(combined)
            ? combined
            : null;
    }

    private static Uri? ResolveEffectiveBaseUri(IHtmlDocument document, Uri? fallbackBaseUri)
    {
        Uri? safeFallback = fallbackBaseUri is not null && IsHttpOrHttps(fallbackBaseUri)
            ? fallbackBaseUri
            : null;

        IElement? baseElement = document.QuerySelector("base[href]");
        string? baseHref = baseElement?.GetAttribute("href");
        if (string.IsNullOrWhiteSpace(baseHref))
        {
            return safeFallback;
        }

        string trimmed = baseHref.Trim();

        // Cross-platform protocol-relative <base href="//cdn.example.com/dir/"> handling.
        if (trimmed.StartsWith("//", StringComparison.Ordinal))
        {
            if (safeFallback is null)
            {
                return null;
            }

            string withScheme = string.Concat(safeFallback.Scheme, ":", trimmed);
            return Uri.TryCreate(withScheme, UriKind.Absolute, out Uri? protocolRelative) && IsHttpOrHttps(protocolRelative)
                ? protocolRelative
                : safeFallback;
        }

        if (trimmed.StartsWith(@"\\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"/\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"\/", StringComparison.Ordinal))
        {
            return safeFallback;
        }

        if (Uri.TryCreate(trimmed, UriKind.RelativeOrAbsolute, out Uri? parsed))
        {
            if (parsed.IsAbsoluteUri)
            {
                // Reject non-HTTP(S) <base href> such as file:///etc/, javascript:..., ftp://...
                return IsHttpOrHttps(parsed) ? parsed : safeFallback;
            }

            if (safeFallback is not null &&
                Uri.TryCreate(safeFallback, parsed, out Uri? resolved) &&
                IsHttpOrHttps(resolved))
            {
                return resolved;
            }
        }

        return safeFallback;
    }

    private static bool IsHttpOrHttps(Uri uri) =>
        uri.IsAbsoluteUri &&
        !uri.IsFile &&
        (uri.Scheme.Equals("http", StringComparison.OrdinalIgnoreCase) ||
         uri.Scheme.Equals("https", StringComparison.OrdinalIgnoreCase));

    private static string NormalizeText(string raw) => raw.Trim();
}

/// <summary>
/// Standard HTML5 DOM parser backed by <c>AngleSharp</c> (<c>TECHNICAL-SPEC.md</c> §10.2, §10.4).
/// Executes strictly offline (no default resource loader) with bounded document size and selector length guards.
/// </summary>
public sealed class HtmlContentParser : IDisposable
{
    private readonly HtmlParserOptions _options;
    private readonly IBrowsingContext _browsingContext;
    private readonly IHtmlParser _parser;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="HtmlContentParser"/>.
    /// </summary>
    public HtmlContentParser(HtmlParserOptions? options = null)
    {
        _options = options ?? new HtmlParserOptions();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxDocumentBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxSelectorLength);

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
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        if (utf8Bytes.Length > _options.MaxDocumentBytes)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"HTML document size ({utf8Bytes.Length} bytes) exceeds MaxDocumentBytes ceiling ({_options.MaxDocumentBytes})."));
        }

        using MemoryStream stream = new(utf8Bytes.ToArray(), writable: false);
        IHtmlDocument document = await _parser.ParseDocumentAsync(stream, ct).ConfigureAwait(false);
        return new HtmlDocumentResult(document, baseUri, _options.MaxSelectorLength);
    }

    /// <summary>
    /// Parses a readable UTF-8 HTML <see cref="Stream"/> directly into an <see cref="HtmlDocumentResult"/>,
    /// enforcing <see cref="HtmlParserOptions.MaxDocumentBytes"/> incrementally.
    /// </summary>
    public async ValueTask<HtmlDocumentResult> ParseAsync(
        Stream utf8Stream,
        Uri? baseUri = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        if (utf8Stream.CanSeek && utf8Stream.Length > _options.MaxDocumentBytes)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"HTML stream size ({utf8Stream.Length} bytes) exceeds MaxDocumentBytes ceiling ({_options.MaxDocumentBytes})."));
        }

        using BoundedHtmlReadStream bounded = new(utf8Stream, _options.MaxDocumentBytes);
        IHtmlDocument document = await _parser.ParseDocumentAsync(bounded, ct).ConfigureAwait(false);
        return new HtmlDocumentResult(document, baseUri, _options.MaxSelectorLength);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _browsingContext.Dispose();
        }
    }

    private sealed class BoundedHtmlReadStream(Stream inner, long maxBytes) : Stream
    {
        private long _totalRead;

        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => _totalRead; set => throw new NotSupportedException(); }
        public override void Flush() { }

        public override int Read(byte[] buffer, int offset, int count)
        {
            int read = inner.Read(buffer, offset, count);
            Account(read);
            return read;
        }

        public override int Read(Span<byte> buffer)
        {
            int read = inner.Read(buffer);
            Account(read);
            return read;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int read = await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            Account(read);
            return read;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        private void Account(int read)
        {
            if (read <= 0)
            {
                return;
            }

            _totalRead += read;
            if (_totalRead > maxBytes)
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"HTML document stream exceeded MaxDocumentBytes ceiling ({maxBytes})."));
            }
        }
    }
}
