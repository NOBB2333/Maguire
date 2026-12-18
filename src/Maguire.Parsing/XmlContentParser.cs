using System.Xml;
using System.Xml.Linq;
using Maguire.Abstractions.Ownership;

namespace Maguire.Parsing;

/// <summary>
/// Options controlling XXE-safe XML parsing limits.
/// </summary>
public sealed class XmlParserOptions
{
    /// <summary>
    /// Gets the maximum permitted characters in a parsed XML document (defaults to 10M).
    /// </summary>
    public long MaxCharactersInDocument { get; init; } = 10 * 1024 * 1024;

    /// <summary>
    /// Gets the maximum permitted XML element nesting depth (defaults to 64).
    /// </summary>
    public int MaxDepth { get; init; } = 64;
}

/// <summary>
/// Forward-only, XXE-safe XML parser prohibiting DTDs and external entity resolution (<c>TECHNICAL-SPEC.md</c> §10.2).
/// </summary>
public sealed class XmlContentParser
{
    private readonly XmlParserOptions _options;

    /// <summary>
    /// Initializes a new <see cref="XmlContentParser"/>.
    /// </summary>
    public XmlContentParser(XmlParserOptions? options = null)
    {
        _options = options ?? new XmlParserOptions();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxCharactersInDocument);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxDepth);
    }

    /// <summary>
    /// Parses a single-owner <see cref="ResponseBody"/> into an <see cref="XDocument"/> using XXE-safe settings.
    /// </summary>
    public async ValueTask<XDocument> ParseDocumentAsync(ResponseBody body, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(body);
        ct.ThrowIfCancellationRequested();

        return body.Kind switch
        {
            ResponseBodyKind.Buffered => ParseDocument(body.ConsumeBuffered().Span),
            ResponseBodyKind.Streaming => await ParseDocumentAsync(body.OpenStream(), ct).ConfigureAwait(false),
            ResponseBodyKind.Empty => throw new XmlException("Cannot parse XML from an empty ResponseBody."),
            _ => throw new InvalidOperationException($"Cannot parse XML from ResponseBodyKind '{body.Kind}'."),
        };
    }

    /// <summary>
    /// Parses a readable UTF-8 XML <see cref="Stream"/> into an <see cref="XDocument"/> while prohibiting DTDs and enforcing max depth.
    /// </summary>
    public async ValueTask<XDocument> ParseDocumentAsync(Stream stream, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ct.ThrowIfCancellationRequested();

        using XmlReader reader = XmlReader.Create(stream, CreateSafeSettings(async: true));
        return await LoadBoundedAsync(reader, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Parses UTF-8 XML bytes into an <see cref="XDocument"/> while prohibiting DTDs and enforcing max depth.
    /// </summary>
    public XDocument ParseDocument(ReadOnlySpan<byte> utf8Xml)
    {
        if (utf8Xml.IsEmpty)
        {
            throw new XmlException("Cannot parse XML from an empty payload.");
        }

        using MemoryStream ms = new(utf8Xml.ToArray(), writable: false);
        using XmlReader reader = XmlReader.Create(ms, CreateSafeSettings(async: false));
        while (reader.Read())
        {
            if (reader.Depth > _options.MaxDepth)
            {
                throw new XmlException($"XML depth {reader.Depth} exceeds MaxDepth {_options.MaxDepth}.");
            }
        }

        ms.Position = 0;
        using XmlReader loadReader = XmlReader.Create(ms, CreateSafeSettings(async: false));
        return XDocument.Load(loadReader, LoadOptions.None);
    }

    private async ValueTask<XDocument> LoadBoundedAsync(XmlReader reader, CancellationToken ct)
    {
        // Validate depth and DTD safety across stream forward-only, buffering safe nodes into XDocument.
        // Because forward-only XmlReader cannot rewind an arbitrary network stream, wrap via depth-enforcing reader.
        using DepthValidatingXmlReader validatingReader = new(reader, _options.MaxDepth);
        return await XDocument.LoadAsync(validatingReader, LoadOptions.None, ct).ConfigureAwait(false);
    }

    private XmlReaderSettings CreateSafeSettings(bool async) => new()
    {
        Async = async,
        DtdProcessing = DtdProcessing.Prohibit,
        XmlResolver = null,
        MaxCharactersInDocument = _options.MaxCharactersInDocument,
        MaxCharactersFromEntities = 1024,
        CloseInput = false,
        IgnoreComments = true,
        IgnoreProcessingInstructions = true,
    };

    private sealed class DepthValidatingXmlReader(XmlReader inner, int maxDepth) : XmlReader
    {
        public override XmlNodeType NodeType => inner.NodeType;
        public override string LocalName => inner.LocalName;
        public override string NamespaceURI => inner.NamespaceURI;
        public override string Prefix => inner.Prefix;
        public override string Value => inner.Value;
        public override int Depth => inner.Depth;
        public override string BaseURI => inner.BaseURI;
        public override bool IsEmptyElement => inner.IsEmptyElement;
        public override int AttributeCount => inner.AttributeCount;
        public override bool EOF => inner.EOF;
        public override ReadState ReadState => inner.ReadState;
        public override XmlNameTable NameTable => inner.NameTable;

        public override string GetAttribute(int i) => inner.GetAttribute(i);
        public override string? GetAttribute(string name) => inner.GetAttribute(name);
        public override string? GetAttribute(string name, string? namespaceURI) => inner.GetAttribute(name, namespaceURI);
        public override string? LookupNamespace(string prefix) => inner.LookupNamespace(prefix);
        public override bool MoveToAttribute(string name) => inner.MoveToAttribute(name);
        public override bool MoveToAttribute(string name, string? ns) => inner.MoveToAttribute(name, ns);
        public override bool MoveToElement() => inner.MoveToElement();
        public override bool MoveToFirstAttribute() => inner.MoveToFirstAttribute();
        public override bool MoveToNextAttribute() => inner.MoveToNextAttribute();
        public override bool ReadAttributeValue() => inner.ReadAttributeValue();
        public override void ResolveEntity() => inner.ResolveEntity();

        public override bool Read()
        {
            bool moved = inner.Read();
            if (moved && inner.Depth > maxDepth)
            {
                throw new XmlException($"XML depth {inner.Depth} exceeds MaxDepth {maxDepth}.");
            }

            return moved;
        }

        public override async Task<bool> ReadAsync()
        {
            bool moved = await inner.ReadAsync().ConfigureAwait(false);
            if (moved && inner.Depth > maxDepth)
            {
                throw new XmlException($"XML depth {inner.Depth} exceeds MaxDepth {maxDepth}.");
            }

            return moved;
        }
    }
}
