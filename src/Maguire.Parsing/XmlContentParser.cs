using System.Globalization;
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

    /// <summary>
    /// Gets the maximum permitted raw input byte count (defaults to 32 MiB).
    /// </summary>
    public long MaxStreamBytes { get; init; } = 32 * 1024 * 1024;
}

/// <summary>
/// Single-pass forward-only, XXE-safe XML parser prohibiting DTDs and external entity resolution
/// (<c>TECHNICAL-SPEC.md</c> §10.2).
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
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxStreamBytes);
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
    /// Parses a readable UTF-8 XML <see cref="Stream"/> into an <see cref="XDocument"/> in a single forward-only pass
    /// while prohibiting DTDs and enforcing max depth and byte limits.
    /// </summary>
    public async ValueTask<XDocument> ParseDocumentAsync(Stream stream, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ct.ThrowIfCancellationRequested();

        if (stream.CanSeek && stream.Length > _options.MaxStreamBytes)
        {
            throw new XmlException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"XML stream size ({stream.Length} bytes) exceeds MaxStreamBytes ceiling ({_options.MaxStreamBytes})."));
        }

        using BoundedXmlReadStream bounded = new(stream, _options.MaxStreamBytes);
        using XmlReader reader = XmlReader.Create(bounded, CreateSafeSettings(async: true));
        using DepthValidatingXmlReader validatingReader = new(reader, _options.MaxDepth);
        return await XDocument.LoadAsync(validatingReader, LoadOptions.None, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Parses UTF-8 XML bytes into an <see cref="XDocument"/> in a single forward-only pass
    /// while prohibiting DTDs and enforcing max depth and byte limits.
    /// </summary>
    public XDocument ParseDocument(ReadOnlySpan<byte> utf8Xml)
    {
        if (utf8Xml.IsEmpty)
        {
            throw new XmlException("Cannot parse XML from an empty payload.");
        }

        if (utf8Xml.Length > _options.MaxStreamBytes)
        {
            throw new XmlException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"XML payload size ({utf8Xml.Length} bytes) exceeds MaxStreamBytes ceiling ({_options.MaxStreamBytes})."));
        }

        using MemoryStream ms = new(utf8Xml.ToArray(), writable: false);
        using XmlReader reader = XmlReader.Create(ms, CreateSafeSettings(async: false));
        using DepthValidatingXmlReader validatingReader = new(reader, _options.MaxDepth);
        return XDocument.Load(validatingReader, LoadOptions.None);
    }

    private XmlReaderSettings CreateSafeSettings(bool async) => new()
    {
        Async = async,
        // Prohibits all DTD declarations (blocks XXE & external entities immediately).
        DtdProcessing = DtdProcessing.Prohibit,
        XmlResolver = null,
        MaxCharactersInDocument = _options.MaxCharactersInDocument,
        // CRITICAL: In .NET XmlReaderSettings, 0 means UNLIMITED; 1 strictly caps entity expansion.
        MaxCharactersFromEntities = 1,
        CloseInput = false,
        IgnoreComments = true,
        IgnoreProcessingInstructions = true,
    };

    private sealed class BoundedXmlReadStream(Stream inner, long maxBytes) : Stream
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
                throw new XmlException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"XML stream exceeded MaxStreamBytes ceiling ({maxBytes})."));
            }
        }
    }

    private sealed class DepthValidatingXmlReader(XmlReader inner, int maxDepth) : XmlReader
    {
        public override XmlReaderSettings? Settings => inner.Settings;
        public override XmlNodeType NodeType => inner.NodeType;
        public override string LocalName => inner.LocalName;
        public override string NamespaceURI => inner.NamespaceURI;
        public override string Prefix => inner.Prefix;
        public override bool HasValue => inner.HasValue;
        public override string Value => inner.Value;
        public override int Depth => inner.Depth;
        public override string BaseURI => inner.BaseURI;
        public override bool IsEmptyElement => inner.IsEmptyElement;
        public override bool IsDefault => inner.IsDefault;
        public override char QuoteChar => inner.QuoteChar;
        public override XmlSpace XmlSpace => inner.XmlSpace;
        public override string XmlLang => inner.XmlLang;
        public override int AttributeCount => inner.AttributeCount;
        public override bool EOF => inner.EOF;
        public override ReadState ReadState => inner.ReadState;
        public override XmlNameTable NameTable => inner.NameTable;
        public override bool CanReadBinaryContent => inner.CanReadBinaryContent;
        public override bool CanReadValueChunk => inner.CanReadValueChunk;
        public override bool CanResolveEntity => inner.CanResolveEntity;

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
        public override void Close() => inner.Close();

        public override Task<string> GetValueAsync() => inner.GetValueAsync();
        public override Task<int> ReadValueChunkAsync(char[] buffer, int index, int count) => inner.ReadValueChunkAsync(buffer, index, count);
        public override Task<int> ReadContentAsBase64Async(byte[] buffer, int index, int count) => inner.ReadContentAsBase64Async(buffer, index, count);
        public override Task<int> ReadElementContentAsBase64Async(byte[] buffer, int index, int count) => inner.ReadElementContentAsBase64Async(buffer, index, count);
        public override Task<int> ReadContentAsBinHexAsync(byte[] buffer, int index, int count) => inner.ReadContentAsBinHexAsync(buffer, index, count);
        public override Task<int> ReadElementContentAsBinHexAsync(byte[] buffer, int index, int count) => inner.ReadElementContentAsBinHexAsync(buffer, index, count);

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
