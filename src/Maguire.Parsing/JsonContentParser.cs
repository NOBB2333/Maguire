using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Maguire.Abstractions.Ownership;

namespace Maguire.Parsing;

/// <summary>
/// Options controlling UTF-8 JSON and NDJSON parsing limits.
/// </summary>
public sealed class JsonParserOptions
{
    /// <summary>
    /// Gets the maximum allowed JSON nesting depth (defaults to 64).
    /// </summary>
    public int MaxDepth { get; init; } = 64;

    /// <summary>
    /// Gets the maximum allowed single-line NDJSON byte length (defaults to 4 MiB).
    /// </summary>
    public int MaxLineBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>
    /// Gets optional <see cref="JsonSerializerOptions"/> overriding web defaults.
    /// </summary>
    public JsonSerializerOptions? SerializerOptions { get; init; }
}

/// <summary>
/// UTF-8 <see cref="System.Text.Json"/> and streaming NDJSON parser supporting source-generated <see cref="JsonTypeInfo{T}"/>
/// overloads and strict depth guards (<c>TECHNICAL-SPEC.md</c> §10.2).
/// </summary>
public sealed class JsonContentParser
{
    private readonly JsonParserOptions _options;
    private readonly JsonSerializerOptions _serializerOptions;

    /// <summary>
    /// Initializes a new <see cref="JsonContentParser"/>.
    /// </summary>
    public JsonContentParser(JsonParserOptions? options = null)
    {
        _options = options ?? new JsonParserOptions();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxDepth);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxLineBytes);

        if (_options.SerializerOptions is not null)
        {
            _serializerOptions = _options.SerializerOptions;
        }
        else
        {
            JsonSerializerOptions defaults = new(JsonSerializerDefaults.Web)
            {
                MaxDepth = _options.MaxDepth,
            };
            defaults.MakeReadOnly(populateMissingResolver: true);
            _serializerOptions = defaults;
        }
    }

    /// <summary>
    /// Parses a single-owner <see cref="ResponseBody"/> as JSON of type <typeparamref name="T"/>.
    /// </summary>
    public async ValueTask<T?> ParseAsync<T>(ResponseBody body, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(body);
        ct.ThrowIfCancellationRequested();

        return body.Kind switch
        {
            ResponseBodyKind.Empty => default,
            ResponseBodyKind.Buffered => ParseSpan<T>(body.ConsumeBuffered().Span),
            ResponseBodyKind.Streaming => await JsonSerializer.DeserializeAsync<T>(
                body.OpenStream(), _serializerOptions, ct).ConfigureAwait(false),
            _ => throw new InvalidOperationException($"Cannot parse JSON from ResponseBodyKind '{body.Kind}'."),
        };
    }

    /// <summary>
    /// Parses a single-owner <see cref="ResponseBody"/> using a source-generated <see cref="JsonTypeInfo{T}"/>.
    /// </summary>
    public async ValueTask<T?> ParseAsync<T>(
        ResponseBody body,
        JsonTypeInfo<T> jsonTypeInfo,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(body);
        ArgumentNullException.ThrowIfNull(jsonTypeInfo);
        ct.ThrowIfCancellationRequested();

        return body.Kind switch
        {
            ResponseBodyKind.Empty => default,
            ResponseBodyKind.Buffered => ParseSpan(body.ConsumeBuffered().Span, jsonTypeInfo),
            ResponseBodyKind.Streaming => await JsonSerializer.DeserializeAsync(
                body.OpenStream(), jsonTypeInfo, ct).ConfigureAwait(false),
            _ => throw new InvalidOperationException($"Cannot parse JSON from ResponseBodyKind '{body.Kind}'."),
        };
    }

    /// <summary>
    /// Parses a UTF-8 JSON byte span with strict depth enforcement via <see cref="Utf8JsonReader"/>.
    /// </summary>
    public T? ParseSpan<T>(ReadOnlySpan<byte> utf8Json, JsonTypeInfo<T>? jsonTypeInfo = null)
    {
        if (utf8Json.IsEmpty)
        {
            return default;
        }

        Utf8JsonReader reader = new(utf8Json, new JsonReaderOptions
        {
            MaxDepth = _options.MaxDepth,
            CommentHandling = JsonCommentHandling.Disallow,
            AllowTrailingCommas = false,
        });

        return jsonTypeInfo is not null
            ? JsonSerializer.Deserialize(ref reader, jsonTypeInfo)
            : JsonSerializer.Deserialize<T>(ref reader, _serializerOptions);
    }

    /// <summary>
    /// Streams newline-delimited JSON (<c>NDJSON</c>) records from a <see cref="ResponseBody"/>.
    /// </summary>
    public async IAsyncEnumerable<T> ParseNdjsonAsync<T>(
        ResponseBody body,
        JsonTypeInfo<T>? jsonTypeInfo = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(body);
        ct.ThrowIfCancellationRequested();

        if (body.Kind == ResponseBodyKind.Empty)
        {
            yield break;
        }

        if (body.Kind == ResponseBodyKind.Buffered)
        {
            ReadOnlyMemory<byte> slice = body.ConsumeBuffered();
            using MemoryStream ms = new(slice.ToArray(), writable: false);
            await foreach (T item in ParseNdjsonAsync(ms, jsonTypeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }

            yield break;
        }

        if (body.Kind == ResponseBodyKind.Streaming)
        {
            await foreach (T item in ParseNdjsonAsync(body.OpenStream(), jsonTypeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }

            yield break;
        }

        throw new InvalidOperationException($"Cannot parse NDJSON from ResponseBodyKind '{body.Kind}'.");
    }

    /// <summary>
    /// Streams newline-delimited JSON (<c>NDJSON</c>) records from a readable UTF-8 <see cref="Stream"/>,
    /// enforcing <see cref="JsonParserOptions.MaxLineBytes"/> incrementally before buffering beyond the limit.
    /// </summary>
    public async IAsyncEnumerable<T> ParseNdjsonAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? jsonTypeInfo = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);

        int readChunkSize = Math.Clamp(_options.MaxLineBytes + 1, 256, 64 * 1024);
        byte[] readBuffer = ArrayPool<byte>.Shared.Rent(readChunkSize);
        byte[] lineBuffer = ArrayPool<byte>.Shared.Rent(Math.Min(_options.MaxLineBytes, 4096));
        int lineLength = 0;
        int bomIndex = 0;
        bool checkingBom = true;

        try
        {
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                int bytesRead = await utf8Stream.ReadAsync(readBuffer.AsMemory(0, readChunkSize), ct).ConfigureAwait(false);
                if (bytesRead == 0)
                {
                    break;
                }

                int chunkOffset = 0;
                int chunkRemaining = bytesRead;

                if (checkingBom)
                {
                    while (bomIndex < 3 && chunkRemaining > 0)
                    {
                        byte expected = bomIndex switch
                        {
                            0 => 0xEF,
                            1 => 0xBB,
                            _ => 0xBF,
                        };
                        if (readBuffer[chunkOffset] == expected)
                        {
                            bomIndex++;
                            chunkOffset++;
                            chunkRemaining--;
                        }
                        else
                        {
                            if (bomIndex > 0)
                            {
                                ReadOnlySpan<byte> prefix = bomIndex == 1 ? [0xEF] : [0xEF, 0xBB];
                                AppendToLineBuffer(ref lineBuffer, ref lineLength, prefix, _options.MaxLineBytes);
                            }

                            checkingBom = false;
                            break;
                        }
                    }

                    if (bomIndex == 3)
                    {
                        checkingBom = false;
                    }
                    else if (chunkRemaining == 0)
                    {
                        continue;
                    }
                }

                while (chunkRemaining > 0)
                {
                    int nlIdx = Array.IndexOf(readBuffer, (byte)'\n', chunkOffset, chunkRemaining);
                    if (nlIdx < 0)
                    {
                        AppendToLineBuffer(
                            ref lineBuffer,
                            ref lineLength,
                            readBuffer.AsSpan(chunkOffset, chunkRemaining),
                            _options.MaxLineBytes);
                        break;
                    }

                    int segmentLen = nlIdx - chunkOffset;
                    AppendToLineBuffer(
                        ref lineBuffer,
                        ref lineLength,
                        readBuffer.AsSpan(chunkOffset, segmentLen),
                        _options.MaxLineBytes);

                    int effectiveLength = lineLength;
                    if (effectiveLength > 0 && lineBuffer[effectiveLength - 1] == (byte)'\r')
                    {
                        effectiveLength--;
                    }

                    if (!IsUtf8WhiteSpace(lineBuffer.AsSpan(0, effectiveLength)))
                    {
                        T? item = ParseSpan(lineBuffer.AsSpan(0, effectiveLength), jsonTypeInfo);
                        if (item is not null)
                        {
                            yield return item;
                        }
                    }

                    lineLength = 0;
                    chunkOffset = nlIdx + 1;
                    chunkRemaining = bytesRead - chunkOffset;
                }
            }

            if (checkingBom && bomIndex > 0)
            {
                byte[] prefix = bomIndex == 1 ? [0xEF] : [0xEF, 0xBB];
                AppendToLineBuffer(ref lineBuffer, ref lineLength, prefix, _options.MaxLineBytes);
            }

            if (lineLength > 0)
            {
                int effectiveLength = lineLength;
                if (effectiveLength > 0 && lineBuffer[effectiveLength - 1] == (byte)'\r')
                {
                    effectiveLength--;
                }

                ReadOnlySpan<byte> finalSpan = lineBuffer.AsSpan(0, effectiveLength);
                if (!IsUtf8WhiteSpace(finalSpan))
                {
                    T? item = ParseSpan(finalSpan, jsonTypeInfo);
                    if (item is not null)
                    {
                        yield return item;
                    }
                }
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(readBuffer);
            ArrayPool<byte>.Shared.Return(lineBuffer);
        }
    }

    private static void AppendToLineBuffer(
        ref byte[] lineBuffer,
        ref int lineLength,
        ReadOnlySpan<byte> segment,
        int maxLineBytes)
    {
        if (segment.IsEmpty)
        {
            return;
        }

        if (segment.Length > maxLineBytes - lineLength)
        {
            throw new InvalidOperationException(
                $"NDJSON line byte length exceeds MaxLineBytes ceiling {maxLineBytes}.");
        }

        int required = lineLength + segment.Length;
        if (required > lineBuffer.Length)
        {
            int nextSize = Math.Min(maxLineBytes, Math.Max(required, lineBuffer.Length * 2));
            byte[] grown = ArrayPool<byte>.Shared.Rent(nextSize);
            lineBuffer.AsSpan(0, lineLength).CopyTo(grown);
            ArrayPool<byte>.Shared.Return(lineBuffer);
            lineBuffer = grown;
        }

        segment.CopyTo(lineBuffer.AsSpan(lineLength));
        lineLength += segment.Length;
    }

    private static bool IsUtf8WhiteSpace(ReadOnlySpan<byte> span)
    {
        bool hasNonAscii = false;
        foreach (byte b in span)
        {
            if (b is >= 0x21 and <= 0x7F)
            {
                return false;
            }

            if (b > 0x7F)
            {
                hasNonAscii = true;
                break;
            }
        }

        return !hasNonAscii || string.IsNullOrWhiteSpace(Encoding.UTF8.GetString(span));
    }
}
