using System.Buffers;
using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.Loader;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Maguire.Abstractions.Ownership;

namespace Maguire.Parsing;

/// <summary>
/// Options controlling UTF-8 JSON, streaming JSON array, and NDJSON parsing limits.
/// </summary>
public sealed class JsonParserOptions
{
    /// <summary>
    /// Gets the maximum allowed JSON nesting depth (defaults to 64).
    /// </summary>
    public int MaxDepth { get; init; } = 64;

    /// <summary>
    /// Gets the maximum allowed single JSON payload or array element byte length (defaults to 16 MiB).
    /// </summary>
    public long MaxPayloadBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>
    /// Gets the maximum allowed single-line NDJSON byte length (defaults to 4 MiB).
    /// </summary>
    public int MaxLineBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>
    /// Gets an optional total stream byte ceiling across a JSON array or NDJSON stream.
    /// </summary>
    public long? MaxStreamBytes { get; init; }

    /// <summary>
    /// Gets optional <see cref="JsonSerializerOptions"/> overriding web defaults.
    /// </summary>
    public JsonSerializerOptions? SerializerOptions { get; init; }
}

/// <summary>
/// UTF-8 <see cref="System.Text.Json"/>, streaming JSON array, and streaming NDJSON parser supporting
/// source-generated <see cref="JsonTypeInfo{T}"/> overloads with strict depth and payload size guards
/// (<c>TECHNICAL-SPEC.md</c> §10.2).
/// </summary>
public sealed class JsonContentParser
{
    private static readonly ConditionalWeakTable<AssemblyLoadContext, ConcurrentDictionary<int, JsonSerializerOptions>> StaticCollectibleOptions = new();
    private static readonly ConditionalWeakTable<AssemblyLoadContext, object> StaticRegisteredUnloadingAlcs = new();
    private static readonly object EvictionSentinel = new();

    private readonly JsonParserOptions _options;
    private readonly JsonReaderOptions _readerOptions;
    private readonly JsonSerializerOptions _serializerOptions;

    /// <summary>
    /// Initializes a new <see cref="JsonContentParser"/>.
    /// </summary>
    public JsonContentParser(JsonParserOptions? options = null)
    {
        _options = options ?? new JsonParserOptions();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxDepth);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxPayloadBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxLineBytes);
        if (_options.MaxStreamBytes.HasValue)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxStreamBytes.Value);
        }

        _readerOptions = new JsonReaderOptions
        {
            MaxDepth = _options.MaxDepth,
            CommentHandling = JsonCommentHandling.Disallow,
            AllowTrailingCommas = false,
        };

        if (_options.SerializerOptions is not null)
        {
            _serializerOptions = _options.SerializerOptions;
        }
        else
        {
            _serializerOptions = CreateDefaultSerializerOptions(_options.MaxDepth);
        }
    }

    /// <summary>
    /// Parses a single-owner <see cref="ResponseBody"/> as JSON of type <typeparamref name="T"/>,
    /// enforcing <see cref="JsonParserOptions.MaxDepth"/> and <see cref="JsonParserOptions.MaxPayloadBytes"/>.
    /// </summary>
    public async ValueTask<T?> ParseAsync<T>(ResponseBody body, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(body);
        ct.ThrowIfCancellationRequested();

        return body.Kind switch
        {
            ResponseBodyKind.Empty => default,
            ResponseBodyKind.Buffered => ParseSpan<T>(body.ConsumeBuffered().Span),
            ResponseBodyKind.Streaming => await ParseStreamAsync<T>(body.OpenStream(), jsonTypeInfo: null, ct).ConfigureAwait(false),
            _ => throw new InvalidOperationException($"Cannot parse JSON from ResponseBodyKind '{body.Kind}'."),
        };
    }

    /// <summary>
    /// Parses a single-owner <see cref="ResponseBody"/> using a source-generated <see cref="JsonTypeInfo{T}"/>,
    /// strictly enforcing <see cref="JsonParserOptions.MaxDepth"/> and <see cref="JsonParserOptions.MaxPayloadBytes"/>
    /// even when <paramref name="jsonTypeInfo"/> has looser serializer options.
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
            ResponseBodyKind.Streaming => await ParseStreamAsync(body.OpenStream(), jsonTypeInfo, ct).ConfigureAwait(false),
            _ => throw new InvalidOperationException($"Cannot parse JSON from ResponseBodyKind '{body.Kind}'."),
        };
    }

    /// <summary>
    /// Parses a UTF-8 JSON byte span with strict <see cref="JsonParserOptions.MaxDepth"/> and
    /// <see cref="JsonParserOptions.MaxPayloadBytes"/> enforcement via <see cref="Utf8JsonReader"/>.
    /// </summary>
    public T? ParseSpan<T>(ReadOnlySpan<byte> utf8Json, JsonTypeInfo<T>? jsonTypeInfo = null)
    {
        if (utf8Json.Length > _options.MaxPayloadBytes)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"JSON payload length ({utf8Json.Length} bytes) exceeds MaxPayloadBytes ceiling ({_options.MaxPayloadBytes})."));
        }

        if (utf8Json.IsEmpty)
        {
            return default;
        }

        ReadOnlySpan<byte> normalized = StripUtf8Bom(utf8Json);
        if (normalized.IsEmpty)
        {
            return default;
        }

        // Always validate through Utf8JsonReader with _readerOptions so MaxDepth is enforced even when a custom JsonTypeInfo has looser options.
        Utf8JsonReader reader = new(normalized, _readerOptions);
        T? result = jsonTypeInfo is not null
            ? JsonSerializer.Deserialize(ref reader, jsonTypeInfo)
            : JsonSerializer.Deserialize<T>(ref reader, ResolveSerializerOptions<T>());

        if (reader.Read())
        {
            throw new JsonException($"Unexpected trailing JSON token '{reader.TokenType}'.");
        }

        return result;
    }

    private JsonSerializerOptions ResolveSerializerOptions<T>()
    {
        if (_options.SerializerOptions is not null || !typeof(T).IsCollectible)
        {
            return _serializerOptions;
        }

        Type targetType = typeof(T);
        AssemblyLoadContext? singleAlc = null;
        bool multipleAlcs = false;
        FindCollectibleContexts(targetType, ref singleAlc, ref multipleAlcs);

        if (!multipleAlcs && singleAlc is not null)
        {
            ConcurrentDictionary<int, JsonSerializerOptions> perDepth =
                StaticCollectibleOptions.GetOrCreateValue(singleAlc);
            return perDepth.GetOrAdd(_options.MaxDepth, static depth => CreateDefaultSerializerOptions(depth));
        }

        return CreateDefaultSerializerOptions(_options.MaxDepth);
    }

    private static JsonSerializerOptions CreateDefaultSerializerOptions(int maxDepth)
    {
        JsonSerializerOptions defaults = new(JsonSerializerDefaults.Web)
        {
            MaxDepth = maxDepth,
            // CRITICAL: Distinct DefaultJsonTypeInfoResolver prevents STJ from sharing _cachingContext across ALCs.
            TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
        };
        defaults.MakeReadOnly();
        return defaults;
    }

    private static void FindCollectibleContexts(
        Type type,
        ref AssemblyLoadContext? singleAlc,
        ref bool multipleAlcs)
    {
        AssemblyLoadContext? alc = AssemblyLoadContext.GetLoadContext(type.Assembly);
        if (alc is { IsCollectible: true })
        {
            EnsureUnloadingHook(alc);
            if (singleAlc is null)
            {
                singleAlc = alc;
            }
            else if (!ReferenceEquals(singleAlc, alc))
            {
                multipleAlcs = true;
            }
        }

        if (type.HasElementType && type.GetElementType() is { } elementType)
        {
            FindCollectibleContexts(elementType, ref singleAlc, ref multipleAlcs);
        }

        if (type.IsGenericType)
        {
            Type[] args = type.GetGenericArguments();
            for (int i = 0; i < args.Length; i++)
            {
                FindCollectibleContexts(args[i], ref singleAlc, ref multipleAlcs);
            }
        }
    }

    private static void EnsureUnloadingHook(AssemblyLoadContext alc)
    {
        // Strictly static Unloading callback so long-lived JsonContentParser instances are NEVER captured!
        StaticRegisteredUnloadingAlcs.GetValue(alc, static ctx =>
        {
            ctx.Unloading += static unloadingCtx =>
            {
                StaticCollectibleOptions.Remove(unloadingCtx);
                StjMemberAccessorEvictor.EvictUnloadedContextEntries(unloadingCtx);
            };
            return EvictionSentinel;
        });
    }

    private static class StjMemberAccessorEvictor
    {
        private static readonly Lock Gate = new();
        private static Action<AssemblyLoadContext>? _targetedEvictor;
        private static Action? _fallbackClear;
        private static bool _initialized;

        public static void EvictUnloadedContextEntries(AssemblyLoadContext unloadedContext)
        {
            EnsureInitialized();
            if (_targetedEvictor is { } evict)
            {
                evict(unloadedContext);
                return;
            }

            _fallbackClear?.Invoke();
        }

        private static void EnsureInitialized()
        {
            if (Volatile.Read(ref _initialized))
            {
                return;
            }

            lock (Gate)
            {
                if (_initialized)
                {
                    return;
                }

                Assembly stjAsm = typeof(JsonSerializerOptions).Assembly;
                Type? memberAccessorType = stjAsm.GetType("System.Text.Json.Serialization.Metadata.MemberAccessor", throwOnError: false);
                object? instance = memberAccessorType?.GetField("s_instance", BindingFlags.Static | BindingFlags.NonPublic)?.GetValue(null);
                if (instance is null)
                {
                    return;
                }

                MethodInfo? clearMethod = instance.GetType().GetMethod(
                    "Clear",
                    BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
                    binder: null,
                    types: Type.EmptyTypes,
                    modifiers: null);
                if (clearMethod is not null)
                {
                    _fallbackClear = clearMethod.CreateDelegate<Action>(instance);
                }

                object? outerCache = instance.GetType().GetField("_cache", BindingFlags.Instance | BindingFlags.NonPublic)?.GetValue(instance);
                object? innerDict = outerCache?.GetType().GetField("_cache", BindingFlags.Instance | BindingFlags.NonPublic)?.GetValue(outerCache);
                if (innerDict is not null)
                {
                    Type dictType = innerDict.GetType();
                    if (dictType.IsGenericType && dictType.GetGenericTypeDefinition() == typeof(ConcurrentDictionary<,>))
                    {
                        Type[] args = dictType.GetGenericArguments();
                        if (args.Length == 2 && args[0] == typeof((string, Type, MemberInfo)))
                        {
                            MethodInfo? builder = typeof(StjMemberAccessorEvictor).GetMethod(
                                nameof(CreateTypedEvictor),
                                BindingFlags.Static | BindingFlags.NonPublic);
                            if (builder is not null)
                            {
                                _targetedEvictor = builder.MakeGenericMethod(args[1]).Invoke(null, [innerDict]) as Action<AssemblyLoadContext>;
                            }
                        }
                    }
                }

                Volatile.Write(ref _initialized, true);
            }
        }

        private static Action<AssemblyLoadContext> CreateTypedEvictor<TValue>(
            ConcurrentDictionary<(string, Type, MemberInfo), TValue> cache) =>
            unloadedContext =>
            {
                foreach (KeyValuePair<(string, Type, MemberInfo), TValue> pair in cache)
                {
                    (string, Type, MemberInfo) key = pair.Key;
                    if (ReferencesContext(key.Item2, unloadedContext) ||
                        MemberReferencesContext(key.Item3, unloadedContext))
                    {
                        cache.TryRemove(key, out _);
                    }
                }
            };

        private static bool MemberReferencesContext(MemberInfo? member, AssemblyLoadContext target)
        {
            if (member is null)
            {
                return false;
            }

            if (ReferencesContext(member.DeclaringType, target) ||
                ReferencesContext(member.ReflectedType, target))
            {
                return true;
            }

            if (member is MethodBase { IsGenericMethod: true } method)
            {
                Type[] methodArgs = method.GetGenericArguments();
                for (int i = 0; i < methodArgs.Length; i++)
                {
                    if (ReferencesContext(methodArgs[i], target))
                    {
                        return true;
                    }
                }
            }

            return false;
        }

        private static bool ReferencesContext(Type? type, AssemblyLoadContext target)
        {
            if (type is null || !type.IsCollectible)
            {
                return false;
            }

            if (ReferenceEquals(AssemblyLoadContext.GetLoadContext(type.Assembly), target))
            {
                return true;
            }

            if (type.HasElementType && ReferencesContext(type.GetElementType(), target))
            {
                return true;
            }

            if (type.IsGenericType)
            {
                Type[] args = type.GetGenericArguments();
                for (int i = 0; i < args.Length; i++)
                {
                    if (ReferencesContext(args[i], target))
                    {
                        return true;
                    }
                }
            }

            return false;
        }
    }

    /// <summary>
    /// Streams items from either a root JSON array (<c>[...]</c>) or newline-delimited JSON (<c>NDJSON</c>)
    /// in a <see cref="ResponseBody"/> without whole-file buffering.
    /// </summary>
    public async IAsyncEnumerable<T> ParseSequenceAsync<T>(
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
            await foreach (T item in ParseSequenceAsync(ms, jsonTypeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }

            yield break;
        }

        if (body.Kind == ResponseBodyKind.Streaming)
        {
            await foreach (T item in ParseSequenceAsync(body.OpenStream(), jsonTypeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }

            yield break;
        }

        throw new InvalidOperationException($"Cannot parse JSON sequence from ResponseBodyKind '{body.Kind}'.");
    }

    /// <summary>
    /// Streams items from either a root JSON array (<c>[...]</c>) or newline-delimited JSON (<c>NDJSON</c>)
    /// from <paramref name="utf8Stream"/> without buffering the entire stream.
    /// </summary>
    public async IAsyncEnumerable<T> ParseSequenceAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? jsonTypeInfo = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        List<byte> prefix = new(16);
        byte[] single = new byte[1];
        byte firstSignificant = 0;

        while (true)
        {
            int read = await utf8Stream.ReadAsync(single.AsMemory(0, 1), ct).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            byte b = single[0];
            prefix.Add(b);

            if (prefix.Count <= 3 &&
                ((prefix.Count == 1 && b == 0xEF) ||
                 (prefix.Count == 2 && prefix[0] == 0xEF && b == 0xBB) ||
                 (prefix.Count == 3 && prefix[0] == 0xEF && prefix[1] == 0xBB && b == 0xBF)))
            {
                continue;
            }

            if (b is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n')
            {
                if (prefix.Count > 4096)
                {
                    throw new JsonException("Excessive leading whitespace in JSON sequence stream.");
                }

                continue;
            }

            firstSignificant = b;
            break;
        }

        if (firstSignificant == 0)
        {
            yield break;
        }

        using PrependedReadStream combined = new(prefix.ToArray(), utf8Stream);
        if (firstSignificant == (byte)'[')
        {
            await foreach (T item in ParseArrayAsync(combined, jsonTypeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }
        }
        else
        {
            await foreach (T item in ParseNdjsonAsync(combined, jsonTypeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }
        }
    }

    /// <summary>
    /// Streams elements incrementally from a JSON array (<c>[...]</c>) <see cref="ResponseBody"/>,
    /// enforcing per-element <see cref="JsonParserOptions.MaxPayloadBytes"/> and <see cref="JsonParserOptions.MaxDepth"/>.
    /// </summary>
    public async IAsyncEnumerable<T> ParseArrayAsync<T>(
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
            await foreach (T item in ParseArrayAsync(ms, jsonTypeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }

            yield break;
        }

        if (body.Kind == ResponseBodyKind.Streaming)
        {
            await foreach (T item in ParseArrayAsync(body.OpenStream(), jsonTypeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }

            yield break;
        }

        throw new InvalidOperationException($"Cannot parse JSON array from ResponseBodyKind '{body.Kind}'.");
    }

    /// <summary>
    /// Streams elements incrementally from a UTF-8 JSON array (<c>[...]</c>) <see cref="Stream"/> using
    /// <see cref="Utf8JsonReader"/> + <see cref="JsonReaderState"/>, enforcing per-element
    /// <see cref="JsonParserOptions.MaxPayloadBytes"/>, <see cref="JsonParserOptions.MaxDepth"/>, and
    /// <see cref="JsonParserOptions.MaxStreamBytes"/> even with custom <see cref="JsonTypeInfo{T}"/>.
    /// </summary>
    public async IAsyncEnumerable<T> ParseArrayAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? jsonTypeInfo = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        int maxElementBytes = (int)Math.Min(_options.MaxPayloadBytes, int.MaxValue - 4096);
        int maxWorkingBufferBytes = maxElementBytes + 4096;
        using PooledBufferHolder bufferHolder = new(Math.Min(16 * 1024, maxWorkingBufferBytes));
        int buffered = 0;
        bool isFinalBlock = false;
        long totalStreamBytes = 0L;
        bool strippedBom = false;

        JsonReaderState state = new(_readerOptions);
        bool opened = false;

        while (!opened)
        {
            if (buffered == 0 && !isFinalBlock)
            {
                (buffered, isFinalBlock, totalStreamBytes) = await ReadMoreAsync(
                    utf8Stream,
                    bufferHolder,
                    buffered,
                    maxWorkingBufferBytes,
                    totalStreamBytes,
                    ct).ConfigureAwait(false);

                byte[] buf = bufferHolder.Buffer;
                if (!strippedBom && buffered >= 3 && buf[0] == 0xEF && buf[1] == 0xBB && buf[2] == 0xBF)
                {
                    buf.AsSpan(3, buffered - 3).CopyTo(buf);
                    buffered -= 3;
                }

                strippedBom = true;
            }

            ArrayScanOutcome openResult = TryConsumeStartArray(bufferHolder.Buffer.AsSpan(0, buffered), isFinalBlock, state);
            if (openResult.Kind == ScanKind.NeedMoreBytes)
            {
                if (isFinalBlock)
                {
                    throw new JsonException("Unexpected end of JSON array stream.");
                }

                (buffered, isFinalBlock, totalStreamBytes) = await ReadMoreAsync(
                    utf8Stream,
                    bufferHolder,
                    buffered,
                    maxWorkingBufferBytes,
                    totalStreamBytes,
                    ct).ConfigureAwait(false);
                continue;
            }

            state = openResult.NextState;
            ConsumePrefix(bufferHolder.Buffer, ref buffered, openResult.Consumed);
            opened = true;
        }

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            ArrayScanOutcome scan = TryScanNextArrayElement(bufferHolder.Buffer.AsSpan(0, buffered), isFinalBlock, state, maxElementBytes);
            if (scan.Kind == ScanKind.NeedMoreBytes)
            {
                if (isFinalBlock)
                {
                    throw new JsonException("Truncated JSON array stream.");
                }

                if (scan.ElementStart == 0)
                {
                    int wsOnly = CountLeadingWhitespace(bufferHolder.Buffer.AsSpan(0, buffered));
                    if (wsOnly > 0)
                    {
                        ConsumePrefix(bufferHolder.Buffer, ref buffered, wsOnly);
                    }
                }

                if (buffered > maxElementBytes)
                {
                    throw new InvalidOperationException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"JSON array element exceeded MaxPayloadBytes ceiling ({_options.MaxPayloadBytes})."));
                }

                (buffered, isFinalBlock, totalStreamBytes) = await ReadMoreAsync(
                    utf8Stream,
                    bufferHolder,
                    buffered,
                    maxWorkingBufferBytes,
                    totalStreamBytes,
                    ct).ConfigureAwait(false);
                continue;
            }

            if (scan.Kind == ScanKind.EndOfArray)
            {
                state = scan.NextState;
                ConsumePrefix(bufferHolder.Buffer, ref buffered, scan.Consumed);

                while (!isFinalBlock)
                {
                    (buffered, isFinalBlock, totalStreamBytes) = await ReadMoreAsync(
                        utf8Stream,
                        bufferHolder,
                        buffered,
                        maxWorkingBufferBytes,
                        totalStreamBytes,
                        ct).ConfigureAwait(false);

                    if (buffered > 0)
                    {
                        ValidateTrailingAfterArrayEnd(bufferHolder.Buffer.AsSpan(0, buffered), isFinalBlock, ref state, out int trailingConsumed);
                        ConsumePrefix(bufferHolder.Buffer, ref buffered, trailingConsumed);
                    }
                }

                if (buffered > 0)
                {
                    ValidateTrailingAfterArrayEnd(bufferHolder.Buffer.AsSpan(0, buffered), isFinalBlock: true, ref state, out _);
                }

                yield break;
            }

            if (scan.ElementLength > maxElementBytes)
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"JSON array element size ({scan.ElementLength} bytes) exceeded MaxPayloadBytes ceiling ({_options.MaxPayloadBytes})."));
            }

            T? item = ParseSpan(bufferHolder.Buffer.AsSpan(scan.ElementStart, scan.ElementLength), jsonTypeInfo);
            state = scan.NextState;
            ConsumePrefix(bufferHolder.Buffer, ref buffered, scan.Consumed);
            if (item is not null)
            {
                yield return item;
            }
        }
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
    /// enforcing <see cref="JsonParserOptions.MaxLineBytes"/>, <see cref="JsonParserOptions.MaxPayloadBytes"/>,
    /// and <see cref="JsonParserOptions.MaxStreamBytes"/> incrementally before buffering beyond limits.
    /// </summary>
    public async IAsyncEnumerable<T> ParseNdjsonAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? jsonTypeInfo = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);

        int effectiveMaxLineBytes = (int)Math.Min(_options.MaxLineBytes, _options.MaxPayloadBytes);
        int readChunkSize = Math.Clamp(effectiveMaxLineBytes + 1, 256, 64 * 1024);
        byte[] readBuffer = ArrayPool<byte>.Shared.Rent(readChunkSize);
        byte[] lineBuffer = ArrayPool<byte>.Shared.Rent(Math.Min(effectiveMaxLineBytes, 4096));
        int lineLength = 0;
        int bomIndex = 0;
        bool checkingBom = true;
        long totalStreamBytes = 0;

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

                totalStreamBytes += bytesRead;
                if (_options.MaxStreamBytes.HasValue && totalStreamBytes > _options.MaxStreamBytes.Value)
                {
                    throw new InvalidOperationException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"NDJSON stream exceeded MaxStreamBytes ceiling ({_options.MaxStreamBytes.Value})."));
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
                                AppendToLineBuffer(ref lineBuffer, ref lineLength, prefix, effectiveMaxLineBytes);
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
                            effectiveMaxLineBytes);
                        break;
                    }

                    int segmentLen = nlIdx - chunkOffset;
                    AppendToLineBuffer(
                        ref lineBuffer,
                        ref lineLength,
                        readBuffer.AsSpan(chunkOffset, segmentLen),
                        effectiveMaxLineBytes);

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
                AppendToLineBuffer(ref lineBuffer, ref lineLength, prefix, effectiveMaxLineBytes);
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

    private async ValueTask<T?> ParseStreamAsync<T>(Stream utf8Stream, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken ct)
    {
        int maxBytes = (int)Math.Min(_options.MaxPayloadBytes, int.MaxValue);
        int initialCap = utf8Stream.CanSeek && utf8Stream.Length > 0
            ? (int)Math.Min(utf8Stream.Length, maxBytes)
            : Math.Min(16 * 1024, maxBytes);
        initialCap = Math.Max(initialCap, 1);

        byte[] buffer = ArrayPool<byte>.Shared.Rent(initialCap);
        int total = 0;

        try
        {
            while (true)
            {
                if (total == maxBytes)
                {
                    byte[] probe = new byte[1];
                    int extra = await utf8Stream.ReadAsync(probe.AsMemory(0, 1), ct).ConfigureAwait(false);
                    if (extra > 0)
                    {
                        throw new InvalidOperationException(
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"JSON stream exceeded MaxPayloadBytes ceiling ({_options.MaxPayloadBytes})."));
                    }

                    break;
                }

                if (total == buffer.Length)
                {
                    int nextCap = (int)Math.Min((long)buffer.Length * 2, maxBytes);
                    byte[] grown = ArrayPool<byte>.Shared.Rent(nextCap);
                    buffer.AsSpan(0, total).CopyTo(grown);
                    ArrayPool<byte>.Shared.Return(buffer);
                    buffer = grown;
                }

                int toRead = Math.Min(buffer.Length - total, maxBytes - total);
                int read = await utf8Stream.ReadAsync(buffer.AsMemory(total, toRead), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                total += read;
            }

            return ParseSpan(buffer.AsSpan(0, total), jsonTypeInfo);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async ValueTask<(int Buffered, bool IsFinal, long TotalRead)> ReadMoreAsync(
        Stream stream,
        PooledBufferHolder bufferHolder,
        int buffered,
        int maxBufferBytes,
        long totalStreamBytes,
        CancellationToken ct)
    {
        if (buffered == bufferHolder.Buffer.Length)
        {
            if (bufferHolder.Buffer.Length >= maxBufferBytes)
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"JSON array element exceeded MaxPayloadBytes ceiling ({_options.MaxPayloadBytes})."));
            }

            int nextSize = (int)Math.Min((long)bufferHolder.Buffer.Length * 2, maxBufferBytes);
            bufferHolder.Grow(nextSize, buffered);
        }

        byte[] activeBuffer = bufferHolder.Buffer;
        int read = await stream.ReadAsync(activeBuffer.AsMemory(buffered, activeBuffer.Length - buffered), ct).ConfigureAwait(false);
        if (read == 0)
        {
            return (buffered, IsFinal: true, totalStreamBytes);
        }

        totalStreamBytes += read;
        if (_options.MaxStreamBytes.HasValue && totalStreamBytes > _options.MaxStreamBytes.Value)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"JSON array stream exceeded MaxStreamBytes ceiling ({_options.MaxStreamBytes.Value})."));
        }

        return (buffered + read, IsFinal: false, totalStreamBytes);
    }

    private static ArrayScanOutcome TryConsumeStartArray(ReadOnlySpan<byte> span, bool isFinalBlock, JsonReaderState state)
    {
        Utf8JsonReader reader = new(span, isFinalBlock, state);
        if (!reader.Read())
        {
            return new ArrayScanOutcome(ScanKind.NeedMoreBytes, 0, 0, 0, state);
        }

        if (reader.TokenType != JsonTokenType.StartArray)
        {
            throw new JsonException($"Expected JSON array start token '[' but found '{reader.TokenType}'.");
        }

        return new ArrayScanOutcome(ScanKind.ElementFound, 0, 0, (int)reader.BytesConsumed, reader.CurrentState);
    }

    private ArrayScanOutcome TryScanNextArrayElement(
        ReadOnlySpan<byte> span,
        bool isFinalBlock,
        JsonReaderState state,
        int maxElementBytes)
    {
        Utf8JsonReader reader = new(span, isFinalBlock, state);
        if (!reader.Read())
        {
            return new ArrayScanOutcome(ScanKind.NeedMoreBytes, 0, 0, 0, state);
        }

        if (reader.TokenType == JsonTokenType.EndArray)
        {
            return new ArrayScanOutcome(ScanKind.EndOfArray, 0, 0, (int)reader.BytesConsumed, reader.CurrentState);
        }

        int elemStart = (int)reader.TokenStartIndex;
        if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
        {
            int elementDepth = reader.CurrentDepth;
            while (true)
            {
                if (!reader.Read())
                {
                    if (span.Length - elemStart > maxElementBytes)
                    {
                        throw new InvalidOperationException(
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"JSON array element exceeded MaxPayloadBytes ceiling ({_options.MaxPayloadBytes})."));
                    }

                    return new ArrayScanOutcome(ScanKind.NeedMoreBytes, elemStart, 0, 0, state);
                }

                if (reader.CurrentDepth == elementDepth &&
                    reader.TokenType is JsonTokenType.EndObject or JsonTokenType.EndArray)
                {
                    break;
                }
            }
        }

        int consumed = (int)reader.BytesConsumed;
        int elemLength = consumed - elemStart;
        return new ArrayScanOutcome(ScanKind.ElementFound, elemStart, elemLength, consumed, reader.CurrentState);
    }

    private static void ValidateTrailingAfterArrayEnd(
        ReadOnlySpan<byte> span,
        bool isFinalBlock,
        ref JsonReaderState state,
        out int consumed)
    {
        Utf8JsonReader reader = new(span, isFinalBlock, state);
        while (reader.Read())
        {
            throw new JsonException($"Unexpected trailing JSON token '{reader.TokenType}' after array end.");
        }

        state = reader.CurrentState;
        consumed = (int)reader.BytesConsumed;
    }

    private static void ConsumePrefix(byte[] buffer, ref int buffered, int consumed)
    {
        if (consumed <= 0)
        {
            return;
        }

        int remaining = buffered - consumed;
        if (remaining > 0)
        {
            buffer.AsSpan(consumed, remaining).CopyTo(buffer);
        }

        buffered = Math.Max(0, remaining);
    }

    private static int CountLeadingWhitespace(ReadOnlySpan<byte> span)
    {
        int i = 0;
        while (i < span.Length && span[i] is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n')
        {
            i++;
        }

        return i;
    }

    private static ReadOnlySpan<byte> StripUtf8Bom(ReadOnlySpan<byte> span) =>
        span.Length >= 3 && span[0] == 0xEF && span[1] == 0xBB && span[2] == 0xBF
            ? span[3..]
            : span;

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

    private enum ScanKind
    {
        NeedMoreBytes = 0,
        ElementFound = 1,
        EndOfArray = 2,
    }

    private readonly struct ArrayScanOutcome(ScanKind kind, int elementStart, int elementLength, int consumed, JsonReaderState nextState)
    {
        public ScanKind Kind { get; } = kind;
        public int ElementStart { get; } = elementStart;
        public int ElementLength { get; } = elementLength;
        public int Consumed { get; } = consumed;
        public JsonReaderState NextState { get; } = nextState;
    }

    private sealed class PooledBufferHolder(int initialSize) : IDisposable
    {
        private byte[]? _buffer = ArrayPool<byte>.Shared.Rent(Math.Max(1, initialSize));

        public byte[] Buffer => _buffer ?? throw new ObjectDisposedException(nameof(PooledBufferHolder));

        public void Grow(int newSize, int validLength)
        {
            byte[] current = Buffer;
            byte[] grown = ArrayPool<byte>.Shared.Rent(newSize);
            current.AsSpan(0, validLength).CopyTo(grown);
            ArrayPool<byte>.Shared.Return(current);
            _buffer = grown;
        }

        public void Dispose()
        {
            byte[]? buf = Interlocked.Exchange(ref _buffer, null);
            if (buf is not null)
            {
                ArrayPool<byte>.Shared.Return(buf);
            }
        }
    }

    private sealed class PrependedReadStream(byte[] prefix, Stream tail) : Stream
    {
        private int _offset;

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            int rem = prefix.Length - _offset;
            if (rem > 0)
            {
                int copy = Math.Min(rem, buffer.Length);
                prefix.AsSpan(_offset, copy).CopyTo(buffer);
                _offset += copy;
                return copy;
            }

            return tail.Read(buffer);
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int rem = prefix.Length - _offset;
            if (rem > 0)
            {
                int copy = Math.Min(rem, buffer.Length);
                prefix.AsSpan(_offset, copy).CopyTo(buffer.Span);
                _offset += copy;
                return ValueTask.FromResult(copy);
            }

            return tail.ReadAsync(buffer, cancellationToken);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
