using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ownership;

namespace Maguire.Sdk;

/// <summary>
/// Single-owner SDK response wrapper returned by <see cref="ISpiderClient"/> and passed to <c>[SpiderHandler]</c>.
/// Disposing this response releases underlying streams, pooled buffers, and resource byte credits.
/// </summary>
public sealed class SpiderResponse : IAsyncDisposable, IDisposable
{
    private readonly TransportResponse _transportResponse;

    /// <summary>
    /// Initializes a new <see cref="SpiderResponse"/> wrapping a single-owner <see cref="TransportResponse"/>.
    /// </summary>
    /// <param name="transportResponse">The underlying transport response.</param>
    public SpiderResponse(TransportResponse transportResponse)
    {
        ArgumentNullException.ThrowIfNull(transportResponse);
        _transportResponse = transportResponse;
    }

    /// <summary>
    /// Gets the HTTP/transport status code.
    /// </summary>
    public int StatusCode => _transportResponse.Metadata.StatusCode;

    /// <summary>
    /// Gets the final resolved URI.
    /// </summary>
    public Uri FinalUri => _transportResponse.Metadata.FinalUri;

    /// <summary>
    /// Gets the response headers.
    /// </summary>
    public IReadOnlyDictionary<string, IReadOnlyList<string>> Headers => _transportResponse.Metadata.Headers;

    /// <summary>
    /// Gets the declared media content type when available.
    /// </summary>
    public string? ContentType => _transportResponse.Metadata.ContentType;

    /// <summary>
    /// Gets the declared content length when available.
    /// </summary>
    public long? ContentLength => _transportResponse.Metadata.ContentLength;

    /// <summary>
    /// Gets the captured transport execution timings.
    /// </summary>
    public TransportTimings Timings => _transportResponse.Metadata.Timings;

    /// <summary>
    /// Gets the underlying single-owner <see cref="ResponseBody"/>.
    /// </summary>
    public ResponseBody Body => _transportResponse.Body;

    /// <summary>
    /// Deserializes the response body as JSON of type <typeparamref name="T"/>.
    /// </summary>
    public ValueTask<T?> ReadJsonAsync<T>(CancellationToken cancellationToken = default) =>
        ReadJsonAsync<T>(SpiderJsonDefaults.ForType<T>(), cancellationToken);

    /// <summary>
    /// Deserializes the response body as JSON of type <typeparamref name="T"/> using explicit options.
    /// </summary>
    public async ValueTask<T?> ReadJsonAsync<T>(
        JsonSerializerOptions? jsonOptions,
        CancellationToken cancellationToken = default)
    {
        JsonSerializerOptions opts = jsonOptions ?? SpiderJsonDefaults.ForType<T>();
        return Body.Kind switch
        {
            ResponseBodyKind.Empty => default,
            ResponseBodyKind.Buffered => JsonSerializer.Deserialize<T>(Body.ConsumeBuffered().Span, opts),
            ResponseBodyKind.Streaming => await JsonSerializer.DeserializeAsync<T>(
                Body.OpenStream(), opts, cancellationToken).ConfigureAwait(false),
            ResponseBodyKind.Stored => throw new InvalidOperationException(
                "Stored ResponseBody cannot be deserialized directly without fetching from object store."),
            _ => throw new InvalidOperationException($"Unsupported ResponseBodyKind '{Body.Kind}'."),
        };
    }

    /// <summary>
    /// Streams JSON array items from the response body without materializing the entire payload when streaming.
    /// </summary>
    public IAsyncEnumerable<T> ReadJsonItemsAsync<T>(CancellationToken cancellationToken = default) =>
        ReadJsonItemsAsync<T>(SpiderJsonDefaults.ForType<T>(), cancellationToken);

    /// <summary>
    /// Streams JSON array items using explicit serializer options.
    /// </summary>
    public async IAsyncEnumerable<T> ReadJsonItemsAsync<T>(
        JsonSerializerOptions? jsonOptions,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        JsonSerializerOptions opts = jsonOptions ?? SpiderJsonDefaults.ForType<T>();
        if (Body.Kind == ResponseBodyKind.Empty)
        {
            yield break;
        }

        if (Body.Kind == ResponseBodyKind.Buffered)
        {
            T[]? items = JsonSerializer.Deserialize<T[]>(Body.ConsumeBuffered().Span, opts);
            if (items is null)
            {
                yield break;
            }

            foreach (T item in items)
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return item;
            }

            yield break;
        }

        if (Body.Kind == ResponseBodyKind.Streaming)
        {
            Stream stream = Body.OpenStream();
            await foreach (T? item in JsonSerializer.DeserializeAsyncEnumerable<T>(
                stream, opts, cancellationToken).ConfigureAwait(false))
            {
                if (item is not null)
                {
                    yield return item;
                }
            }

            yield break;
        }

        throw new InvalidOperationException($"Cannot stream JSON items from ResponseBodyKind '{Body.Kind}'.");
    }

    /// <summary>
    /// Reads the response payload as bytes subject to a strict <paramref name="maxBytes"/> safety ceiling.
    /// </summary>
    public async ValueTask<ReadOnlyMemory<byte>> ReadBytesAsync(
        int maxBytes = 16 * 1024 * 1024,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);

        if (Body.Kind == ResponseBodyKind.Empty)
        {
            return ReadOnlyMemory<byte>.Empty;
        }

        if (Body.Kind == ResponseBodyKind.Buffered)
        {
            ReadOnlyMemory<byte> slice = Body.ConsumeBuffered();
            if (slice.Length > maxBytes)
            {
                throw new InvalidOperationException(
                    $"Response body length {slice.Length} exceeds maxBytes limit {maxBytes}.");
            }

            // Copy out of any pooled IMemoryOwner<byte> so the returned memory remains valid after SpiderResponse.Dispose().
            return slice.ToArray();
        }

        if (Body.Kind == ResponseBodyKind.Streaming)
        {
            Stream stream = Body.OpenStream();
            using MemoryStream ms = new();
            byte[] buffer = new byte[8192];
            int total = 0;
            while (true)
            {
                int read = await stream.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                total += read;
                if (total > maxBytes)
                {
                    throw new InvalidOperationException(
                        $"Streaming response body exceeded maxBytes limit {maxBytes}.");
                }

                ms.Write(buffer, 0, read);
            }

            return ms.ToArray();
        }

        throw new InvalidOperationException($"Cannot read bytes directly from ResponseBodyKind '{Body.Kind}'.");
    }

    /// <summary>
    /// Opens a single-use readable <see cref="Stream"/> over the response payload.
    /// </summary>
    public Stream OpenStream() => Body.Kind switch
    {
        ResponseBodyKind.Empty => Stream.Null,
        ResponseBodyKind.Buffered => new MemoryStream(Body.ConsumeBuffered().ToArray(), writable: false),
        ResponseBodyKind.Streaming => Body.OpenStream(),
        _ => throw new InvalidOperationException($"Cannot open stream for ResponseBodyKind '{Body.Kind}'."),
    };

    /// <inheritdoc />
    public void Dispose() => _transportResponse.Dispose();

    /// <inheritdoc />
    public ValueTask DisposeAsync() => _transportResponse.DisposeAsync();
}

/// <summary>
/// Controlled request execution client exposed to Spider Operations and Handlers (<c>01-SPIDER-SDK.md</c> §2–3).
/// Enforces resource admission before physical send and supports post-admission single-use request builders.
/// </summary>
public interface ISpiderClient
{
    /// <summary>
    /// Sends an immutable declarative <see cref="RequestSpec"/> through the fixed RequestExecutor.
    /// </summary>
    ValueTask<SpiderResponse> SendAsync(RequestSpec request, CancellationToken ct = default);

    /// <summary>
    /// Acquires resource admission for <paramref name="target"/> first, then executes <paramref name="configureAfterAdmission"/>
    /// synchronously inside the current Attempt to construct ephemeral headers or signatures before sending.
    /// </summary>
    ValueTask<SpiderResponse> SendAsync(
        RequestTarget target,
        Action<RequestBuilder> configureAfterAdmission,
        CancellationToken ct = default);

    /// <summary>
    /// Sends <paramref name="request"/>, deserializes its JSON payload as <typeparamref name="TResponse"/>, and disposes the response.
    /// </summary>
    async ValueTask<TResponse?> SendJsonAsync<TResponse>(
        RequestSpec request,
        CancellationToken ct = default)
    {
        await using SpiderResponse response = await SendAsync(request, ct).ConfigureAwait(false);
        return await response.ReadJsonAsync<TResponse>(ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Acquires admission for <paramref name="target"/>, builds the request synchronously via <paramref name="configureAfterAdmission"/>,
    /// deserializes the JSON payload as <typeparamref name="TResponse"/>, and disposes the response.
    /// </summary>
    async ValueTask<TResponse?> SendJsonAsync<TResponse>(
        RequestTarget target,
        Action<RequestBuilder> configureAfterAdmission,
        CancellationToken ct = default)
    {
        await using SpiderResponse response = await SendAsync(target, configureAfterAdmission, ct).ConfigureAwait(false);
        return await response.ReadJsonAsync<TResponse>(ct).ConfigureAwait(false);
    }
}

/// <summary>
/// Scoped authorization session state bound to a Spider Attempt (<c>02-DOWNLOADER.md</c> §4, <c>03-EXECUTION-AND-STATE.md</c> §2).
/// </summary>
public interface ISpiderSession
{
    /// <summary>
    /// Gets the active session identifier when bound.
    /// </summary>
    string? Id { get; }

    /// <summary>
    /// Gets the isolated authorization scope.
    /// </summary>
    string AuthorizationScope { get; }

    /// <summary>
    /// Gets read-only session headers.
    /// </summary>
    IReadOnlyDictionary<string, string> Headers { get; }

    /// <summary>
    /// Reads a scoped session cookie if present.
    /// </summary>
    ValueTask<string?> GetCookieAsync(string name, CancellationToken ct = default);

    /// <summary>
    /// Sets a scoped session cookie.
    /// </summary>
    ValueTask SetCookieAsync(string name, string value, CancellationToken ct = default);

    /// <summary>
    /// Invalidates the current session so subsequent attempts reconstruct fresh credentials.
    /// </summary>
    ValueTask InvalidateAsync(CancellationToken ct = default);
}

/// <summary>
/// Asset helper surface exposed via <see cref="SpiderContext.Assets"/>.
/// </summary>
public interface ISpiderAssetClient
{
    /// <summary>
    /// Computes the SHA-256 <see cref="AssetId"/> of a readable stream without buffering the entire stream in memory.
    /// </summary>
    ValueTask<AssetId> ComputeSha256Async(Stream content, CancellationToken ct = default);
}

/// <summary>
/// Default pure-BCL implementation of <see cref="ISpiderAssetClient"/>.
/// </summary>
public sealed class DefaultSpiderAssetClient : ISpiderAssetClient
{
    /// <summary>
    /// Gets a shared stateless singleton instance.
    /// </summary>
    public static DefaultSpiderAssetClient Instance { get; } = new();

    /// <inheritdoc />
    public async ValueTask<AssetId> ComputeSha256Async(Stream content, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(content);
        byte[] hash = await SHA256.HashDataAsync(content, ct).ConfigureAwait(false);
        return AssetId.FromHashBytes(hash);
    }
}
