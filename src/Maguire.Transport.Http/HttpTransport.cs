using System.Buffers;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.Net.Http.Headers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;

namespace Maguire.Transport.Http;

/// <summary>
/// Production <see cref="ITransport"/> backed by pooled <see cref="SocketsHttpHandler"/> connection groups,
/// strict SSRF validation, header-first response reading, and fast/slow <see cref="ResponseBody"/> ownership
/// (<c>TECHNICAL-SPEC.md</c> §9.1, §10.1; <c>02-DOWNLOADER.md</c>).
/// </summary>
public sealed class HttpTransport : ITransport, IDisposable
{
    private readonly HttpTransportOptions _options;
    private readonly EndpointSecurityValidator _securityValidator;
    private readonly HttpClientConnectionGroupPool _pool;
    private readonly bool _ownsPool;

    /// <summary>
    /// Initializes a new <see cref="HttpTransport"/>.
    /// </summary>
    public HttpTransport(
        HttpTransportOptions? options = null,
        EndpointSecurityValidator? securityValidator = null,
        HttpClientConnectionGroupPool? pool = null)
    {
        _options = options ?? new HttpTransportOptions();
        _securityValidator = securityValidator ?? new EndpointSecurityValidator();
        _ownsPool = pool is null;
        _pool = pool ?? new HttpClientConnectionGroupPool(_options, _securityValidator);
    }

    /// <summary>
    /// Gets the active <see cref="EndpointSecurityValidator"/>.
    /// </summary>
    public EndpointSecurityValidator SecurityValidator => _securityValidator;

    /// <summary>
    /// Gets the active <see cref="HttpClientConnectionGroupPool"/>.
    /// </summary>
    public HttpClientConnectionGroupPool ConnectionGroupPool => _pool;

    /// <inheritdoc />
    public async ValueTask<TransportResponse> SendAsync(
        PreparedRequest request,
        TransportContext context,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        ct.ThrowIfCancellationRequested();

        if (!request.ResolvedUri.IsAbsoluteUri)
        {
            throw new InvalidOperationException($"PreparedRequest URI '{request.ResolvedUri}' must be absolute.");
        }

        await _securityValidator.ValidateOrThrowAsync(request.ResolvedUri, ct).ConfigureAwait(false);

        long maxBytes = context.MaxResponseBytes > 0
            ? context.MaxResponseBytes
            : _options.DefaultMaxResponseBytes;

        ConnectionGroupKey groupKey = ConnectionGroupKey.Create(
            request.ResolvedUri,
            context.Target.AuthorizationScope);

        ConnectionGroupLease lease = _pool.AcquireLease(groupKey);
        HttpResponseMessage? response = null;
        bool transferOwnershipToStream = false;

        long startTimestamp = Stopwatch.GetTimestamp();
        DateTimeOffset startedAtUtc = DateTimeOffset.UtcNow;

        try
        {
            using HttpRequestMessage httpRequest = BuildHttpRequest(request);

            TimeSpan headerTimeout = request.Spec.Timeout > TimeSpan.Zero && request.Spec.Timeout < _options.HeaderTimeout
                ? request.Spec.Timeout
                : _options.HeaderTimeout;

            using CancellationTokenSource headerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            headerCts.CancelAfter(headerTimeout);

            try
            {
                // HttpMessageInvoker.SendAsync returns as soon as response headers are read (ResponseHeadersRead semantics).
                response = await lease.Invoker.SendAsync(httpRequest, headerCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (!ct.IsCancellationRequested && headerCts.IsCancellationRequested)
            {
                throw new TimeoutException($"HTTP response headers timed out after {headerTimeout.TotalMilliseconds:F0} ms.", ex);
            }

            TimeSpan connectAndHeaders = Stopwatch.GetElapsedTime(startTimestamp);
            long? contentLength = response.Content.Headers.ContentLength;

            if (contentLength.HasValue && contentLength.Value > maxBytes)
            {
                throw new InvalidOperationException(
                    $"Response Content-Length {contentLength.Value} exceeds MaxResponseBytes ceiling {maxBytes}.");
            }

            IReadOnlyDictionary<string, IReadOnlyList<string>> responseHeaders = ExtractResponseHeaders(response);
            string? contentType = response.Content.Headers.ContentType?.ToString();
            string protocolVersion = $"HTTP/{response.Version}";
            Uri finalUri = response.RequestMessage?.RequestUri ?? request.ResolvedUri;

            bool useBufferedFastPath =
                request.Spec.ResponseMode == ResponseMode.Buffer ||
                (request.Spec.ResponseMode == ResponseMode.Auto &&
                 contentLength.HasValue &&
                 contentLength.Value <= _options.SmallBufferThresholdBytes);

            if (useBufferedFastPath)
            {
                long bodyStartTimestamp = Stopwatch.GetTimestamp();
                ResponseBody body = await ReadBufferedBodyAsync(
                    response,
                    contentLength,
                    maxBytes,
                    _options.ReadIdleTimeout,
                    ct).ConfigureAwait(false);

                TimeSpan bodyRead = Stopwatch.GetElapsedTime(bodyStartTimestamp);
                TimeSpan totalElapsed = Stopwatch.GetElapsedTime(startTimestamp);

                TransportTimings timings = new(
                    AdmissionWait: TimeSpan.Zero,
                    ConnectAndHeaders: connectAndHeaders,
                    BodyRead: bodyRead,
                    TotalElapsed: totalElapsed,
                    StartedAtUtc: startedAtUtc,
                    CompletedAtUtc: DateTimeOffset.UtcNow);

                TransportMetadata metadata = new(
                    (int)response.StatusCode,
                    finalUri,
                    responseHeaders,
                    contentType,
                    contentLength,
                    protocolVersion,
                    timings);

                return new TransportResponse(metadata, body);
            }
            else
            {
                Stream networkStream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
                OwnedHttpResponseStream ownedStream = new(
                    networkStream,
                    response,
                    lease,
                    maxBytes,
                    _options.ReadIdleTimeout);

                transferOwnershipToStream = true;

                TimeSpan totalElapsed = Stopwatch.GetElapsedTime(startTimestamp);
                TransportTimings timings = new(
                    AdmissionWait: TimeSpan.Zero,
                    ConnectAndHeaders: connectAndHeaders,
                    BodyRead: TimeSpan.Zero,
                    TotalElapsed: totalElapsed,
                    StartedAtUtc: startedAtUtc,
                    CompletedAtUtc: DateTimeOffset.UtcNow);

                TransportMetadata metadata = new(
                    (int)response.StatusCode,
                    finalUri,
                    responseHeaders,
                    contentType,
                    contentLength,
                    protocolVersion,
                    timings);

                ResponseBody body = ResponseBody.FromStream(ownedStream, contentLength);
                return new TransportResponse(metadata, body);
            }
        }
        finally
        {
            if (!transferOwnershipToStream)
            {
                response?.Dispose();
                lease.Dispose();
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsPool)
        {
            _pool.Dispose();
        }
    }

    private static HttpRequestMessage BuildHttpRequest(PreparedRequest request)
    {
        HttpMethod method = new(request.Spec.Method);
        HttpRequestMessage message = new(method, request.ResolvedUri);
        message.Content = CreateHttpContent(request.Body);

        foreach ((string name, IReadOnlyList<string> values) in request.EffectiveHeaders)
        {
            if (name.StartsWith("Content-", StringComparison.OrdinalIgnoreCase))
            {
                if (message.Content is not null)
                {
                    message.Content.Headers.Remove(name);
                    message.Content.Headers.TryAddWithoutValidation(name, values);
                }

                continue;
            }

            message.Headers.TryAddWithoutValidation(name, values);
        }

        return message;
    }

    private static HttpContent? CreateHttpContent(RequestBodySpec body) => body.Kind switch
    {
        RequestBodyKind.Empty => null,
        RequestBodyKind.Utf8Json => CreateMemoryContent(body.PayloadBytes, body.ContentType ?? "application/json"),
        RequestBodyKind.Bytes => CreateMemoryContent(body.PayloadBytes, body.ContentType ?? "application/octet-stream"),
        RequestBodyKind.FormUrlEncoded => new FormUrlEncodedContent(body.FormFields ?? Array.Empty<KeyValuePair<string, string>>()),
        RequestBodyKind.StoredRef => throw new NotSupportedException(
            "RequestBodyKind.StoredRef requires AssetEngine resolution (WP05) before HttpTransport transmission."),
        _ => throw new NotSupportedException($"Unsupported RequestBodyKind '{body.Kind}'."),
    };

    private static ReadOnlyMemoryContent CreateMemoryContent(ReadOnlyMemory<byte> payload, string mediaType)
    {
        ReadOnlyMemoryContent content = new(payload);
        content.Headers.ContentType = MediaTypeHeaderValue.Parse(mediaType);
        return content;
    }

    private static ReadOnlyDictionary<string, IReadOnlyList<string>> ExtractResponseHeaders(HttpResponseMessage response)
    {
        Dictionary<string, IReadOnlyList<string>> dict = new(StringComparer.OrdinalIgnoreCase);

        foreach (KeyValuePair<string, IEnumerable<string>> header in response.Headers)
        {
            dict[header.Key] = Array.AsReadOnly(header.Value.ToArray());
        }

        foreach (KeyValuePair<string, IEnumerable<string>> header in response.Content.Headers)
        {
            dict[header.Key] = Array.AsReadOnly(header.Value.ToArray());
        }

        return new ReadOnlyDictionary<string, IReadOnlyList<string>>(dict);
    }

    private static async ValueTask<ResponseBody> ReadBufferedBodyAsync(
        HttpResponseMessage response,
        long? contentLength,
        long maxBytes,
        TimeSpan readIdleTimeout,
        CancellationToken ct)
    {
        if (contentLength == 0)
        {
            return ResponseBody.Empty();
        }

        await using Stream stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);

        int initialCapacity = contentLength is > 0 and <= int.MaxValue
            ? (int)contentLength.Value
            : 4096;

        initialCapacity = Math.Clamp(initialCapacity, 256, (int)Math.Min(maxBytes, int.MaxValue));
        PooledArrayMemoryOwner owner = new(initialCapacity);
        int totalRead = 0;

        try
        {
            while (true)
            {
                if (totalRead == owner.Capacity)
                {
                    if (totalRead >= maxBytes)
                    {
                        byte[] probe = new byte[1];
                        int extra = await ReadWithIdleTimeoutAsync(stream, probe, readIdleTimeout, ct).ConfigureAwait(false);
                        if (extra > 0)
                        {
                            throw new InvalidOperationException(
                                $"Response body exceeded MaxResponseBytes ceiling {maxBytes}.");
                        }

                        break;
                    }

                    int nextCapacity = (int)Math.Min(maxBytes, Math.Max((long)owner.Capacity * 2, totalRead + 4096L));
                    owner.Grow(nextCapacity);
                }

                Memory<byte> targetSlice = owner.Buffer.AsMemory(totalRead, owner.Capacity - totalRead);
                int read = await ReadWithIdleTimeoutAsync(stream, targetSlice, readIdleTimeout, ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                totalRead += read;
                if (totalRead > maxBytes)
                {
                    throw new InvalidOperationException(
                        $"Response body exceeded MaxResponseBytes ceiling {maxBytes}.");
                }
            }

            if (totalRead == 0)
            {
                owner.Dispose();
                return ResponseBody.Empty();
            }

            return ResponseBody.FromMemoryOwner(owner, totalRead, reservedBytes: owner.Capacity);
        }
        catch
        {
            owner.Dispose();
            throw;
        }
    }

    private static async ValueTask<int> ReadWithIdleTimeoutAsync(
        Stream stream,
        Memory<byte> destination,
        TimeSpan readIdleTimeout,
        CancellationToken ct)
    {
        if (readIdleTimeout <= TimeSpan.Zero || readIdleTimeout == Timeout.InfiniteTimeSpan)
        {
            return await stream.ReadAsync(destination, ct).ConfigureAwait(false);
        }

        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        readCts.CancelAfter(readIdleTimeout);
        try
        {
            return await stream.ReadAsync(destination, readCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (!ct.IsCancellationRequested && readCts.IsCancellationRequested)
        {
            throw new TimeoutException($"HTTP response body read timed out after {readIdleTimeout.TotalMilliseconds:F0} ms.", ex);
        }
    }

    private sealed class PooledArrayMemoryOwner : IMemoryOwner<byte>
    {
        private byte[]? _buffer;
        private int _disposed;

        public PooledArrayMemoryOwner(int minimumCapacity)
        {
            _buffer = ArrayPool<byte>.Shared.Rent(minimumCapacity);
        }

        public byte[] Buffer => _buffer ?? throw new ObjectDisposedException(nameof(PooledArrayMemoryOwner));

        public int Capacity => Buffer.Length;

        public Memory<byte> Memory => Buffer;

        public void Grow(int newMinimumCapacity)
        {
            byte[] current = Buffer;
            byte[] grown = ArrayPool<byte>.Shared.Rent(newMinimumCapacity);
            System.Buffer.BlockCopy(current, 0, grown, 0, current.Length);
            _buffer = grown;
            ArrayPool<byte>.Shared.Return(current);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                byte[]? toReturn = Interlocked.Exchange(ref _buffer, null);
                if (toReturn is not null)
                {
                    ArrayPool<byte>.Shared.Return(toReturn);
                }
            }
        }
    }

    private sealed class OwnedHttpResponseStream : Stream
    {
        private readonly Stream _inner;
        private readonly HttpResponseMessage _response;
        private readonly ConnectionGroupLease _lease;
        private readonly long _maxBytes;
        private readonly TimeSpan _readIdleTimeout;
        private long _totalRead;
        private int _disposed;

        public OwnedHttpResponseStream(
            Stream inner,
            HttpResponseMessage response,
            ConnectionGroupLease lease,
            long maxBytes,
            TimeSpan readIdleTimeout)
        {
            _inner = inner;
            _response = response;
            _lease = lease;
            _maxBytes = maxBytes;
            _readIdleTimeout = readIdleTimeout;
        }

        public override bool CanRead => _inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position
        {
            get => _totalRead;
            set => throw new NotSupportedException();
        }

        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override int Read(byte[] buffer, int offset, int count)
        {
            int read = _inner.Read(buffer, offset, count);
            AccountBytes(read);
            return read;
        }

        public override int Read(Span<byte> buffer)
        {
            int read = _inner.Read(buffer);
            AccountBytes(read);
            return read;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int read = await ReadWithIdleTimeoutAsync(_inner, buffer, _readIdleTimeout, cancellationToken).ConfigureAwait(false);
            AccountBytes(read);
            return read;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        protected override void Dispose(bool disposing)
        {
            if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                try
                {
                    _inner.Dispose();
                }
                finally
                {
                    _response.Dispose();
                    _lease.Dispose();
                }
            }

            base.Dispose(disposing);
        }

        public override async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                try
                {
                    await _inner.DisposeAsync().ConfigureAwait(false);
                }
                finally
                {
                    _response.Dispose();
                    _lease.Dispose();
                }
            }

            await base.DisposeAsync().ConfigureAwait(false);
        }

        private void AccountBytes(int read)
        {
            if (read <= 0)
            {
                return;
            }

            _totalRead += read;
            if (_totalRead > _maxBytes)
            {
                throw new InvalidOperationException(
                    $"Streaming response body exceeded MaxResponseBytes ceiling {_maxBytes}.");
            }
        }
    }
}
