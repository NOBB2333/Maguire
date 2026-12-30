using System.Buffers;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.Net.Http.Headers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Transport.Http.Internal;

namespace Maguire.Transport.Http;

/// <summary>
/// Production <see cref="ITransport"/> backed by pooled <see cref="SocketsHttpHandler"/> connection groups,
/// strict SSRF validation, bounded decompression, header-first response reading, and fast/slow <see cref="ResponseBody"/> ownership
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
            throw new InvalidOperationException(
                $"PreparedRequest URI '{EndpointSecurityValidator.SanitizeUriForError(request.ResolvedUri)}' must be absolute.");
        }

        await _securityValidator.ValidateOrThrowAsync(request.ResolvedUri, ct).ConfigureAwait(false);

        long maxBytes = context.MaxResponseBytes > 0
            ? context.MaxResponseBytes
            : _options.DefaultMaxResponseBytes;

        string? effectiveSessionId = context.SessionId ?? request.Target.SessionId ?? request.Spec.SessionAffinityKey;
        ConnectionGroupKey groupKey = ConnectionGroupKey.Create(
            request.ResolvedUri,
            context.Target.AuthorizationScope,
            tenantId: context.TenantId?.Value,
            sessionId: effectiveSessionId);

        ConnectionGroupLease lease = _pool.AcquireLease(groupKey);
        HttpResponseMessage? response = null;
        Stream? payloadStream = null;
        bool transferOwnershipToStream = false;

        long startTimestamp = Stopwatch.GetTimestamp();
        DateTimeOffset startedAtUtc = DateTimeOffset.UtcNow;
        string sanitizedUri = EndpointSecurityValidator.SanitizeUriForError(request.ResolvedUri);
        bool clearBuffers = _options.ClearSensitiveBuffersOnDispose || HasSensitiveRequestHeaders(request.EffectiveHeaders);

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
                throw new TimeoutException(
                    $"HTTP response headers timed out after {headerTimeout.TotalMilliseconds:F0} ms for '{sanitizedUri}'.",
                    ex);
            }

            TimeSpan connectAndHeaders = Stopwatch.GetElapsedTime(startTimestamp);
            IReadOnlyList<string> contentEncodings = ExtractContentEncodings(response);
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

            bool isCompressed = HasActiveContentEncoding(contentEncodings);
            bool useBufferedFastPath =
                request.Spec.ResponseMode == ResponseMode.Buffer ||
                (request.Spec.ResponseMode == ResponseMode.Auto &&
                 !isCompressed &&
                 contentLength.HasValue &&
                 contentLength.Value <= _options.SmallBufferThresholdBytes);

            int statusCode = (int)response.StatusCode;
            bool isEmpty = statusCode is 204 or 304 ||
                           string.Equals(request.Spec.Method, "HEAD", StringComparison.OrdinalIgnoreCase) ||
                           (contentLength == 0 && !isCompressed);

            string? remoteIp = null;
            if (httpRequest.Options.TryGetValue(HttpClientConnectionGroupPool.RemoteIpOptionKey, out string? connectedIp) &&
                !string.IsNullOrWhiteSpace(connectedIp))
            {
                remoteIp = connectedIp;
            }
            else
            {
                remoteIp = lease.LastRemoteIp;
            }

            if (isEmpty)
            {
                TimeSpan totalElapsed = Stopwatch.GetElapsedTime(startTimestamp);
                TransportTimings emptyTimings = new(
                    AdmissionWait: TimeSpan.Zero,
                    ConnectAndHeaders: connectAndHeaders,
                    BodyRead: TimeSpan.Zero,
                    TotalElapsed: totalElapsed,
                    StartedAtUtc: startedAtUtc,
                    CompletedAtUtc: DateTimeOffset.UtcNow);

                TransportMetadata emptyMeta = new(
                    statusCode,
                    finalUri,
                    responseHeaders,
                    contentType,
                    0,
                    protocolVersion,
                    emptyTimings,
                    remoteIp);

                return new TransportResponse(emptyMeta, ResponseBody.Empty());
            }

            Stream rawNetworkStream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
            IdleTimeoutStream idleStream = new(rawNetworkStream, _options.ReadIdleTimeout, sanitizedUri);
            payloadStream = BoundedDecompressionStream.WrapIfCompressed(
                idleStream,
                contentEncodings,
                _options,
                sanitizedUri);

            if (useBufferedFastPath)
            {
                long bodyStartTimestamp = Stopwatch.GetTimestamp();
                ResponseBody body = await ReadBufferedBodyAsync(
                    payloadStream,
                    isCompressed ? null : contentLength,
                    maxBytes,
                    clearBuffers,
                    ct).ConfigureAwait(false);

                await payloadStream.DisposeAsync().ConfigureAwait(false);
                payloadStream = null;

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
                    statusCode,
                    finalUri,
                    responseHeaders,
                    contentType,
                    isCompressed ? body.KnownLength : contentLength,
                    protocolVersion,
                    timings,
                    remoteIp);

                return new TransportResponse(metadata, body);
            }
            else
            {
                OwnedHttpResponseStream ownedStream = new(
                    payloadStream,
                    response,
                    lease,
                    maxBytes);

                transferOwnershipToStream = true;
                payloadStream = null;

                TimeSpan totalElapsed = Stopwatch.GetElapsedTime(startTimestamp);
                TransportTimings timings = new(
                    AdmissionWait: TimeSpan.Zero,
                    ConnectAndHeaders: connectAndHeaders,
                    BodyRead: TimeSpan.Zero,
                    TotalElapsed: totalElapsed,
                    StartedAtUtc: startedAtUtc,
                    CompletedAtUtc: DateTimeOffset.UtcNow);

                TransportMetadata metadata = new(
                    statusCode,
                    finalUri,
                    responseHeaders,
                    contentType,
                    isCompressed ? null : contentLength,
                    protocolVersion,
                    timings,
                    remoteIp);

                ResponseBody body = ResponseBody.FromStream(ownedStream, isCompressed ? null : contentLength);
                return new TransportResponse(metadata, body);
            }
        }
        finally
        {
            if (!transferOwnershipToStream)
            {
                try
                {
                    payloadStream?.Dispose();
                }
                finally
                {
                    response?.Dispose();
                    lease.Dispose();
                }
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

        bool hasAcceptEncoding = false;
        bool hasRangeHeader = false;

        foreach ((string name, IReadOnlyList<string> values) in request.EffectiveHeaders)
        {
            if (ContainsCrLf(name))
            {
                message.Dispose();
                throw new ArgumentException("HTTP header name contains illegal CR/LF characters.");
            }

            for (int i = 0; i < values.Count; i++)
            {
                if (ContainsCrLf(values[i]))
                {
                    message.Dispose();
                    throw new ArgumentException($"HTTP header '{name}' contains illegal CR/LF characters.");
                }
            }

            if (string.Equals(name, "Accept-Encoding", StringComparison.OrdinalIgnoreCase))
            {
                hasAcceptEncoding = true;
            }
            else if (string.Equals(name, "Range", StringComparison.OrdinalIgnoreCase))
            {
                hasRangeHeader = true;
            }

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

        // Advertise standard compression automatically EXCEPT on Range requests (RFC 9110 §14 / §9.2).
        if (!hasAcceptEncoding && !hasRangeHeader)
        {
            message.Headers.TryAddWithoutValidation("Accept-Encoding", "gzip, deflate, br");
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

    private static IReadOnlyList<string> ExtractContentEncodings(HttpResponseMessage response)
    {
        if (response.Content.Headers.ContentEncoding.Count == 0)
        {
            return Array.Empty<string>();
        }

        List<string> list = new(response.Content.Headers.ContentEncoding.Count);
        foreach (string encoding in response.Content.Headers.ContentEncoding)
        {
            list.Add(encoding);
        }

        return list;
    }

    private static bool HasActiveContentEncoding(IReadOnlyList<string> encodings)
    {
        for (int i = 0; i < encodings.Count; i++)
        {
            string trimmed = encodings[i].Trim();
            if (trimmed.Length > 0 && !string.Equals(trimmed, "identity", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasSensitiveRequestHeaders(IReadOnlyDictionary<string, IReadOnlyList<string>> headers)
    {
        foreach (string key in headers.Keys)
        {
            if (key.Equals("Authorization", StringComparison.OrdinalIgnoreCase) ||
                key.Equals("Proxy-Authorization", StringComparison.OrdinalIgnoreCase) ||
                key.Equals("Cookie", StringComparison.OrdinalIgnoreCase) ||
                key.Equals("X-Api-Key", StringComparison.OrdinalIgnoreCase) ||
                key.StartsWith("X-Sign", StringComparison.OrdinalIgnoreCase) ||
                key.StartsWith("X-Auth", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ContainsCrLf(string text) => text.IndexOfAny(['\r', '\n']) >= 0;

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
        Stream stream,
        long? knownUncompressedLength,
        long maxBytes,
        bool clearOnDispose,
        CancellationToken ct)
    {
        int cappedMaxBytes = (int)Math.Min(maxBytes, int.MaxValue);
        int initialCapacity = knownUncompressedLength is > 0 and <= int.MaxValue
            ? (int)Math.Min(knownUncompressedLength.Value, cappedMaxBytes)
            : Math.Min(4096, cappedMaxBytes);

        initialCapacity = Math.Clamp(initialCapacity, 1, cappedMaxBytes);
        PooledArrayMemoryOwner owner = new(initialCapacity, clearOnDispose);
        int totalRead = 0;

        try
        {
            while (true)
            {
                if (totalRead >= cappedMaxBytes)
                {
                    byte[] probe = new byte[1];
                    int extra = await stream.ReadAsync(probe.AsMemory(0, 1), ct).ConfigureAwait(false);
                    if (extra > 0)
                    {
                        throw new InvalidOperationException(
                            $"Response body exceeded MaxResponseBytes ceiling {maxBytes}.");
                    }

                    break;
                }

                if (totalRead == owner.Capacity)
                {
                    int nextCapacity = (int)Math.Min(cappedMaxBytes, Math.Max((long)owner.Capacity * 2, totalRead + 4096L));
                    owner.Grow(nextCapacity);
                }

                // Strictly clamp per-read slice to remaining maxBytes so power-of-two ArrayPool capacity never overshoots maxBytes.
                int remainingAllowed = cappedMaxBytes - totalRead;
                int toRead = Math.Min(owner.Capacity - totalRead, remainingAllowed);
                Memory<byte> targetSlice = owner.Buffer.AsMemory(totalRead, toRead);
                int read = await stream.ReadAsync(targetSlice, ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                totalRead += read;
            }

            if (totalRead == 0)
            {
                owner.Dispose();
                return ResponseBody.Empty();
            }

            return ResponseBody.FromMemoryOwner(
                owner,
                totalRead,
                onBytesReleased: null,
                reservedBytes: owner.Capacity,
                clearOnDispose: clearOnDispose);
        }
        catch
        {
            owner.Dispose();
            throw;
        }
    }

    private sealed class PooledArrayMemoryOwner : IMemoryOwner<byte>
    {
        private readonly bool _clearOnReturn;
        private byte[]? _buffer;
        private int _disposed;

        public PooledArrayMemoryOwner(int minimumCapacity, bool clearOnReturn)
        {
            _clearOnReturn = clearOnReturn;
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
            ArrayPool<byte>.Shared.Return(current, clearArray: _clearOnReturn);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                byte[]? toReturn = Interlocked.Exchange(ref _buffer, null);
                if (toReturn is not null)
                {
                    ArrayPool<byte>.Shared.Return(toReturn, clearArray: _clearOnReturn);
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
        private long _totalRead;
        private int _disposed;

        public OwnedHttpResponseStream(
            Stream inner,
            HttpResponseMessage response,
            ConnectionGroupLease lease,
            long maxBytes)
        {
            _inner = inner;
            _response = response;
            _lease = lease;
            _maxBytes = maxBytes;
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
            int read = await _inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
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
