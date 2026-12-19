using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using Downloader;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;

namespace Maguire.Transport.Downloader;

/// <summary>
/// Quota-metered multipart <see cref="ITransport"/> adapter wrapping <c>Downloader</c> (<c>7.1.0</c>)
/// (<c>TECHNICAL-SPEC.md</c> §9.2, <c>A04 P0</c>). Every single physical probe, chunk range request,
/// and retry passes through an intercepted <see cref="MeteredHttpMessageHandler"/> that enforces
/// <see cref="RequestTarget.MatchesOrigin"/>, SSRF checks, and per-physical-request
/// <see cref="IResourceGovernor.AcquireHttpPermitAsync"/> metering.
/// </summary>
public sealed class MeteredMultipartDownloaderTransport : ITransport, IDisposable
{
    private readonly IResourceGovernor _resourceGovernor;
    private readonly MeteredDownloaderOptions _options;
    private readonly Func<HttpMessageHandler>? _innerHandlerFactory;
    private readonly IActiveDownloadTracker? _downloadTracker;
    private long _totalPhysicalRequestsMetered;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="MeteredMultipartDownloaderTransport"/>.
    /// </summary>
    public MeteredMultipartDownloaderTransport(
        IResourceGovernor resourceGovernor,
        MeteredDownloaderOptions? options = null,
        Func<HttpMessageHandler>? innerHandlerFactory = null,
        IActiveDownloadTracker? downloadTracker = null)
    {
        ArgumentNullException.ThrowIfNull(resourceGovernor);
        _resourceGovernor = resourceGovernor;
        _options = options ?? new MeteredDownloaderOptions();
        _innerHandlerFactory = innerHandlerFactory;
        _downloadTracker = downloadTracker;

        if (_options.MaxChunkConcurrency <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxChunkConcurrency must be positive.");
        }

        if (_options.ChunkCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ChunkCount must be positive.");
        }

        Directory.CreateDirectory(_options.StagingDirectory);
    }

    /// <summary>
    /// Gets the total number of physical HTTP requests metered through <see cref="IResourceGovernor"/> across all downloads.
    /// </summary>
    public long TotalPhysicalRequestsMetered => Interlocked.Read(ref _totalPhysicalRequestsMetered);

    /// <inheritdoc />
    public async ValueTask<TransportResponse> SendAsync(
        PreparedRequest request,
        Maguire.Abstractions.Ports.TransportContext context,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        ct.ThrowIfCancellationRequested();

        if (!request.ResolvedUri.IsAbsoluteUri)
        {
            throw new InvalidOperationException($"PreparedRequest URI '{request.ResolvedUri}' must be absolute.");
        }

        if (!context.Target.MatchesOrigin(request.ResolvedUri))
        {
            throw new UnauthorizedAccessException(
                $"Target URI '{request.ResolvedUri}' violates RequestTarget.AllowedOrigin '{context.Target.AllowedOrigin}'.");
        }

        await DownloaderEndpointSecurity.ValidateOrThrowAsync(
            request.ResolvedUri,
            _options.AllowedLoopbackAuthorities,
            _options.EnforceSsrfProtection,
            ct).ConfigureAwait(false);

        long startTimestamp = Stopwatch.GetTimestamp();
        DateTimeOffset startedAtUtc = DateTimeOffset.UtcNow;

        if (!string.Equals(request.Spec.Method, "GET", StringComparison.OrdinalIgnoreCase))
        {
            return await ExecuteMeteredSingleRequestAsync(request, context, startTimestamp, startedAtUtc, ct)
                .ConfigureAwait(false);
        }

        string tempFilePath = Path.Combine(_options.StagingDirectory, $"dl-{Guid.NewGuid():N}.part");
        int timeoutMs = Math.Clamp((int)_options.RequestTimeout.TotalMilliseconds, 1000, int.MaxValue);
        ObservedResponseHeaderSink headerSink = new();

        DownloadConfiguration config = new()
        {
            ParallelDownload = _options.MaxChunkConcurrency > 1,
            ParallelCount = _options.MaxChunkConcurrency,
            ChunkCount = _options.ChunkCount,
            MinimumSizeOfChunking = _options.MinimumSizeOfChunking,
            MaxTryAgainOnFailure = 0,
            MaximumMemoryBufferBytes = _options.MaxMemoryBufferBytes,
            BlockTimeout = timeoutMs,
            HttpClientTimeout = timeoutMs,
            CheckDiskSizeBeforeDownload = false,
            ClearPackageOnCompletionWithFailure = true,
            RequestConfiguration = BuildRequestConfiguration(request),
            CustomHttpMessageHandlerFactory = () => new MeteredHttpMessageHandler(
                _resourceGovernor,
                context,
                _options,
                headerSink,
                () => Interlocked.Increment(ref _totalPhysicalRequestsMetered),
                _innerHandlerFactory?.Invoke() ?? CreateDefaultSocketsHandler()),
        };

        using DownloadService downloader = new(config);
        using IDisposable? activeDownload = _downloadTracker?.BeginDownload(context.TenantId, context.RunId, context.SpiderId);

        try
        {
            await downloader.DownloadFileTaskAsync(request.ResolvedUri.AbsoluteUri, tempFilePath, ct)
                .ConfigureAwait(false);

            if (!File.Exists(tempFilePath))
            {
                throw new IOException($"Downloader did not materialize output file for '{request.ResolvedUri}'.");
            }

            long fileLength = new FileInfo(tempFilePath).Length;
            long maxBytes = context.MaxResponseBytes > 0 ? context.MaxResponseBytes : long.MaxValue;
            if (fileLength > maxBytes)
            {
                throw new InvalidOperationException(
                    $"Downloaded payload length {fileLength} exceeds MaxResponseBytes ceiling {maxBytes}.");
            }

            TimeSpan totalElapsed = Stopwatch.GetElapsedTime(startTimestamp);
            TransportTimings timings = new(
                AdmissionWait: TimeSpan.Zero,
                ConnectAndHeaders: totalElapsed,
                BodyRead: totalElapsed,
                TotalElapsed: totalElapsed,
                StartedAtUtc: startedAtUtc,
                CompletedAtUtc: DateTimeOffset.UtcNow);

            IReadOnlyDictionary<string, IReadOnlyList<string>> responseHeaders = headerSink.SnapshotHeaders();
            string? contentType = headerSink.LastContentType;
            int statusCode = headerSink.LastStatusCode > 0 ? headerSink.LastStatusCode : (int)HttpStatusCode.OK;

            TransportMetadata metadata = new(
                statusCode,
                request.ResolvedUri,
                responseHeaders,
                contentType,
                fileLength,
                "HTTP/1.1",
                timings);

            if (request.Spec.ResponseMode == ResponseMode.Buffer && fileLength <= int.MaxValue)
            {
                byte[] bytes = await File.ReadAllBytesAsync(tempFilePath, ct).ConfigureAwait(false);
                TryDeleteFile(tempFilePath);
                return new TransportResponse(metadata, ResponseBody.FromMemory(bytes));
            }

            FileStream stream = new(
                tempFilePath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read,
                64 * 1024,
                FileOptions.Asynchronous | FileOptions.DeleteOnClose);

            return new TransportResponse(metadata, ResponseBody.FromStream(stream, fileLength));
        }
        catch
        {
            TryDeleteFile(tempFilePath);
            throw;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _disposed = true;
    }

    private async ValueTask<TransportResponse> ExecuteMeteredSingleRequestAsync(
        PreparedRequest request,
        Maguire.Abstractions.Ports.TransportContext context,
        long startTimestamp,
        DateTimeOffset startedAtUtc,
        CancellationToken ct)
    {
        ObservedResponseHeaderSink headerSink = new();
        using MeteredHttpMessageHandler handler = new(
            _resourceGovernor,
            context,
            _options,
            headerSink,
            () => Interlocked.Increment(ref _totalPhysicalRequestsMetered),
            _innerHandlerFactory?.Invoke() ?? CreateDefaultSocketsHandler());
        using HttpMessageInvoker invoker = new(handler);
        using HttpRequestMessage msg = new(new HttpMethod(request.Spec.Method), request.ResolvedUri);
        msg.Content = CreateHttpContent(request.Body);

        foreach ((string name, IReadOnlyList<string> values) in request.EffectiveHeaders)
        {
            if (name.StartsWith("Content-", StringComparison.OrdinalIgnoreCase))
            {
                if (msg.Content is not null)
                {
                    msg.Content.Headers.Remove(name);
                    msg.Content.Headers.TryAddWithoutValidation(name, values);
                }

                continue;
            }

            msg.Headers.TryAddWithoutValidation(name, values);
        }

        TimeSpan effectiveTimeout = request.Spec.Timeout > TimeSpan.Zero ? request.Spec.Timeout : _options.RequestTimeout;
        using CancellationTokenSource timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(effectiveTimeout);
        CancellationToken effectiveCt = timeoutCts.Token;

        HttpResponseMessage response = await invoker.SendAsync(msg, effectiveCt).ConfigureAwait(false);
        try
        {
            long maxBytes = context.MaxResponseBytes > 0 ? context.MaxResponseBytes : long.MaxValue;
            if (response.Content.Headers.ContentLength is long contentLength && contentLength > maxBytes)
            {
                throw new InvalidOperationException(
                    $"Response Content-Length {contentLength} exceeds MaxResponseBytes ceiling {maxBytes}.");
            }

            byte[] bytes = await ReadBoundedBytesAsync(response.Content, maxBytes, effectiveCt).ConfigureAwait(false);
            TimeSpan elapsed = Stopwatch.GetElapsedTime(startTimestamp);

            TransportMetadata metadata = new(
                (int)response.StatusCode,
                response.RequestMessage?.RequestUri ?? request.ResolvedUri,
                headerSink.SnapshotHeaders(),
                response.Content.Headers.ContentType?.ToString(),
                bytes.LongLength,
                $"HTTP/{response.Version}",
                new TransportTimings(TimeSpan.Zero, elapsed, elapsed, elapsed, startedAtUtc, DateTimeOffset.UtcNow));

            return new TransportResponse(metadata, ResponseBody.FromMemory(bytes));
        }
        finally
        {
            response.Dispose();
        }
    }

    private static HttpContent? CreateHttpContent(RequestBodySpec body) => body.Kind switch
    {
        RequestBodyKind.Empty => null,
        RequestBodyKind.Utf8Json => CreateMemoryContent(body.PayloadBytes, body.ContentType ?? "application/json"),
        RequestBodyKind.Bytes => CreateMemoryContent(body.PayloadBytes, body.ContentType ?? "application/octet-stream"),
        RequestBodyKind.FormUrlEncoded => new FormUrlEncodedContent(body.FormFields ?? Array.Empty<KeyValuePair<string, string>>()),
        RequestBodyKind.StoredRef => throw new NotSupportedException(
            "RequestBodyKind.StoredRef requires AssetEngine resolution before MeteredMultipartDownloaderTransport transmission."),
        _ => throw new NotSupportedException($"Unsupported RequestBodyKind '{body.Kind}'."),
    };

    private static ReadOnlyMemoryContent CreateMemoryContent(ReadOnlyMemory<byte> payload, string mediaType)
    {
        ReadOnlyMemoryContent content = new(payload);
        content.Headers.ContentType = MediaTypeHeaderValue.Parse(mediaType);
        return content;
    }

    private static async ValueTask<byte[]> ReadBoundedBytesAsync(
        HttpContent content,
        long maxBytes,
        CancellationToken ct)
    {
        await using Stream stream = await content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using MemoryStream ms = new();
        byte[] buffer = new byte[16 * 1024];
        long total = 0;

        while (true)
        {
            int read = await stream.ReadAsync(buffer, ct).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            total += read;
            if (total > maxBytes)
            {
                throw new InvalidOperationException(
                    $"Response body exceeded MaxResponseBytes ceiling {maxBytes}.");
            }

            ms.Write(buffer, 0, read);
        }

        return ms.ToArray();
    }

    private static RequestConfiguration BuildRequestConfiguration(PreparedRequest request)
    {
        RequestConfiguration reqConfig = new()
        {
            AllowAutoRedirect = false,
            KeepAlive = true,
            Headers = new WebHeaderCollection(),
        };

        foreach ((string name, IReadOnlyList<string> values) in request.EffectiveHeaders)
        {
            if (name.Equals("Host", StringComparison.OrdinalIgnoreCase) ||
                name.Equals("Content-Length", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (name.Equals("User-Agent", StringComparison.OrdinalIgnoreCase) && values.Count > 0)
            {
                reqConfig.UserAgent = values[0];
                continue;
            }

            foreach (string value in values)
            {
                reqConfig.Headers.Add(name, value);
            }
        }

        return reqConfig;
    }

    private SocketsHttpHandler CreateDefaultSocketsHandler() =>
        new()
        {
            AllowAutoRedirect = false,
            UseCookies = false,
            AutomaticDecompression = DecompressionMethods.None,
            PooledConnectionLifetime = TimeSpan.FromMinutes(2),
            ConnectCallback = ConnectValidatedAsync,
        };

    private async ValueTask<Stream> ConnectValidatedAsync(
        SocketsHttpConnectionContext context,
        CancellationToken cancellationToken)
    {
        IPAddress[] addresses = await DownloaderEndpointSecurity.ResolveAndValidateAddressesAsync(
            context.DnsEndPoint.Host,
            context.DnsEndPoint.Port,
            _options.AllowedLoopbackAuthorities,
            _options.EnforceSsrfProtection,
            cancellationToken).ConfigureAwait(false);

        Exception? lastException = null;
        foreach (IPAddress address in addresses)
        {
            Socket socket = new(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
            {
                NoDelay = true,
            };

            try
            {
                await socket.ConnectAsync(address, context.DnsEndPoint.Port, cancellationToken).ConfigureAwait(false);
                return new NetworkStream(socket, ownsSocket: true);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                socket.Dispose();
                lastException = ex;
            }
        }

        throw lastException ?? new HttpRequestException($"Failed to connect to '{context.DnsEndPoint.Host}:{context.DnsEndPoint.Port}'.");
    }

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch
        {
        }
    }

    private sealed class ObservedResponseHeaderSink
    {
        private readonly ConcurrentDictionary<string, IReadOnlyList<string>> _headers = new(StringComparer.OrdinalIgnoreCase);
        private int _lastStatusCode;
        private string? _lastContentType;

        public int LastStatusCode => Volatile.Read(ref _lastStatusCode);
        public string? LastContentType => Volatile.Read(ref _lastContentType);

        public void Capture(HttpResponseMessage response)
        {
            Volatile.Write(ref _lastStatusCode, (int)response.StatusCode);
            Volatile.Write(ref _lastContentType, response.Content.Headers.ContentType?.ToString());

            foreach (KeyValuePair<string, IEnumerable<string>> h in response.Headers)
            {
                _headers[h.Key] = Array.AsReadOnly(h.Value.ToArray());
            }

            foreach (KeyValuePair<string, IEnumerable<string>> h in response.Content.Headers)
            {
                _headers[h.Key] = Array.AsReadOnly(h.Value.ToArray());
            }
        }

        public IReadOnlyDictionary<string, IReadOnlyList<string>> SnapshotHeaders() =>
            new ReadOnlyDictionary<string, IReadOnlyList<string>>(
                new Dictionary<string, IReadOnlyList<string>>(_headers, StringComparer.OrdinalIgnoreCase));
    }

    private sealed class MeteredHttpMessageHandler : DelegatingHandler
    {
        private readonly IResourceGovernor _governor;
        private readonly Maguire.Abstractions.Ports.TransportContext _context;
        private readonly MeteredDownloaderOptions _options;
        private readonly ObservedResponseHeaderSink _headerSink;
        private readonly Action _onPhysicalRequest;

        public MeteredHttpMessageHandler(
            IResourceGovernor governor,
            Maguire.Abstractions.Ports.TransportContext context,
            MeteredDownloaderOptions options,
            ObservedResponseHeaderSink headerSink,
            Action onPhysicalRequest,
            HttpMessageHandler innerHandler)
            : base(innerHandler)
        {
            _governor = governor;
            _context = context;
            _options = options;
            _headerSink = headerSink;
            _onPhysicalRequest = onPhysicalRequest;
        }

        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            if (request.RequestUri is null || !request.RequestUri.IsAbsoluteUri)
            {
                throw new InvalidOperationException("Physical HTTP request must carry an absolute URI.");
            }

            if (!_context.Target.MatchesOrigin(request.RequestUri))
            {
                throw new UnauthorizedAccessException(
                    $"Downloader chunk URI '{request.RequestUri}' violates RequestTarget.AllowedOrigin '{_context.Target.AllowedOrigin}'.");
            }

            await DownloaderEndpointSecurity.ValidateOrThrowAsync(
                request.RequestUri,
                _options.AllowedLoopbackAuthorities,
                _options.EnforceSsrfProtection,
                cancellationToken).ConfigureAwait(false);

            // A04 P0: Every physical probe, chunk range request, and retry MUST acquire its own governor permit
            // (taking true ownership of RequestExecutor's pre-acquired primary permit at most once when supplied).
            IResourcePermit? preAcquired = _context.TryTakePreAcquiredPrimaryPermit?.Invoke();
            IResourcePermit permit;
            if (preAcquired is not null)
            {
                permit = preAcquired;
            }
            else if (_context.TryConsumePreAcquiredPrimaryPermit?.Invoke() == true)
            {
                permit = PreAcquiredNonOwningPermit.Instance;
            }
            else
            {
                HttpAdmissionRequest admission = new(
                    _context.TenantId ?? TenantId.Create("default"),
                    _context.SolutionId ?? SolutionId.Create("default"),
                    _context.SpiderId ?? SpiderId.Create("downloader"),
                    _context.RunId ?? RunId.FromInt64(1),
                    _context.Target,
                    _context.Worker,
                    EstimatedResponseBytes: 4096,
                    ConsumeRateToken: true);

                permit = await _governor.AcquireHttpPermitAsync(admission, cancellationToken)
                    .ConfigureAwait(false);
            }

            _onPhysicalRequest();

            try
            {
                HttpResponseMessage response = await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
                long maxBytes = _context.MaxResponseBytes > 0 ? _context.MaxResponseBytes : long.MaxValue;
                if (response.Content.Headers.ContentLength is long contentLength && contentLength > maxBytes)
                {
                    response.Dispose();
                    throw new InvalidOperationException(
                        $"Response Content-Length {contentLength} exceeds MaxResponseBytes ceiling {maxBytes}.");
                }

                _headerSink.Capture(response);
                response.Content = new PermitBoundHttpContent(response.Content, permit);
                return response;
            }
            catch
            {
                await permit.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
    }

    private sealed class PreAcquiredNonOwningPermit : IResourcePermit
    {
        public static readonly PreAcquiredNonOwningPermit Instance = new();
        public long PermitId => 0;
        public PolicyRevision PolicyRevision => PolicyRevision.Zero;
        public ResourceStageKind Stage => ResourceStageKind.Http;
        public long ReservedBytes => 0;
        public void Dispose() { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class PermitBoundHttpContent : HttpContent
    {
        private readonly HttpContent _inner;
        private readonly IResourcePermit _permit;
        private int _released;

        public PermitBoundHttpContent(HttpContent inner, IResourcePermit permit)
        {
            _inner = inner;
            _permit = permit;

            foreach (KeyValuePair<string, IEnumerable<string>> header in inner.Headers)
            {
                Headers.TryAddWithoutValidation(header.Key, header.Value);
            }
        }

        protected override Task SerializeToStreamAsync(Stream stream, System.Net.TransportContext? context) =>
            _inner.CopyToAsync(stream);

        protected override bool TryComputeLength(out long length)
        {
            if (_inner.Headers.ContentLength.HasValue)
            {
                length = _inner.Headers.ContentLength.Value;
                return true;
            }

            length = 0;
            return false;
        }

        protected override async Task<Stream> CreateContentReadStreamAsync()
        {
            Stream innerStream = await _inner.ReadAsStreamAsync().ConfigureAwait(false);
            return new PermitReleasingStream(innerStream, ReleasePermitOnce);
        }

        protected override async Task<Stream> CreateContentReadStreamAsync(CancellationToken cancellationToken)
        {
            Stream innerStream = await _inner.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
            return new PermitReleasingStream(innerStream, ReleasePermitOnce);
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                _inner.Dispose();
                ReleasePermitOnce();
            }

            base.Dispose(disposing);
        }

        private void ReleasePermitOnce()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                _permit.Dispose();
            }
        }
    }

    private sealed class PermitReleasingStream(Stream inner, Action onDisposed) : Stream
    {
        private int _disposed;

        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => inner.CanSeek;
        public override bool CanWrite => inner.CanWrite;
        public override long Length => inner.Length;
        public override long Position { get => inner.Position; set => inner.Position = value; }
        public override void Flush() => inner.Flush();
        public override int Read(byte[] buffer, int offset, int count)
        {
            int read = inner.Read(buffer, offset, count);
            if (read == 0)
            {
                onDisposed();
            }

            return read;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int read = await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (read == 0)
            {
                onDisposed();
            }

            return read;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
        public override long Seek(long offset, SeekOrigin origin) => inner.Seek(offset, origin);
        public override void SetLength(long value) => inner.SetLength(value);
        public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);

        protected override void Dispose(bool disposing)
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                try
                {
                    if (disposing)
                    {
                        inner.Dispose();
                    }
                }
                finally
                {
                    onDisposed();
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
                    await inner.DisposeAsync().ConfigureAwait(false);
                }
                finally
                {
                    onDisposed();
                }
            }
        }
    }
}
