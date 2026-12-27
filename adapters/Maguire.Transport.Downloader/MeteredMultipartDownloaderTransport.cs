using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.Globalization;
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
/// redirect hop, and retry passes through an intercepted <see cref="MeteredHttpMessageHandler"/> that enforces
/// <see cref="RequestTarget.MatchesOrigin"/>, DNS-rebinding-safe SSRF checks, hop-by-hop redirects with credential
/// stripping, <c>Accept-Encoding: identity</c>, strong ETag locking across <c>206</c> slices, deduplicated streaming
/// <c>MaxResponseBytes</c> enforcement before full disk write, and per-physical-request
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

        if (_options.MaxRedirects < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxRedirects cannot be negative.");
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
        DownloadConsistencyState consistencyState = new(request.ResolvedUri);
        DownloadService? activeService = null;

        consistencyState.OnFatalErrorRecorded += () =>
        {
            try
            {
                DownloadService? svc = Volatile.Read(ref activeService);
                if (svc is not null)
                {
                    _ = svc.CancelTaskAsync();
                }
            }
            catch
            {
                // Best-effort abort of remaining chunk workers upon fatal violation.
            }
        };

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
                consistencyState,
                () => Interlocked.Increment(ref _totalPhysicalRequestsMetered),
                _innerHandlerFactory?.Invoke() ?? CreateDefaultSocketsHandler()),
        };

        using DownloadService downloader = new(config);
        Volatile.Write(ref activeService, downloader);
        using IDisposable? activeDownload = _downloadTracker?.BeginDownload(context.TenantId, context.RunId, context.SpiderId);

        Exception? completedError = null;
        downloader.DownloadFileCompleted += (_, args) =>
        {
            if (args.Error is not null)
            {
                Volatile.Write(ref completedError, args.Error);
            }
        };

        try
        {
            await downloader.DownloadFileTaskAsync(request.ResolvedUri.AbsoluteUri, tempFilePath, ct)
                .ConfigureAwait(false);

            // Surface any fatal SSRF / MaxResponseBytes / Content-Encoding / Rotating-ETag violation FIRST!
            consistencyState.ThrowIfFatal();

            Exception? capturedError = Volatile.Read(ref completedError);
            if (capturedError is not null)
            {
                throw capturedError;
            }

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
            consistencyState.ThrowIfFatal();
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
        DownloadConsistencyState consistencyState = new(request.ResolvedUri);
        using MeteredHttpMessageHandler handler = new(
            _resourceGovernor,
            context,
            _options,
            headerSink,
            consistencyState,
            () => Interlocked.Increment(ref _totalPhysicalRequestsMetered),
            _innerHandlerFactory?.Invoke() ?? CreateDefaultSocketsHandler());
        using HttpMessageInvoker invoker = new(handler);
        using HttpRequestMessage msg = new(new HttpMethod(request.Spec.Method), request.ResolvedUri);
        msg.Content = CreateHttpContent(request.Body);

        foreach ((string name, IReadOnlyList<string> values) in request.EffectiveHeaders)
        {
            if (name.Equals("Accept-Encoding", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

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
            AutomaticDecompression = DecompressionMethods.None,
            KeepAlive = true,
            Headers = new WebHeaderCollection(),
        };

        foreach ((string name, IReadOnlyList<string> values) in request.EffectiveHeaders)
        {
            if (name.Equals("Host", StringComparison.OrdinalIgnoreCase) ||
                name.Equals("Content-Length", StringComparison.OrdinalIgnoreCase) ||
                name.Equals("Accept-Encoding", StringComparison.OrdinalIgnoreCase))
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

        reqConfig.Headers["Accept-Encoding"] = "identity";
        return reqConfig;
    }

    private SocketsHttpHandler CreateDefaultSocketsHandler() =>
        new()
        {
            AllowAutoRedirect = false,
            UseProxy = false,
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

    internal static bool IsStrongETag(string? etag)
    {
        if (string.IsNullOrWhiteSpace(etag))
        {
            return false;
        }

        string trimmed = etag.Trim();
        if (trimmed.StartsWith("W/", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        return trimmed.Length >= 2 && trimmed[0] == '"' && trimmed[^1] == '"';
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

    private sealed class DownloadConsistencyState(Uri initialUri)
    {
        private readonly Lock _gate = new();
        private readonly Dictionary<(long From, long To), long> _maxBytesPerRangeSlice = new();
        private string? _lockedStrongETag;
        private long _dedupedCumulativeRangeBytes;
        private long _unrangedFallbackBytes;
        private Exception? _fatalError;
        private int _hasRedirected;

        public event Action? OnFatalErrorRecorded;

        public Uri InitialUri => initialUri;
        public bool HasRedirected => Volatile.Read(ref _hasRedirected) != 0;

        public void MarkRedirected() => Volatile.Write(ref _hasRedirected, 1);

        public Exception RecordFatalError(Exception ex)
        {
            if (Interlocked.CompareExchange(ref _fatalError, ex, null) is null)
            {
                OnFatalErrorRecorded?.Invoke();
            }

            return Volatile.Read(ref _fatalError) ?? ex;
        }

        public void ThrowIfFatal()
        {
            Exception? err = Volatile.Read(ref _fatalError);
            if (err is not null)
            {
                throw err;
            }
        }

        public void ObserveInitialETag(string? rawETag)
        {
            if (!IsStrongETag(rawETag))
            {
                return;
            }

            string trimmed = rawETag!.Trim();
            using (_gate.EnterScope())
            {
                _lockedStrongETag ??= trimmed;
            }
        }

        public void ValidateAndLock206ETag(string? rawETag)
        {
            if (!IsStrongETag(rawETag))
            {
                InvalidDataException ex = new(
                    $"Downloader 206 Partial Content response carried missing or weak ETag ('{rawETag ?? "<missing>"}').");
                throw RecordFatalError(ex);
            }

            string trimmed = rawETag!.Trim();
            using (_gate.EnterScope())
            {
                if (_lockedStrongETag is null)
                {
                    _lockedStrongETag = trimmed;
                    return;
                }

                if (!string.Equals(_lockedStrongETag, trimmed, StringComparison.Ordinal))
                {
                    InvalidDataException ex = new(
                        $"Rotating strong ETag detected across chunked 206 responses (expected '{_lockedStrongETag}', received '{trimmed}').");
                    throw RecordFatalError(ex);
                }
            }
        }

        public void RecordRangeSliceProgress(
            long? rangeFrom,
            long? rangeTo,
            long responseBytesSoFar,
            long deltaBytes,
            long maxBytes)
        {
            long effectiveTotal;
            using (_gate.EnterScope())
            {
                if (rangeFrom.HasValue && rangeTo.HasValue)
                {
                    // Deduplicate retried 206 range slices by (From, To) so retries never double-count against MaxResponseBytes!
                    (long From, long To) key = (rangeFrom.Value, rangeTo.Value);
                    long prevMax = _maxBytesPerRangeSlice.GetValueOrDefault(key, 0L);
                    if (responseBytesSoFar > prevMax)
                    {
                        _maxBytesPerRangeSlice[key] = responseBytesSoFar;
                        _dedupedCumulativeRangeBytes += responseBytesSoFar - prevMax;
                    }
                }
                else
                {
                    _unrangedFallbackBytes += deltaBytes;
                }

                effectiveTotal = _dedupedCumulativeRangeBytes + _unrangedFallbackBytes;
            }

            if (effectiveTotal > maxBytes)
            {
                InvalidOperationException ex = new(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Cumulative streamed response bytes ({effectiveTotal}) exceeded MaxResponseBytes ceiling {maxBytes}."));
                throw RecordFatalError(ex);
            }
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
        private readonly DownloadConsistencyState _state;
        private readonly Action _onPhysicalRequest;

        public MeteredHttpMessageHandler(
            IResourceGovernor governor,
            Maguire.Abstractions.Ports.TransportContext context,
            MeteredDownloaderOptions options,
            ObservedResponseHeaderSink headerSink,
            DownloadConsistencyState state,
            Action onPhysicalRequest,
            HttpMessageHandler innerHandler)
            : base(innerHandler)
        {
            _governor = governor;
            _context = context;
            _options = options;
            _headerSink = headerSink;
            _state = state;
            _onPhysicalRequest = onPhysicalRequest;
        }

        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            _state.ThrowIfFatal();

            if (request.RequestUri is null || !request.RequestUri.IsAbsoluteUri)
            {
                throw _state.RecordFatalError(new InvalidOperationException("Physical HTTP request must carry an absolute URI."));
            }

            HttpRequestMessage currentRequest = request;
            bool ownedRequest = false;
            int redirects = 0;

            try
            {
                while (true)
                {
                    _state.ThrowIfFatal();
                    Uri hopUri = currentRequest.RequestUri!;

                    if (!_context.Target.MatchesOrigin(hopUri))
                    {
                        throw _state.RecordFatalError(new UnauthorizedAccessException(
                            $"Downloader URI '{hopUri}' violates RequestTarget.AllowedOrigin '{_context.Target.AllowedOrigin}'."));
                    }

                    try
                    {
                        await DownloaderEndpointSecurity.ValidateOrThrowAsync(
                            hopUri,
                            _options.AllowedLoopbackAuthorities,
                            _options.EnforceSsrfProtection,
                            cancellationToken).ConfigureAwait(false);
                    }
                    catch (UnauthorizedAccessException ex)
                    {
                        throw _state.RecordFatalError(ex);
                    }

                    EnforceIdentityAcceptEncoding(currentRequest);

                    if (_state.HasRedirected && !Uri.Equals(hopUri, _state.InitialUri))
                    {
                        StripSensitiveHeaders(currentRequest.Headers);
                    }

                    // A04 P0: Every physical probe, chunk range request, redirect hop, and retry acquires its own governor permit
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

                    HttpResponseMessage response;
                    try
                    {
                        response = await base.SendAsync(currentRequest, cancellationToken).ConfigureAwait(false);
                    }
                    catch
                    {
                        await permit.DisposeAsync().ConfigureAwait(false);
                        throw;
                    }

                    int status = (int)response.StatusCode;
                    if (status is 301 or 302 or 303 or 307 or 308 &&
                        response.Headers.TryGetValues("Location", out IEnumerable<string>? locValues))
                    {
                        List<string> locations = locValues.Where(static v => !string.IsNullOrWhiteSpace(v)).Select(static v => v.Trim()).ToList();
                        response.Dispose();
                        await permit.DisposeAsync().ConfigureAwait(false);

                        if (locations.Count > 1)
                        {
                            throw _state.RecordFatalError(new UnauthorizedAccessException(
                                "Downloader redirect blocked: ambiguous multiple Location headers."));
                        }

                        if (locations.Count == 1)
                        {
                            if (redirects >= _options.MaxRedirects)
                            {
                                throw _state.RecordFatalError(new HttpRequestException(
                                    string.Create(CultureInfo.InvariantCulture, $"Downloader exceeded maximum redirect hops ({_options.MaxRedirects})."),
                                    inner: null,
                                    (HttpStatusCode)status));
                            }

                            Uri nextUri = ResolveRedirectUri(hopUri, locations[0]);
                            if (!_context.Target.MatchesOrigin(nextUri))
                            {
                                throw _state.RecordFatalError(new UnauthorizedAccessException(
                                    $"Downloader redirect URI '{nextUri}' violates RequestTarget.AllowedOrigin '{_context.Target.AllowedOrigin}'."));
                            }

                            try
                            {
                                await DownloaderEndpointSecurity.ValidateOrThrowAsync(
                                    nextUri,
                                    _options.AllowedLoopbackAuthorities,
                                    _options.EnforceSsrfProtection,
                                    cancellationToken).ConfigureAwait(false);
                            }
                            catch (UnauthorizedAccessException ex)
                            {
                                throw _state.RecordFatalError(ex);
                            }

                            _state.MarkRedirected();
                            HttpMethod nextMethod = status == 303 || ((status is 301 or 302) && currentRequest.Method == HttpMethod.Post)
                                ? HttpMethod.Get
                                : currentRequest.Method;
                            HttpRequestMessage nextRequest = new(nextMethod, nextUri);

                            foreach (KeyValuePair<string, IEnumerable<string>> header in currentRequest.Headers)
                            {
                                if (!header.Key.Equals("Authorization", StringComparison.OrdinalIgnoreCase) &&
                                    !header.Key.Equals("Cookie", StringComparison.OrdinalIgnoreCase) &&
                                    !header.Key.Equals("Proxy-Authorization", StringComparison.OrdinalIgnoreCase) &&
                                    !header.Key.Equals("Host", StringComparison.OrdinalIgnoreCase))
                                {
                                    nextRequest.Headers.TryAddWithoutValidation(header.Key, header.Value);
                                }
                            }

                            if (ownedRequest)
                            {
                                currentRequest.Dispose();
                            }

                            currentRequest = nextRequest;
                            ownedRequest = true;
                            redirects++;
                            continue;
                        }
                    }

                    bool isHead = currentRequest.Method == HttpMethod.Head;

                    try
                    {
                        if (HasNonIdentityContentEncoding(response))
                        {
                            response.Dispose();
                            throw _state.RecordFatalError(new InvalidDataException(
                                "Remote server returned non-identity Content-Encoding despite 'Accept-Encoding: identity'."));
                        }

                        string? responseETag = response.Headers.ETag?.ToString();
                        if (status == 206)
                        {
                            _state.ValidateAndLock206ETag(responseETag);
                        }
                        else if (status == 200)
                        {
                            _state.ObserveInitialETag(responseETag);
                        }

                        long maxBytes = _context.MaxResponseBytes > 0 ? _context.MaxResponseBytes : long.MaxValue;
                        if (response.Content.Headers.ContentLength is long contentLength && contentLength > maxBytes)
                        {
                            response.Dispose();
                            throw _state.RecordFatalError(new InvalidOperationException(
                                $"Response Content-Length {contentLength} exceeds MaxResponseBytes ceiling {maxBytes}."));
                        }

                        if (status == 206 &&
                            response.Content.Headers.ContentRange is { HasLength: true, Length: > 0 } contentRange &&
                            contentRange.Length.Value > maxBytes)
                        {
                            response.Dispose();
                            throw _state.RecordFatalError(new InvalidOperationException(
                                $"Response Content-Range total {contentRange.Length.Value} exceeds MaxResponseBytes ceiling {maxBytes}."));
                        }

                        _headerSink.Capture(response);

                        bool isSingleByteProbe = status == 206 &&
                            response.Content.Headers.ContentRange is { From: 0, To: 0, HasLength: true, Length: > 1 };

                        long? rangeFrom = null;
                        long? rangeTo = null;
                        long? exactSliceCap = null;
                        if (status == 206 &&
                            response.Content.Headers.ContentRange is { HasRange: true, From: long from, To: long to } &&
                            to >= from)
                        {
                            rangeFrom = from;
                            rangeTo = to;
                            exactSliceCap = checked(to - from + 1);
                        }

                        response.Content = new PermitAndBoundedHttpContent(
                            response.Content,
                            permit,
                            maxBytes,
                            isHead ? null : exactSliceCap,
                            rangeFrom,
                            rangeTo,
                            countTowardCumulativeRange: !isHead && status == 206 && !isSingleByteProbe,
                            enforceStreamingCap: !isHead && maxBytes < long.MaxValue,
                            _state);

                        return response;
                    }
                    catch
                    {
                        response.Dispose();
                        await permit.DisposeAsync().ConfigureAwait(false);
                        throw;
                    }
                }
            }
            finally
            {
                if (ownedRequest)
                {
                    currentRequest.Dispose();
                }
            }
        }

        private static void EnforceIdentityAcceptEncoding(HttpRequestMessage request)
        {
            request.Headers.AcceptEncoding.Clear();
            request.Headers.TryAddWithoutValidation("Accept-Encoding", "identity");
        }

        private static void StripSensitiveHeaders(HttpRequestHeaders headers)
        {
            headers.Remove("Authorization");
            headers.Remove("Proxy-Authorization");
            headers.Remove("Cookie");
            headers.Remove("Host");
        }

        private static Uri ResolveRedirectUri(Uri baseUri, string rawLocation)
        {
            string trimmed = rawLocation.Trim();
            if (trimmed.StartsWith("//", StringComparison.Ordinal) ||
                trimmed.StartsWith(@"\\", StringComparison.Ordinal) ||
                trimmed.StartsWith(@"/\", StringComparison.Ordinal) ||
                trimmed.StartsWith(@"\/", StringComparison.Ordinal))
            {
                throw new UnauthorizedAccessException("Protocol-relative redirect Location header is blocked by SSRF policy.");
            }

            if (!trimmed.StartsWith('/') && Uri.TryCreate(trimmed, UriKind.Absolute, out Uri? absolute))
            {
                return absolute;
            }

            if (Uri.TryCreate(baseUri, trimmed, out Uri? relative) && relative.IsAbsoluteUri)
            {
                return relative;
            }

            throw new UnauthorizedAccessException($"Malformed redirect Location '{trimmed}' is blocked by SSRF policy.");
        }

        private static bool HasNonIdentityContentEncoding(HttpResponseMessage response)
        {
            foreach (string encoding in response.Content.Headers.ContentEncoding)
            {
                if (string.IsNullOrWhiteSpace(encoding))
                {
                    continue;
                }

                foreach (string token in encoding.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                {
                    if (!string.Equals(token, "identity", StringComparison.OrdinalIgnoreCase))
                    {
                        return true;
                    }
                }
            }

            return false;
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

    private sealed class PermitAndBoundedHttpContent : HttpContent
    {
        private readonly HttpContent _inner;
        private readonly IResourcePermit _permit;
        private readonly long _maxBytes;
        private readonly long? _sliceCap;
        private readonly long? _rangeFrom;
        private readonly long? _rangeTo;
        private readonly bool _countTowardCumulativeRange;
        private readonly bool _enforceStreamingCap;
        private readonly DownloadConsistencyState _state;
        private int _released;

        public PermitAndBoundedHttpContent(
            HttpContent inner,
            IResourcePermit permit,
            long maxBytes,
            long? sliceCap,
            long? rangeFrom,
            long? rangeTo,
            bool countTowardCumulativeRange,
            bool enforceStreamingCap,
            DownloadConsistencyState state)
        {
            _inner = inner;
            _permit = permit;
            _maxBytes = maxBytes;
            _sliceCap = sliceCap;
            _rangeFrom = rangeFrom;
            _rangeTo = rangeTo;
            _countTowardCumulativeRange = countTowardCumulativeRange;
            _enforceStreamingCap = enforceStreamingCap;
            _state = state;

            foreach (KeyValuePair<string, IEnumerable<string>> header in inner.Headers)
            {
                Headers.TryAddWithoutValidation(header.Key, header.Value);
            }
        }

        protected override async Task SerializeToStreamAsync(Stream stream, System.Net.TransportContext? context)
        {
            await using Stream bounded = await CreateContentReadStreamAsync().ConfigureAwait(false);
            await bounded.CopyToAsync(stream).ConfigureAwait(false);
        }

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
            return new PermitAndBoundedStream(
                innerStream,
                ReleasePermitOnce,
                _maxBytes,
                _sliceCap,
                _rangeFrom,
                _rangeTo,
                _countTowardCumulativeRange,
                _enforceStreamingCap,
                _state);
        }

        protected override async Task<Stream> CreateContentReadStreamAsync(CancellationToken cancellationToken)
        {
            Stream innerStream = await _inner.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
            return new PermitAndBoundedStream(
                innerStream,
                ReleasePermitOnce,
                _maxBytes,
                _sliceCap,
                _rangeFrom,
                _rangeTo,
                _countTowardCumulativeRange,
                _enforceStreamingCap,
                _state);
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

    private sealed class PermitAndBoundedStream(
        Stream inner,
        Action onDisposed,
        long maxBytes,
        long? sliceCap,
        long? rangeFrom,
        long? rangeTo,
        bool countTowardCumulativeRange,
        bool enforceStreamingCap,
        DownloadConsistencyState state) : Stream
    {
        private long _responseBytesRead;
        private int _disposed;

        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => inner.Length;
        public override long Position { get => _responseBytesRead; set => throw new NotSupportedException(); }
        public override void Flush() => inner.Flush();

        public override int Read(byte[] buffer, int offset, int count)
        {
            state.ThrowIfFatal();
            int read = inner.Read(buffer, offset, count);
            if (read == 0)
            {
                onDisposed();
            }
            else
            {
                AccountBytes(read);
            }

            return read;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            state.ThrowIfFatal();
            int read = await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (read == 0)
            {
                onDisposed();
            }
            else
            {
                AccountBytes(read);
            }

            return read;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        private void AccountBytes(int read)
        {
            _responseBytesRead += read;
            if (!enforceStreamingCap)
            {
                return;
            }

            if (_responseBytesRead > maxBytes || (sliceCap.HasValue && _responseBytesRead > sliceCap.Value))
            {
                InvalidOperationException ex = new(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Streamed response ({_responseBytesRead} bytes) exceeded MaxResponseBytes ceiling {maxBytes}."));
                throw state.RecordFatalError(ex);
            }

            if (countTowardCumulativeRange)
            {
                state.RecordRangeSliceProgress(rangeFrom, rangeTo, _responseBytesRead, read, maxBytes);
            }
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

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
