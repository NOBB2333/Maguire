using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;

namespace Maguire.Transport.Http;

/// <summary>
/// Configuration options for <see cref="HttpClientConnectionGroupPool"/> and <see cref="HttpTransport"/>.
/// </summary>
public sealed class HttpTransportOptions
{
    /// <summary>
    /// Gets the maximum number of pooled connection groups before LRU/idle eviction triggers.
    /// </summary>
    public int MaxConnectionGroups { get; init; } = 256;

    /// <summary>
    /// Gets the idle duration after which unused connection groups become eligible for eviction.
    /// </summary>
    public TimeSpan GroupIdleTimeout { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Gets <see cref="SocketsHttpHandler.PooledConnectionLifetime"/> for DNS rotation.
    /// </summary>
    public TimeSpan PooledConnectionLifetime { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Gets <see cref="SocketsHttpHandler.PooledConnectionIdleTimeout"/>.
    /// </summary>
    public TimeSpan PooledConnectionIdleTimeout { get; init; } = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Gets <see cref="SocketsHttpHandler.MaxConnectionsPerServer"/>.
    /// </summary>
    public int MaxConnectionsPerServer { get; init; } = 64;

    /// <summary>
    /// Gets the maximum known response payload size eligible for the pooled fast-buffer path (defaults to 64 KiB).
    /// </summary>
    public long SmallBufferThresholdBytes { get; init; } = 64 * 1024;

    /// <summary>
    /// Gets the default hard ceiling on response bytes when not overridden by <see cref="Abstractions.Ports.TransportContext"/>.
    /// </summary>
    public long DefaultMaxResponseBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>
    /// Gets the default timeout for receiving response headers.
    /// </summary>
    public TimeSpan HeaderTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets the per-read idle timeout enforced while consuming streaming or buffered response bodies.
    /// </summary>
    public TimeSpan ReadIdleTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets the automatic decompression setting for <see cref="SocketsHttpHandler"/>.
    /// Defaults to <see cref="DecompressionMethods.None"/> because <see cref="HttpTransport"/> applies
    /// bounded decompression (<see cref="MaxDecompressedBytes"/> and <see cref="MaxDecompressionRatio"/>)
    /// to prevent zip-bomb memory exhaustion.
    /// </summary>
    public DecompressionMethods AutomaticDecompression { get; init; } = DecompressionMethods.None;

    /// <summary>
    /// Gets the hard upper bound on decompressed bytes produced from a compressed HTTP response (defaults to 64 MiB).
    /// </summary>
    public long MaxDecompressedBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>
    /// Gets the maximum allowed decompressed-to-compressed expansion ratio before aborting as a decompression bomb (defaults to 20x).
    /// </summary>
    public double MaxDecompressionRatio { get; init; } = 20.0;

    /// <summary>
    /// Gets the minimum decompressed byte threshold before enforcing <see cref="MaxDecompressionRatio"/> so tiny legitimate
    /// responses are not false-flagged (defaults to 16 KiB).
    /// </summary>
    public long MinDecompressionRatioCheckBytes { get; init; } = 16 * 1024;

    /// <summary>
    /// Gets a value indicating whether rented pooled buffers should be zeroed on return/disposal (defaults to <see langword="true"/>).
    /// </summary>
    public bool ClearSensitiveBuffersOnDispose { get; init; } = true;
}

/// <summary>
/// Isolation key partitioning pooled <see cref="SocketsHttpHandler"/> instances across origin, tenant,
/// authorization scope, session, proxy, and TLS profile (<c>02-DOWNLOADER.md</c> §4).
/// </summary>
public readonly record struct ConnectionGroupKey(
    string Scheme,
    string Host,
    int Port,
    string AuthorizationScope,
    string ProxyUri,
    string TlsProfileId,
    string TenantId = "",
    string SessionId = "")
{
    /// <summary>
    /// Creates a normalized <see cref="ConnectionGroupKey"/> isolating connection pools by origin,
    /// authorization scope, tenant, session, proxy, and TLS profile.
    /// </summary>
    public static ConnectionGroupKey Create(
        Uri uri,
        string authorizationScope,
        Uri? proxyUri = null,
        string tlsProfileId = "default",
        string? tenantId = null,
        string? sessionId = null)
    {
        ArgumentNullException.ThrowIfNull(uri);
        ArgumentException.ThrowIfNullOrWhiteSpace(authorizationScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(tlsProfileId);

        return new ConnectionGroupKey(
            uri.Scheme.ToLowerInvariant(),
            uri.IdnHost.Trim('[', ']').ToLowerInvariant(),
            uri.Port,
            authorizationScope.Trim().ToLowerInvariant(),
            proxyUri?.AbsoluteUri.ToLowerInvariant() ?? string.Empty,
            tlsProfileId.Trim().ToLowerInvariant(),
            string.IsNullOrWhiteSpace(tenantId) ? string.Empty : tenantId.Trim().ToLowerInvariant(),
            string.IsNullOrWhiteSpace(sessionId) ? string.Empty : sessionId.Trim());
    }
}

/// <summary>
/// Active lease over a pooled <see cref="HttpMessageInvoker"/> preventing premature handler disposal while in flight.
/// </summary>
public sealed class ConnectionGroupLease : IDisposable
{
    private readonly Action _onRelease;
    private readonly Func<string?>? _getLastRemoteIp;
    private int _disposed;

    internal ConnectionGroupLease(HttpMessageInvoker invoker, Action onRelease, Func<string?>? getLastRemoteIp = null)
    {
        Invoker = invoker;
        _onRelease = onRelease;
        _getLastRemoteIp = getLastRemoteIp;
    }

    /// <summary>
    /// Gets the leased <see cref="HttpMessageInvoker"/>.
    /// </summary>
    public HttpMessageInvoker Invoker { get; }

    /// <summary>
    /// Gets the last remote IP address connected by this connection group, when known.
    /// </summary>
    public string? LastRemoteIp => _getLastRemoteIp?.Invoke();

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _onRelease();
        }
    }
}

/// <summary>
/// Bounded O(1) LRU pool of <see cref="HttpMessageInvoker"/> / <see cref="SocketsHttpHandler"/> connection groups
/// enforcing <c>UseCookies = false</c>, <c>AllowAutoRedirect = false</c>, <c>AutomaticDecompression = None</c>,
/// idle/LRU eviction with ref-counted safe disposal, and multi-IP SSRF-safe TCP connect validation.
/// </summary>
public sealed class HttpClientConnectionGroupPool : IDisposable
{
    internal static readonly HttpRequestOptionsKey<string> RemoteIpOptionKey = new("Maguire.RemoteIp");

    private readonly HttpTransportOptions _options;
    private readonly EndpointSecurityValidator _securityValidator;
    private readonly Func<string, CancellationToken, ValueTask<IPAddress[]>>? _dnsResolver;
    private readonly Lock _gate = new();
    private readonly Dictionary<ConnectionGroupKey, LinkedListNode<PooledInvokerEntry>> _entries = new();
    private readonly LinkedList<PooledInvokerEntry> _lru = new();
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="HttpClientConnectionGroupPool"/>.
    /// </summary>
    public HttpClientConnectionGroupPool(
        HttpTransportOptions? options = null,
        EndpointSecurityValidator? securityValidator = null,
        Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver = null)
    {
        _options = options ?? new HttpTransportOptions();
        _securityValidator = securityValidator ?? new EndpointSecurityValidator(dnsResolver: dnsResolver);
        _dnsResolver = dnsResolver;

        if (_options.MaxConnectionGroups <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxConnectionGroups must be positive.");
        }

        if (_options.MaxDecompressedBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxDecompressedBytes must be positive.");
        }

        if (double.IsNaN(_options.MaxDecompressionRatio) ||
            double.IsInfinity(_options.MaxDecompressionRatio) ||
            _options.MaxDecompressionRatio < 1.0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxDecompressionRatio must be finite and at least 1.0.");
        }
    }

    /// <summary>
    /// Gets the current number of active connection groups in the pool.
    /// </summary>
    public int GroupCount
    {
        get
        {
            lock (_gate)
            {
                return _entries.Count;
            }
        }
    }

    /// <summary>
    /// Acquires a ref-counted <see cref="ConnectionGroupLease"/> for <paramref name="key"/> in O(1) amortized time.
    /// </summary>
    public ConnectionGroupLease AcquireLease(ConnectionGroupKey key)
    {
        List<PooledInvokerEntry>? toDispose = null;
        PooledInvokerEntry entry;

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            long nowTicks = Stopwatch.GetTimestamp();
            EvictIdleTailLocked(nowTicks, _options.GroupIdleTimeout, ref toDispose);

            if (_entries.TryGetValue(key, out LinkedListNode<PooledInvokerEntry>? existingNode))
            {
                entry = existingNode.Value;
                entry.LastUsedTimestamp = nowTicks;
                entry.ActiveLeases++;
                _lru.Remove(existingNode);
                _lru.AddFirst(existingNode);
            }
            else
            {
                entry = CreateEntry(key, nowTicks);
                entry.ActiveLeases = 1;
                LinkedListNode<PooledInvokerEntry> node = new(entry);
                entry.Node = node;
                _lru.AddFirst(node);
                _entries.Add(key, node);

                while (_entries.Count > _options.MaxConnectionGroups && _lru.Last is not null)
                {
                    LinkedListNode<PooledInvokerEntry> tailNode = _lru.Last;
                    PooledInvokerEntry tailEntry = tailNode.Value;
                    if (ReferenceEquals(tailEntry, entry))
                    {
                        break;
                    }

                    _lru.RemoveLast();
                    tailEntry.Node = null;
                    _entries.Remove(tailEntry.Key);
                    tailEntry.Retired = true;

                    if (tailEntry.ActiveLeases == 0)
                    {
                        toDispose ??= [];
                        toDispose.Add(tailEntry);
                    }
                }
            }
        }

        DisposeEntries(toDispose);
        return new ConnectionGroupLease(entry.Invoker, () => Release(entry), () => Volatile.Read(ref entry.LastRemoteIp));
    }

    /// <summary>
    /// Evicts idle groups exceeding <see cref="HttpTransportOptions.GroupIdleTimeout"/> or <see cref="HttpTransportOptions.MaxConnectionGroups"/>.
    /// </summary>
    public int EvictIdleGroups()
    {
        List<PooledInvokerEntry>? toDispose = null;
        int evicted;

        lock (_gate)
        {
            if (_disposed)
            {
                return 0;
            }

            long nowTicks = Stopwatch.GetTimestamp();
            evicted = EvictIdleTailLocked(nowTicks, _options.GroupIdleTimeout, ref toDispose);

            LinkedListNode<PooledInvokerEntry>? node = _lru.Last;
            while (_entries.Count > _options.MaxConnectionGroups && node is not null)
            {
                LinkedListNode<PooledInvokerEntry>? prev = node.Previous;
                PooledInvokerEntry candidate = node.Value;
                if (candidate.ActiveLeases == 0)
                {
                    _lru.Remove(node);
                    candidate.Node = null;
                    _entries.Remove(candidate.Key);
                    candidate.Retired = true;
                    toDispose ??= [];
                    toDispose.Add(candidate);
                    evicted++;
                }

                node = prev;
            }
        }

        DisposeEntries(toDispose);
        return evicted;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        List<PooledInvokerEntry>? toDispose = null;

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            for (LinkedListNode<PooledInvokerEntry>? node = _lru.First; node is not null; node = node.Next)
            {
                PooledInvokerEntry entry = node.Value;
                entry.Retired = true;
                entry.Node = null;
                if (entry.ActiveLeases == 0)
                {
                    toDispose ??= [];
                    toDispose.Add(entry);
                }
            }

            _entries.Clear();
            _lru.Clear();
        }

        DisposeEntries(toDispose);
    }

    private void Release(PooledInvokerEntry entry)
    {
        bool shouldDispose = false;
        lock (_gate)
        {
            entry.ActiveLeases--;
            entry.LastUsedTimestamp = Stopwatch.GetTimestamp();
            if (entry.ActiveLeases == 0 && entry.Retired)
            {
                shouldDispose = true;
            }
            else if (!entry.Retired && entry.Node is not null)
            {
                // Maintain monotonic LastUsedTimestamp order from head (newest) to tail (oldest).
                _lru.Remove(entry.Node);
                _lru.AddFirst(entry.Node);
            }
        }

        if (shouldDispose)
        {
            entry.Invoker.Dispose();
        }
    }

    private int EvictIdleTailLocked(long nowTicks, TimeSpan idleTimeout, ref List<PooledInvokerEntry>? toDispose)
    {
        int evicted = 0;
        LinkedListNode<PooledInvokerEntry>? node = _lru.Last;

        while (node is not null)
        {
            LinkedListNode<PooledInvokerEntry>? prev = node.Previous;
            PooledInvokerEntry candidate = node.Value;
            TimeSpan elapsed = Stopwatch.GetElapsedTime(candidate.LastUsedTimestamp, nowTicks);
            if (elapsed < idleTimeout)
            {
                break;
            }

            if (candidate.ActiveLeases == 0)
            {
                _lru.Remove(node);
                candidate.Node = null;
                _entries.Remove(candidate.Key);
                candidate.Retired = true;
                toDispose ??= [];
                toDispose.Add(candidate);
                evicted++;
            }

            node = prev;
        }

        return evicted;
    }

    private PooledInvokerEntry CreateEntry(ConnectionGroupKey key, long nowTicks)
    {
        PooledInvokerEntry?[] entryRef = new PooledInvokerEntry?[1];
        SocketsHttpHandler handler = new()
        {
            UseCookies = false,
            AllowAutoRedirect = false,
            PooledConnectionLifetime = _options.PooledConnectionLifetime,
            PooledConnectionIdleTimeout = _options.PooledConnectionIdleTimeout,
            MaxConnectionsPerServer = _options.MaxConnectionsPerServer,
            // NEVER enable unbounded automatic decompression on SocketsHttpHandler; HttpTransport enforces BoundedDecompressionStream.
            AutomaticDecompression = DecompressionMethods.None,
            ConnectCallback = (context, cancellationToken) => ConnectValidatedAsync(context, entryRef[0], cancellationToken),
        };

        if (!string.IsNullOrEmpty(key.ProxyUri))
        {
            handler.Proxy = new WebProxy(new Uri(key.ProxyUri, UriKind.Absolute));
            handler.UseProxy = true;
        }
        else
        {
            handler.UseProxy = false;
        }

        HttpMessageInvoker invoker = new(handler, disposeHandler: true);
        PooledInvokerEntry entry = new(key, invoker, nowTicks);
        entryRef[0] = entry;
        return entry;
    }

    private async ValueTask<Stream> ConnectValidatedAsync(
        SocketsHttpConnectionContext context,
        PooledInvokerEntry? entry,
        CancellationToken cancellationToken)
    {
        string host = context.DnsEndPoint.Host.Trim('[', ']');
        int port = context.DnsEndPoint.Port;

        IPAddress[] addresses;
        if (IPAddress.TryParse(host, out IPAddress? literalIp))
        {
            addresses = [literalIp];
        }
        else
        {
            addresses = _dnsResolver is not null
                ? await _dnsResolver(host, cancellationToken).ConfigureAwait(false)
                : await Dns.GetHostAddressesAsync(host, cancellationToken).ConfigureAwait(false);
        }

        if (addresses is null || addresses.Length == 0)
        {
            throw new HttpRequestException($"DNS resolution returned no addresses for '{host}'.");
        }

        // Validate EVERY resolved IP before opening ANY socket (eliminates mixed-record DNS rebinding).
        for (int i = 0; i < addresses.Length; i++)
        {
            EndpointValidationResult validation = _securityValidator.ValidateAddress(addresses[i], port, host);
            if (!validation.IsAllowed)
            {
                throw new UnauthorizedAccessException(
                    validation.RejectionReason ?? $"Address '{addresses[i]}' for '{host}:{port}' is blocked by EndpointSecurityPolicy.");
            }
        }

        // Iterate all validated safe IPs with multi-IP fallback.
        Exception? lastFailure = null;
        for (int i = 0; i < addresses.Length; i++)
        {
            IPAddress candidate = addresses[i];
            Socket socket = new(candidate.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
            {
                NoDelay = true,
            };

            try
            {
                await socket.ConnectAsync(new IPEndPoint(candidate, port), cancellationToken).ConfigureAwait(false);
                string remoteIp = (socket.RemoteEndPoint as IPEndPoint)?.Address.ToString() ?? candidate.ToString();
                if (entry is not null)
                {
                    Volatile.Write(ref entry.LastRemoteIp, remoteIp);
                }

                context.InitialRequestMessage?.Options.Set(RemoteIpOptionKey, remoteIp);
                return new NetworkStream(socket, ownsSocket: true);
            }
            catch (OperationCanceledException)
            {
                socket.Dispose();
                throw;
            }
            catch (Exception ex)
            {
                socket.Dispose();
                lastFailure = ex;
            }
        }

        throw new HttpRequestException(
            string.Create(CultureInfo.InvariantCulture, $"Failed to connect to any validated address for '{host}:{port}'."),
            lastFailure);
    }

    private static void DisposeEntries(List<PooledInvokerEntry>? entries)
    {
        if (entries is null)
        {
            return;
        }

        for (int i = 0; i < entries.Count; i++)
        {
            entries[i].Invoker.Dispose();
        }
    }

    private sealed class PooledInvokerEntry(ConnectionGroupKey key, HttpMessageInvoker invoker, long lastUsedTimestamp)
    {
        public ConnectionGroupKey Key { get; } = key;
        public HttpMessageInvoker Invoker { get; } = invoker;
        public LinkedListNode<PooledInvokerEntry>? Node { get; set; }
        public long LastUsedTimestamp { get; set; } = lastUsedTimestamp;
        public int ActiveLeases { get; set; }
        public bool Retired { get; set; }
        public string? LastRemoteIp;
    }
}
