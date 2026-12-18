using System.Collections.Concurrent;
using System.Diagnostics;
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
    /// Gets the automatic decompression methods applied by <see cref="SocketsHttpHandler"/>.
    /// </summary>
    public DecompressionMethods AutomaticDecompression { get; init; } =
        DecompressionMethods.GZip | DecompressionMethods.Deflate | DecompressionMethods.Brotli;
}

/// <summary>
/// Isolation key partitioning pooled <see cref="SocketsHttpHandler"/> instances (<c>02-DOWNLOADER.md</c> §4).
/// </summary>
public readonly record struct ConnectionGroupKey(
    string Scheme,
    string Host,
    int Port,
    string AuthorizationScope,
    string ProxyUri,
    string TlsProfileId)
{
    /// <summary>
    /// Creates a normalized <see cref="ConnectionGroupKey"/>.
    /// </summary>
    public static ConnectionGroupKey Create(
        Uri uri,
        string authorizationScope,
        Uri? proxyUri = null,
        string tlsProfileId = "default")
    {
        ArgumentNullException.ThrowIfNull(uri);
        ArgumentException.ThrowIfNullOrWhiteSpace(authorizationScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(tlsProfileId);

        return new ConnectionGroupKey(
            uri.Scheme.ToLowerInvariant(),
            uri.Host.Trim('[', ']').ToLowerInvariant(),
            uri.Port,
            authorizationScope.Trim().ToLowerInvariant(),
            proxyUri?.AbsoluteUri.ToLowerInvariant() ?? string.Empty,
            tlsProfileId.Trim().ToLowerInvariant());
    }
}

/// <summary>
/// Active lease over a pooled <see cref="HttpMessageInvoker"/> preventing premature handler disposal while in flight.
/// </summary>
public sealed class ConnectionGroupLease : IDisposable
{
    private readonly HttpClientConnectionGroupPool.PooledInvokerEntry _entry;
    private int _disposed;

    internal ConnectionGroupLease(HttpClientConnectionGroupPool.PooledInvokerEntry entry)
    {
        _entry = entry;
    }

    /// <summary>
    /// Gets the leased <see cref="HttpMessageInvoker"/>.
    /// </summary>
    public HttpMessageInvoker Invoker => _entry.Invoker;

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _entry.Release();
        }
    }
}

/// <summary>
/// Bounded pool of <see cref="HttpMessageInvoker"/> / <see cref="SocketsHttpHandler"/> connection groups
/// enforcing <c>UseCookies = false</c>, <c>AllowAutoRedirect = false</c>, idle eviction, and SSRF-safe TCP connect validation.
/// </summary>
public sealed class HttpClientConnectionGroupPool : IDisposable
{
    private readonly HttpTransportOptions _options;
    private readonly EndpointSecurityValidator _securityValidator;
    private readonly ConcurrentDictionary<ConnectionGroupKey, Lazy<PooledInvokerEntry>> _groups = new();
    private readonly Lock _evictionGate = new();
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="HttpClientConnectionGroupPool"/>.
    /// </summary>
    public HttpClientConnectionGroupPool(
        HttpTransportOptions? options = null,
        EndpointSecurityValidator? securityValidator = null)
    {
        _options = options ?? new HttpTransportOptions();
        _securityValidator = securityValidator ?? new EndpointSecurityValidator();

        if (_options.MaxConnectionGroups <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxConnectionGroups must be positive.");
        }
    }

    /// <summary>
    /// Gets the current number of active connection groups in the pool.
    /// </summary>
    public int GroupCount => _groups.Count;

    /// <summary>
    /// Acquires a refcounted <see cref="ConnectionGroupLease"/> for <paramref name="key"/>.
    /// </summary>
    public ConnectionGroupLease AcquireLease(ConnectionGroupKey key)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        while (true)
        {
            Lazy<PooledInvokerEntry> lazyEntry = _groups.GetOrAdd(
                key,
                static (k, self) => new Lazy<PooledInvokerEntry>(
                    () => self.CreateEntry(k),
                    LazyThreadSafetyMode.ExecutionAndPublication),
                this);

            PooledInvokerEntry entry = lazyEntry.Value;
            if (entry.TryAcquire())
            {
                if (_groups.Count > _options.MaxConnectionGroups)
                {
                    EvictIdleGroups();
                }

                return new ConnectionGroupLease(entry);
            }

            // Entry was evicted concurrently; remove stale reference if still present and retry.
            _groups.TryRemove(new KeyValuePair<ConnectionGroupKey, Lazy<PooledInvokerEntry>>(key, lazyEntry));
        }
    }

    /// <summary>
    /// Evicts idle groups exceeding <see cref="HttpTransportOptions.GroupIdleTimeout"/> or <see cref="HttpTransportOptions.MaxConnectionGroups"/>.
    /// </summary>
    public int EvictIdleGroups()
    {
        using (_evictionGate.EnterScope())
        {
            long nowTicks = Stopwatch.GetTimestamp();
            double idleTimeoutSeconds = _options.GroupIdleTimeout.TotalSeconds;
            int evicted = 0;

            List<KeyValuePair<ConnectionGroupKey, Lazy<PooledInvokerEntry>>> snapshot = [.. _groups];
            foreach ((ConnectionGroupKey key, Lazy<PooledInvokerEntry> lazyEntry) in snapshot)
            {
                if (!lazyEntry.IsValueCreated)
                {
                    continue;
                }

                PooledInvokerEntry entry = lazyEntry.Value;
                double idleSeconds = Stopwatch.GetElapsedTime(entry.LastUsedTimestamp, nowTicks).TotalSeconds;
                if (idleSeconds >= idleTimeoutSeconds && entry.ActiveLeases == 0)
                {
                    if (_groups.TryRemove(new KeyValuePair<ConnectionGroupKey, Lazy<PooledInvokerEntry>>(key, lazyEntry)))
                    {
                        entry.MarkRetired();
                        evicted++;
                    }
                }
            }

            if (_groups.Count > _options.MaxConnectionGroups)
            {
                IOrderedEnumerable<KeyValuePair<ConnectionGroupKey, Lazy<PooledInvokerEntry>>> lruCandidates = _groups
                    .Where(static kvp => kvp.Value.IsValueCreated && kvp.Value.Value.ActiveLeases == 0)
                    .OrderBy(static kvp => kvp.Value.Value.LastUsedTimestamp);

                foreach ((ConnectionGroupKey key, Lazy<PooledInvokerEntry> lazyEntry) in lruCandidates)
                {
                    if (_groups.Count <= _options.MaxConnectionGroups)
                    {
                        break;
                    }

                    if (_groups.TryRemove(new KeyValuePair<ConnectionGroupKey, Lazy<PooledInvokerEntry>>(key, lazyEntry)))
                    {
                        lazyEntry.Value.MarkRetired();
                        evicted++;
                    }
                }
            }

            return evicted;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach ((_, Lazy<PooledInvokerEntry> lazyEntry) in _groups)
        {
            if (lazyEntry.IsValueCreated)
            {
                lazyEntry.Value.MarkRetired();
            }
        }

        _groups.Clear();
    }

    private PooledInvokerEntry CreateEntry(ConnectionGroupKey key)
    {
        SocketsHttpHandler handler = new()
        {
            UseCookies = false,
            AllowAutoRedirect = false,
            PooledConnectionLifetime = _options.PooledConnectionLifetime,
            PooledConnectionIdleTimeout = _options.PooledConnectionIdleTimeout,
            MaxConnectionsPerServer = _options.MaxConnectionsPerServer,
            AutomaticDecompression = _options.AutomaticDecompression,
            ConnectCallback = ConnectValidatedAsync,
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
        return new PooledInvokerEntry(invoker);
    }

    private async ValueTask<Stream> ConnectValidatedAsync(
        SocketsHttpConnectionContext context,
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
            addresses = await Dns.GetHostAddressesAsync(host, cancellationToken).ConfigureAwait(false);
        }

        if (addresses.Length == 0)
        {
            throw new HttpRequestException($"DNS resolution returned no addresses for '{host}'.");
        }

        IPAddress? selected = null;
        foreach (IPAddress addr in addresses)
        {
            EndpointValidationResult validation = _securityValidator.ValidateAddress(addr, port, host);
            if (!validation.IsAllowed)
            {
                throw new UnauthorizedAccessException(
                    validation.RejectionReason ?? $"Address '{addr}' for '{host}:{port}' is blocked by EndpointSecurityPolicy.");
            }

            selected ??= addr;
        }

        Socket socket = new(selected!.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
        };

        try
        {
            await socket.ConnectAsync(selected, port, cancellationToken).ConfigureAwait(false);
            return new NetworkStream(socket, ownsSocket: true);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    internal sealed class PooledInvokerEntry
    {
        private int _refCount = 1; // 1 represents pool ownership; drops when retired.
        private int _retired;
        private long _lastUsedTimestamp = Stopwatch.GetTimestamp();

        public PooledInvokerEntry(HttpMessageInvoker invoker)
        {
            Invoker = invoker;
        }

        public HttpMessageInvoker Invoker { get; }

        public int ActiveLeases => Math.Max(0, Volatile.Read(ref _refCount) - (Volatile.Read(ref _retired) == 0 ? 1 : 0));

        public long LastUsedTimestamp => Volatile.Read(ref _lastUsedTimestamp);

        public bool TryAcquire()
        {
            while (true)
            {
                int current = Volatile.Read(ref _refCount);
                if (current <= 0 || Volatile.Read(ref _retired) != 0)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _refCount, current + 1, current) == current)
                {
                    Volatile.Write(ref _lastUsedTimestamp, Stopwatch.GetTimestamp());
                    return true;
                }
            }
        }

        public void Release()
        {
            Volatile.Write(ref _lastUsedTimestamp, Stopwatch.GetTimestamp());
            if (Interlocked.Decrement(ref _refCount) == 0)
            {
                Invoker.Dispose();
            }
        }

        public void MarkRetired()
        {
            if (Interlocked.Exchange(ref _retired, 1) == 0)
            {
                if (Interlocked.Decrement(ref _refCount) == 0)
                {
                    Invoker.Dispose();
                }
            }
        }
    }
}
