using System.Buffers;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Threading.RateLimiting;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Delivery;

/// <summary>
/// Configuration options for <see cref="WebhookDeliveryTransport"/>.
/// </summary>
public sealed class WebhookTransportOptions
{
    /// <summary>
    /// Gets the per-delivery HTTP request timeout (defaults to 3 seconds).
    /// </summary>
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(3);

    /// <summary>
    /// Gets the maximum requests per second permitted per subscription destination (defaults to 100 RPS).
    /// </summary>
    public double MaxRequestsPerSecondPerSubscription { get; init; } = 100.0;

    /// <summary>
    /// Gets the burst token bucket capacity per subscription (defaults to 100).
    /// </summary>
    public int BurstCapacity { get; init; } = 100;

    /// <summary>
    /// Gets the SSRF security policy applied to webhook target URLs.
    /// </summary>
    public WebhookSecurityPolicy SecurityPolicy { get; init; } = new();

    /// <summary>
    /// Gets the maximum number of per-subscription rate limiters cached in memory before LRU eviction (defaults to 1024).
    /// </summary>
    public int MaxTrackedSubscriptionLimiters { get; init; } = 1024;

    /// <summary>
    /// Gets the idle window after which unused per-subscription rate limiters are eligible for eviction (defaults to 10 minutes).
    /// </summary>
    public TimeSpan LimiterIdleEvictionWindow { get; init; } = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Gets the <see cref="System.TimeProvider"/> used for HMAC timestamps and limiter eviction.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Signed HTTP webhook <see cref="IDeliveryTransport"/> enforcing HMAC-SHA256 signatures, SSRF validation
/// (with <c>UseProxy = false</c> and DNS-rebinding <c>ConnectCallback</c>), bounded LRU per-subscription rate
/// limiting (zero timer leaks), bounded 4 KiB 2xx response draining for HTTP/1.1 keep-alive health, and
/// per-request timeouts (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class WebhookDeliveryTransport : IDeliveryTransport, IDisposable
{
    /// <summary>
    /// Maximum 2xx response body bytes drained to preserve HTTP/1.1 keep-alive connection reuse without unbounded buffering.
    /// </summary>
    public const int MaxResponseDrainBytes = 4096;

    private sealed class LimiterEntry
    {
        public required TokenBucketRateLimiter Limiter { get; init; }
        public long LastUsedUtcTicks;
        public int ActiveUsers;
        public bool Evicted;
    }

    private readonly HttpClient _httpClient;
    private readonly bool _ownsHttpClient;
    private readonly WebhookEndpointValidator _validator;
    private readonly Func<string?, string?> _secretResolver;
    private readonly Func<TenantId, string?, CancellationToken, ValueTask<string?>>? _tenantSecretResolver;
    private readonly WebhookTransportOptions _options;
    private readonly Lock _limiterGate = new();
    private readonly Dictionary<string, LimiterEntry> _limiters = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="WebhookDeliveryTransport"/>.
    /// </summary>
    public WebhookDeliveryTransport(
        HttpClient? httpClient = null,
        Func<string?, string?>? secretResolver = null,
        WebhookTransportOptions? options = null,
        Func<TenantId, string?, CancellationToken, ValueTask<string?>>? tenantSecretResolver = null)
    {
        _options = options ?? new WebhookTransportOptions();
        _validator = new WebhookEndpointValidator(_options.SecurityPolicy);
        _secretResolver = secretResolver ?? (static secretRef => secretRef);
        _tenantSecretResolver = tenantSecretResolver;

        if (httpClient is null)
        {
            SocketsHttpHandler handler = new()
            {
                AllowAutoRedirect = false,
                UseCookies = false,
                UseProxy = false,
                Proxy = null,
                AutomaticDecompression = DecompressionMethods.None,
                PooledConnectionLifetime = TimeSpan.FromMinutes(2),
                ConnectTimeout = _options.RequestTimeout,
                ConnectCallback = ConnectValidatedAsync,
            };
            _httpClient = new HttpClient(handler, disposeHandler: true);
            _ownsHttpClient = true;
        }
        else
        {
            _httpClient = httpClient;
            _ownsHttpClient = false;
        }
    }

    /// <summary>
    /// Gets the current number of tracked per-subscription rate limiter entries.
    /// </summary>
    public int ActiveLimiterCount
    {
        get
        {
            using (_limiterGate.EnterScope())
            {
                return _limiters.Count;
            }
        }
    }

    /// <inheritdoc />
    public SubscriptionKind Kind => SubscriptionKind.Webhook;

    /// <inheritdoc />
    public async ValueTask<DeliveryResult> DeliverAsync(
        DeliverySubscription subscription,
        DeliveryMessage message,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        ArgumentNullException.ThrowIfNull(message);
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (!Uri.TryCreate(subscription.Destination, UriKind.Absolute, out Uri? targetUri))
        {
            return new DeliveryResult(false, IsPermanentFailure: true, "Webhook destination is not a valid absolute URI.");
        }

        try
        {
            await _validator.ValidateOrThrowAsync(targetUri, ct).ConfigureAwait(false);
        }
        catch (UnauthorizedAccessException ex)
        {
            return new DeliveryResult(false, IsPermanentFailure: true, ex.Message);
        }
        catch (HttpRequestException ex)
        {
            return new DeliveryResult(false, IsPermanentFailure: false, ex.Message);
        }

        LimiterEntry limiterEntry = AcquireLimiterEntry(subscription.SubscriptionId);
        try
        {
            using RateLimitLease lease = await limiterEntry.Limiter.AcquireAsync(1, ct).ConfigureAwait(false);
            if (!lease.IsAcquired)
            {
                return new DeliveryResult(false, IsPermanentFailure: false, "Webhook rate limit exceeded.");
            }
        }
        finally
        {
            ReleaseLimiterEntry(limiterEntry);
        }

        string secret;
        if (_tenantSecretResolver is not null)
        {
            if (string.IsNullOrWhiteSpace(subscription.SecretRef))
            {
                secret = string.Empty;
            }
            else
            {
                string? resolvedSecret = await _tenantSecretResolver(subscription.TenantId, subscription.SecretRef, ct)
                    .ConfigureAwait(false);
                if (resolvedSecret is null)
                {
                    return new DeliveryResult(
                        false,
                        IsPermanentFailure: false,
                        $"Webhook secret reference '{subscription.SecretRef}' could not be resolved from tenant secret vault.");
                }

                secret = resolvedSecret;
            }
        }
        else
        {
            secret = _secretResolver(subscription.SecretRef) ?? string.Empty;
        }
        long timestampMs = _options.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds();
        string timestampStr = timestampMs.ToString(CultureInfo.InvariantCulture);
        string eventIdStr = message.EventId.Value.ToString(CultureInfo.InvariantCulture);
        string signature = ComputeSignature(secret, timestampStr, eventIdStr, message.PayloadUtf8Json.Span);

        using CancellationTokenSource timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(_options.RequestTimeout);

        using HttpRequestMessage request = new(HttpMethod.Post, targetUri);
        request.Headers.Add("X-Maguire-Event-Id", eventIdStr);
        request.Headers.Add("X-Maguire-Event-Type", message.EventType);
        request.Headers.Add("X-Maguire-Timestamp", timestampStr);
        request.Headers.Add("X-Maguire-Signature-256", $"sha256={signature}");

        ByteArrayContent content = new(message.PayloadUtf8Json.ToArray());
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        request.Content = content;

        try
        {
            using HttpResponseMessage response = await _httpClient
                .SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeoutCts.Token)
                .ConfigureAwait(false);

            int code = (int)response.StatusCode;
            if (code is >= 200 and < 300)
            {
                // Drain bounded 4 KiB 2xx response bodies so HTTP/1.1 keep-alive connections stay reusable
                // while oversized bodies abort immediately so response.Dispose() closes the socket safely.
                await DrainBoundedResponseBodyAsync(response.Content, timeoutCts.Token).ConfigureAwait(false);
                return new DeliveryResult(true, IsPermanentFailure: false);
            }

            bool permanent = code is >= 400 and < 500 && code != 408 && code != 429;
            return new DeliveryResult(false, permanent, $"Webhook returned HTTP {code}.");
        }
        catch (UnauthorizedAccessException ex)
        {
            return new DeliveryResult(false, IsPermanentFailure: true, ex.Message);
        }
        catch (HttpRequestException ex) when (ex.InnerException is UnauthorizedAccessException ssrfEx)
        {
            return new DeliveryResult(false, IsPermanentFailure: true, ssrfEx.Message);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return new DeliveryResult(false, IsPermanentFailure: false, $"Webhook request timed out after {_options.RequestTimeout.TotalMilliseconds:F0}ms.");
        }
        catch (HttpRequestException ex)
        {
            return new DeliveryResult(false, IsPermanentFailure: false, ex.Message);
        }
    }

    private static async ValueTask DrainBoundedResponseBodyAsync(HttpContent? content, CancellationToken ct)
    {
        if (content is null)
        {
            return;
        }

        try
        {
            await using Stream stream = await content.ReadAsStreamAsync(ct).ConfigureAwait(false);
            byte[] buffer = ArrayPool<byte>.Shared.Rent(MaxResponseDrainBytes);
            try
            {
                int totalRead = 0;
                while (totalRead < MaxResponseDrainBytes)
                {
                    int remaining = MaxResponseDrainBytes - totalRead;
                    int read = await stream.ReadAsync(buffer.AsMemory(0, remaining), ct).ConfigureAwait(false);
                    if (read == 0)
                    {
                        return;
                    }

                    totalRead += read;
                }

                // Probe 1 more byte to confirm EOF right at the 4 KiB boundary; if more data exists, stop immediately.
                _ = await stream.ReadAsync(buffer.AsMemory(0, 1), ct).ConfigureAwait(false);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Keep 2xx delivery outcome intact; response.Dispose() will cleanly tear down slow keep-alive socket.
        }
        catch (IOException)
        {
            // Keep 2xx delivery outcome intact; response.Dispose() will close broken stream.
        }
    }

    private LimiterEntry AcquireLimiterEntry(string subscriptionId)
    {
        long nowTicks = _options.TimeProvider.GetUtcNow().UtcTicks;
        int maxTracked = Math.Max(1, _options.MaxTrackedSubscriptionLimiters);
        long idleCutoffTicks = _options.LimiterIdleEvictionWindow > TimeSpan.Zero
            ? nowTicks - _options.LimiterIdleEvictionWindow.Ticks
            : long.MinValue;
        List<TokenBucketRateLimiter>? toDispose = null;

        LimiterEntry entry;
        using (_limiterGate.EnterScope())
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (_limiters.TryGetValue(subscriptionId, out LimiterEntry? existing))
            {
                existing.LastUsedUtcTicks = nowTicks;
                existing.ActiveUsers++;
                entry = existing;
            }
            else
            {
                entry = new LimiterEntry
                {
                    Limiter = new TokenBucketRateLimiter(new TokenBucketRateLimiterOptions
                    {
                        TokenLimit = Math.Max(1, _options.BurstCapacity),
                        TokensPerPeriod = Math.Max(1, (int)Math.Ceiling(_options.MaxRequestsPerSecondPerSubscription)),
                        ReplenishmentPeriod = TimeSpan.FromSeconds(1),
                        AutoReplenishment = true,
                        QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
                        QueueLimit = Math.Max(8, _options.BurstCapacity),
                    }),
                    LastUsedUtcTicks = nowTicks,
                    ActiveUsers = 1,
                };
                _limiters[subscriptionId] = entry;
            }

            if (_limiters.Count > maxTracked)
            {
                // First sweep idle entries past LimiterIdleEvictionWindow, then evict LRU entries down to maxTracked.
                List<string>? idleKeys = null;
                foreach ((string key, LimiterEntry candidate) in _limiters)
                {
                    if (!ReferenceEquals(candidate, entry) &&
                        candidate.ActiveUsers == 0 &&
                        candidate.LastUsedUtcTicks < idleCutoffTicks)
                    {
                        idleKeys ??= [];
                        idleKeys.Add(key);
                    }
                }

                if (idleKeys is not null)
                {
                    foreach (string k in idleKeys)
                    {
                        if (_limiters.Remove(k, out LimiterEntry? removed))
                        {
                            removed.Evicted = true;
                            if (removed.ActiveUsers == 0)
                            {
                                toDispose ??= [];
                                toDispose.Add(removed.Limiter);
                            }
                        }
                    }
                }

                while (_limiters.Count > maxTracked)
                {
                    string? oldestKey = null;
                    long oldestTicks = long.MaxValue;
                    foreach ((string key, LimiterEntry candidate) in _limiters)
                    {
                        if (ReferenceEquals(candidate, entry))
                        {
                            continue;
                        }

                        if (candidate.LastUsedUtcTicks < oldestTicks)
                        {
                            oldestTicks = candidate.LastUsedUtcTicks;
                            oldestKey = key;
                        }
                    }

                    if (oldestKey is null)
                    {
                        break;
                    }

                    if (_limiters.Remove(oldestKey, out LimiterEntry? evicted))
                    {
                        evicted.Evicted = true;
                        if (evicted.ActiveUsers == 0)
                        {
                            toDispose ??= [];
                            toDispose.Add(evicted.Limiter);
                        }
                    }
                }
            }
        }

        if (toDispose is not null)
        {
            foreach (TokenBucketRateLimiter lim in toDispose)
            {
                lim.Dispose();
            }
        }

        return entry;
    }

    private void ReleaseLimiterEntry(LimiterEntry entry)
    {
        bool shouldDispose = false;
        using (_limiterGate.EnterScope())
        {
            entry.ActiveUsers--;
            if (entry.ActiveUsers <= 0 && (entry.Evicted || _disposed))
            {
                shouldDispose = true;
            }
        }

        if (shouldDispose)
        {
            entry.Limiter.Dispose();
        }
    }

    private async ValueTask<Stream> ConnectValidatedAsync(
        SocketsHttpConnectionContext context,
        CancellationToken cancellationToken)
    {
        IPAddress[] addresses = await _validator
            .ResolveAndValidateAddressesAsync(context.DnsEndPoint.Host, context.DnsEndPoint.Port, cancellationToken)
            .ConfigureAwait(false);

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

    /// <summary>
    /// Computes the canonical HMAC-SHA256 hex signature verified by webhook receivers:
    /// <c>HMAC-SHA256(secret, "{timestampMs}.{eventId}.{payloadBytes}")</c>.
    /// </summary>
    public static string ComputeSignature(
        string secret,
        string timestampMs,
        string eventId,
        ReadOnlySpan<byte> payloadUtf8)
    {
        byte[] key = Encoding.UTF8.GetBytes(secret);
        byte[] prefix = Encoding.UTF8.GetBytes($"{timestampMs}.{eventId}.");

        using IncrementalHash hmac = IncrementalHash.CreateHMAC(HashAlgorithmName.SHA256, key);
        hmac.AppendData(prefix);
        hmac.AppendData(payloadUtf8);

        Span<byte> mac = stackalloc byte[32];
        hmac.GetHashAndReset(mac);
        return Convert.ToHexStringLower(mac);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        List<TokenBucketRateLimiter> toDispose = [];
        using (_limiterGate.EnterScope())
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            foreach (LimiterEntry entry in _limiters.Values)
            {
                entry.Evicted = true;
                if (entry.ActiveUsers <= 0)
                {
                    toDispose.Add(entry.Limiter);
                }
            }

            _limiters.Clear();
        }

        foreach (TokenBucketRateLimiter limiter in toDispose)
        {
            limiter.Dispose();
        }

        if (_ownsHttpClient)
        {
            _httpClient.Dispose();
        }
    }
}
