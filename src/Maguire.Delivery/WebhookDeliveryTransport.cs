using System.Collections.Concurrent;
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
    /// Gets the <see cref="System.TimeProvider"/> used for HMAC timestamps.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Signed HTTP webhook <see cref="IDeliveryTransport"/> enforcing HMAC-SHA256 signatures, SSRF validation,
/// per-request timeouts, and token-bucket rate limiting (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class WebhookDeliveryTransport : IDeliveryTransport, IDisposable
{
    private readonly HttpClient _httpClient;
    private readonly bool _ownsHttpClient;
    private readonly WebhookEndpointValidator _validator;
    private readonly Func<string?, string?> _secretResolver;
    private readonly Func<TenantId, string?, CancellationToken, ValueTask<string?>>? _tenantSecretResolver;
    private readonly WebhookTransportOptions _options;
    private readonly ConcurrentDictionary<string, TokenBucketRateLimiter> _limiters = new(StringComparer.Ordinal);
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
                PooledConnectionLifetime = TimeSpan.FromMinutes(2),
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

        TokenBucketRateLimiter limiter = _limiters.GetOrAdd(
            subscription.SubscriptionId,
            _ => new TokenBucketRateLimiter(new TokenBucketRateLimiterOptions
            {
                TokenLimit = Math.Max(1, _options.BurstCapacity),
                TokensPerPeriod = Math.Max(1, (int)Math.Ceiling(_options.MaxRequestsPerSecondPerSubscription)),
                ReplenishmentPeriod = TimeSpan.FromSeconds(1),
                AutoReplenishment = true,
                QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
                QueueLimit = Math.Max(8, _options.BurstCapacity),
            }));

        using RateLimitLease lease = await limiter.AcquireAsync(1, ct).ConfigureAwait(false);
        if (!lease.IsAcquired)
        {
            return new DeliveryResult(false, IsPermanentFailure: false, "Webhook rate limit exceeded.");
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
                return new DeliveryResult(true, IsPermanentFailure: false);
            }

            bool permanent = code is >= 400 and < 500 && code != 408 && code != 429;
            return new DeliveryResult(false, permanent, $"Webhook returned HTTP {code}.");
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
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        foreach (TokenBucketRateLimiter limiter in _limiters.Values)
        {
            limiter.Dispose();
        }

        _limiters.Clear();
        if (_ownsHttpClient)
        {
            _httpClient.Dispose();
        }
    }
}
