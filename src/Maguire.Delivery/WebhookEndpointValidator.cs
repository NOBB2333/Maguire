using System.Net;
using System.Net.Sockets;

namespace Maguire.Delivery;

/// <summary>
/// SSRF security policy governing webhook destinations (<c>TECHNICAL-SPEC.md</c> §11.3, §13.3).
/// </summary>
public sealed class WebhookSecurityPolicy
{
    /// <summary>
    /// Gets allowed URI schemes (defaults to <c>http</c> and <c>https</c>).
    /// </summary>
    public IReadOnlySet<string> AllowedSchemes { get; init; } =
        new HashSet<string>(["http", "https"], StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets explicitly allowlisted loopback <c>host:port</c> authorities for local test receivers.
    /// </summary>
    public IReadOnlySet<string> AllowedLoopbackAuthorities { get; init; } =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets whether loopback addresses (<c>127.0.0.0/8</c>, <c>::1</c>, <c>localhost</c>) are blocked unless allowlisted.
    /// </summary>
    public bool BlockLoopback { get; init; } = true;

    /// <summary>
    /// Gets whether RFC1918/CGNAT/ULA private networks are blocked.
    /// </summary>
    public bool BlockPrivateNetworks { get; init; } = true;

    /// <summary>
    /// Gets whether link-local and cloud metadata addresses (<c>169.254.0.0/16</c>, <c>fe80::/10</c>) are blocked.
    /// </summary>
    public bool BlockLinkLocalAndMetadata { get; init; } = true;

    /// <summary>
    /// Gets whether DNS hostnames are resolved to verify resolved IP addresses against SSRF ranges.
    /// </summary>
    public bool ResolveDns { get; init; } = true;

    /// <summary>
    /// Gets an optional custom DNS resolver override (used for deterministic DNS-rebinding testing).
    /// </summary>
    public Func<string, CancellationToken, ValueTask<IPAddress[]>>? DnsResolver { get; init; }
}

/// <summary>
/// Validates webhook target URLs against SSRF network boundaries prior to outbound HTTP dispatch.
/// </summary>
public sealed class WebhookEndpointValidator
{
    private readonly WebhookSecurityPolicy _policy;

    /// <summary>
    /// Initializes a new <see cref="WebhookEndpointValidator"/>.
    /// </summary>
    public WebhookEndpointValidator(WebhookSecurityPolicy? policy = null)
    {
        _policy = policy ?? new WebhookSecurityPolicy();
    }

    /// <summary>
    /// Validates <paramref name="uri"/> and throws <see cref="UnauthorizedAccessException"/> if blocked by SSRF policy.
    /// </summary>
    public async ValueTask ValidateOrThrowAsync(Uri uri, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(uri);

        if (!uri.IsAbsoluteUri)
        {
            throw new UnauthorizedAccessException("Webhook URI must be absolute.");
        }

        if (!_policy.AllowedSchemes.Contains(uri.Scheme))
        {
            throw new UnauthorizedAccessException($"Webhook URI scheme '{uri.Scheme}' is not allowed.");
        }

        if (uri.Port <= 0)
        {
            throw new UnauthorizedAccessException("Webhook URI must have a valid port.");
        }

        string host = uri.Host.Trim('[', ']');
        string authority = host.Contains(':', StringComparison.Ordinal)
            ? $"[{host}]:{uri.Port}"
            : $"{host}:{uri.Port}";
        bool isAllowlistedLoopback = _policy.AllowedLoopbackAuthorities.Contains(authority);

        if (IPAddress.TryParse(host, out IPAddress? ip))
        {
            ValidateAddressOrThrow(ip, uri.Port, host, isAllowlistedLoopback);
            return;
        }

        if (_policy.BlockLoopback &&
            !isAllowlistedLoopback &&
            (host.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
             host.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase)))
        {
            throw new UnauthorizedAccessException($"Webhook loopback host '{host}' is blocked by SSRF policy.");
        }

        if (_policy.ResolveDns)
        {
            IPAddress[] addresses;
            try
            {
                addresses = _policy.DnsResolver is not null
                    ? await _policy.DnsResolver(host, ct).ConfigureAwait(false)
                    : await Dns.GetHostAddressesAsync(host, ct).ConfigureAwait(false);
            }
            catch (SocketException ex)
            {
                throw new HttpRequestException($"DNS resolution failed for webhook host '{host}': {ex.Message}", ex);
            }

            if (addresses.Length == 0)
            {
                throw new UnauthorizedAccessException($"DNS returned no addresses for webhook host '{host}'.");
            }

            foreach (IPAddress resolved in addresses)
            {
                ValidateAddressOrThrow(resolved, uri.Port, host, isAllowlistedLoopback);
            }
        }
    }

    /// <summary>
    /// Resolves <paramref name="host"/> at socket-connect time, validates every candidate address against
    /// <see cref="WebhookSecurityPolicy"/>, and returns the validated addresses for direct IP connection
    /// (defeating DNS-rebinding TOCTOU).
    /// </summary>
    public async ValueTask<IPAddress[]> ResolveAndValidateAddressesAsync(
        string host,
        int port,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(host);
        string normalizedHost = host.Trim('[', ']');
        string authority = normalizedHost.Contains(':', StringComparison.Ordinal)
            ? $"[{normalizedHost}]:{port}"
            : $"{normalizedHost}:{port}";
        bool isAllowlistedLoopback = _policy.AllowedLoopbackAuthorities.Contains(authority);

        if (IPAddress.TryParse(normalizedHost, out IPAddress? literalIp))
        {
            ValidateAddressOrThrow(literalIp, port, normalizedHost, isAllowlistedLoopback);
            return [literalIp];
        }

        if (_policy.BlockLoopback &&
            !isAllowlistedLoopback &&
            (normalizedHost.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
             normalizedHost.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase)))
        {
            throw new UnauthorizedAccessException($"Webhook loopback host '{normalizedHost}' is blocked by SSRF policy.");
        }

        IPAddress[] addresses;
        try
        {
            addresses = _policy.DnsResolver is not null
                ? await _policy.DnsResolver(normalizedHost, ct).ConfigureAwait(false)
                : await Dns.GetHostAddressesAsync(normalizedHost, ct).ConfigureAwait(false);
        }
        catch (SocketException ex)
        {
            throw new HttpRequestException($"DNS resolution failed for webhook host '{normalizedHost}': {ex.Message}", ex);
        }

        if (addresses.Length == 0)
        {
            throw new UnauthorizedAccessException($"DNS returned no addresses for webhook host '{normalizedHost}'.");
        }

        foreach (IPAddress resolved in addresses)
        {
            ValidateAddressOrThrow(resolved, port, normalizedHost, isAllowlistedLoopback);
        }

        return addresses;
    }

    private void ValidateAddressOrThrow(IPAddress address, int port, string host, bool isAllowlistedLoopback)
    {
        IPAddress normalized = address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address;
        string ipAuthority = normalized.AddressFamily == AddressFamily.InterNetworkV6
            ? $"[{normalized}]:{port}"
            : $"{normalized}:{port}";
        bool allowed = isAllowlistedLoopback || _policy.AllowedLoopbackAuthorities.Contains(ipAuthority);

        if (normalized.AddressFamily == AddressFamily.InterNetwork)
        {
            Span<byte> b = stackalloc byte[4];
            if (!normalized.TryWriteBytes(b, out _))
            {
                throw new UnauthorizedAccessException("Unable to inspect webhook IPv4 address.");
            }

            if (b[0] == 0 || b[0] >= 224)
            {
                throw new UnauthorizedAccessException($"Webhook IPv4 address '{normalized}' is unspecified or multicast.");
            }

            if (b[0] == 127)
            {
                if (_policy.BlockLoopback && !allowed)
                {
                    throw new UnauthorizedAccessException($"Webhook loopback address '{normalized}:{port}' is blocked by SSRF policy.");
                }

                return;
            }

            if (_policy.BlockLinkLocalAndMetadata && b[0] == 169 && b[1] == 254)
            {
                throw new UnauthorizedAccessException($"Webhook metadata/link-local address '{normalized}' is blocked by SSRF policy.");
            }

            if (_policy.BlockPrivateNetworks &&
                (b[0] == 10 ||
                 (b[0] == 172 && b[1] >= 16 && b[1] <= 31) ||
                 (b[0] == 192 && b[1] == 168) ||
                 (b[0] == 100 && b[1] >= 64 && b[1] <= 127)))
            {
                throw new UnauthorizedAccessException($"Webhook private network address '{normalized}' is blocked by SSRF policy.");
            }

            return;
        }

        if (normalized.AddressFamily == AddressFamily.InterNetworkV6)
        {
            if (normalized.Equals(IPAddress.IPv6Any) || normalized.Equals(IPAddress.IPv6None) || normalized.IsIPv6Multicast)
            {
                throw new UnauthorizedAccessException($"Webhook IPv6 address '{normalized}' is unspecified or multicast.");
            }

            if (IPAddress.IsLoopback(normalized))
            {
                if (_policy.BlockLoopback && !allowed)
                {
                    throw new UnauthorizedAccessException($"Webhook loopback IPv6 address '[{normalized}]:{port}' is blocked by SSRF policy.");
                }

                return;
            }

            if (_policy.BlockLinkLocalAndMetadata && (normalized.IsIPv6LinkLocal || normalized.IsIPv6SiteLocal))
            {
                throw new UnauthorizedAccessException($"Webhook link-local IPv6 address '{normalized}' is blocked by SSRF policy.");
            }

            Span<byte> v6 = stackalloc byte[16];
            if (_policy.BlockPrivateNetworks && normalized.TryWriteBytes(v6, out _) && (v6[0] & 0xFE) == 0xFC)
            {
                throw new UnauthorizedAccessException($"Webhook private IPv6 ULA address '{normalized}' is blocked by SSRF policy.");
            }

            return;
        }

        throw new UnauthorizedAccessException($"Unsupported webhook IP address family '{normalized.AddressFamily}'.");
    }
}
