using System.Net;
using System.Net.Sockets;

namespace Maguire.Transport.Http;

/// <summary>
/// Security policy governing permitted URI schemes, hosts, ports, loopback exceptions,
/// and SSRF network range protections for <see cref="HttpTransport"/> (<c>TECHNICAL-SPEC.md</c> §9.1, §13.3).
/// </summary>
public sealed class EndpointSecurityPolicy
{
    /// <summary>
    /// Gets the allowed URI schemes (defaults to <c>http</c> and <c>https</c>).
    /// </summary>
    public IReadOnlySet<string> AllowedSchemes { get; init; } =
        new HashSet<string>(["http", "https"], StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets an optional whitelist of permitted TCP ports. When <see langword="null"/>, all valid non-zero ports are allowed.
    /// </summary>
    public IReadOnlySet<int>? AllowedPorts { get; init; }

    /// <summary>
    /// Gets an optional whitelist of permitted hostnames or IP literals.
    /// </summary>
    public IReadOnlySet<string>? AllowedHosts { get; init; }

    /// <summary>
    /// Gets explicitly authorized loopback authorities (<c>host:port</c>, e.g., <c>127.0.0.1:5000</c>)
    /// permitted solely for authorized local synthetic test servers.
    /// </summary>
    public IReadOnlySet<string> AllowedLoopbackAuthorities { get; init; } =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets a value indicating whether loopback addresses (<c>127.0.0.0/8</c>, <c>::1</c>, <c>localhost</c>) are blocked by default.
    /// </summary>
    public bool BlockLoopback { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether RFC1918/CGNAT/ULA private networks are blocked.
    /// </summary>
    public bool BlockPrivateNetworks { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether link-local and cloud metadata addresses (<c>169.254.0.0/16</c>, <c>fe80::/10</c>) are blocked.
    /// </summary>
    public bool BlockLinkLocalAndMetadata { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether unspecified and multicast addresses (<c>0.0.0.0/8</c>, <c>::</c>, <c>224.0.0.0/4</c>) are blocked.
    /// </summary>
    public bool BlockUnspecifiedAndMulticast { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether hostnames should be resolved via DNS prior to connection to detect SSRF aliases.
    /// </summary>
    public bool ResolveDns { get; init; } = true;
}

/// <summary>
/// Result of validating a target URI or resolved remote endpoint against <see cref="EndpointSecurityPolicy"/>.
/// </summary>
/// <param name="IsAllowed"><see langword="true"/> if the endpoint satisfies security policy; otherwise <see langword="false"/>.</param>
/// <param name="RejectionReason">Human-readable rejection reason when <paramref name="IsAllowed"/> is <see langword="false"/>.</param>
public readonly record struct EndpointValidationResult(bool IsAllowed, string? RejectionReason = null);

/// <summary>
/// Validates URI schemes, ports, hosts, and resolved IP addresses to prevent SSRF and DNS-rebinding attacks.
/// </summary>
public sealed class EndpointSecurityValidator
{
    private readonly EndpointSecurityPolicy _policy;

    /// <summary>
    /// Initializes a new <see cref="EndpointSecurityValidator"/>.
    /// </summary>
    /// <param name="policy">Security policy to enforce (defaults to strict SSRF blocking).</param>
    public EndpointSecurityValidator(EndpointSecurityPolicy? policy = null)
    {
        _policy = policy ?? new EndpointSecurityPolicy();
    }

    /// <summary>
    /// Gets the active <see cref="EndpointSecurityPolicy"/>.
    /// </summary>
    public EndpointSecurityPolicy Policy => _policy;

    /// <summary>
    /// Validates <paramref name="uri"/> asynchronously, resolving DNS when required.
    /// </summary>
    public async ValueTask<EndpointValidationResult> ValidateAsync(Uri uri, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(uri);

        if (!uri.IsAbsoluteUri)
        {
            return new EndpointValidationResult(false, "Target URI must be absolute.");
        }

        if (!_policy.AllowedSchemes.Contains(uri.Scheme))
        {
            return new EndpointValidationResult(false, $"URI scheme '{uri.Scheme}' is not permitted.");
        }

        if (uri.Port <= 0)
        {
            return new EndpointValidationResult(false, $"URI port '{uri.Port}' is invalid.");
        }

        if (_policy.AllowedPorts is not null && !_policy.AllowedPorts.Contains(uri.Port))
        {
            return new EndpointValidationResult(false, $"URI port '{uri.Port}' is not in the allowed port list.");
        }

        string normalizedHost = uri.Host.Trim('[', ']');
        string authority = FormatAuthority(normalizedHost, uri.Port);
        bool isAllowlistedLoopback = _policy.AllowedLoopbackAuthorities.Contains(authority);

        if (_policy.AllowedHosts is not null &&
            !_policy.AllowedHosts.Contains(normalizedHost) &&
            !isAllowlistedLoopback)
        {
            return new EndpointValidationResult(false, $"Host '{normalizedHost}' is not in the allowed host list.");
        }

        if (IPAddress.TryParse(normalizedHost, out IPAddress? literalAddress))
        {
            return ValidateAddress(literalAddress, uri.Port, normalizedHost);
        }

        if (_policy.BlockLoopback &&
            !isAllowlistedLoopback &&
            (normalizedHost.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
             normalizedHost.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase)))
        {
            return new EndpointValidationResult(false, $"Loopback host '{normalizedHost}' is blocked by EndpointSecurityPolicy.");
        }

        if (_policy.ResolveDns)
        {
            IPAddress[] addresses;
            try
            {
                addresses = await Dns.GetHostAddressesAsync(normalizedHost, ct).ConfigureAwait(false);
            }
            catch (SocketException ex)
            {
                return new EndpointValidationResult(false, $"DNS resolution failed for host '{normalizedHost}': {ex.Message}");
            }

            if (addresses.Length == 0)
            {
                return new EndpointValidationResult(false, $"DNS resolution returned no addresses for host '{normalizedHost}'.");
            }

            foreach (IPAddress address in addresses)
            {
                EndpointValidationResult addrResult = ValidateAddress(address, uri.Port, normalizedHost);
                if (!addrResult.IsAllowed)
                {
                    return addrResult;
                }
            }
        }

        return new EndpointValidationResult(true);
    }

    /// <summary>
    /// Validates <paramref name="uri"/> and throws <see cref="UnauthorizedAccessException"/> if blocked.
    /// </summary>
    public async ValueTask ValidateOrThrowAsync(Uri uri, CancellationToken ct = default)
    {
        EndpointValidationResult result = await ValidateAsync(uri, ct).ConfigureAwait(false);
        if (!result.IsAllowed)
        {
            throw new UnauthorizedAccessException(result.RejectionReason ?? $"Target URI '{uri}' is blocked by security policy.");
        }
    }

    /// <summary>
    /// Validates a single resolved <see cref="IPAddress"/> for <paramref name="host"/> and <paramref name="port"/>.
    /// </summary>
    public EndpointValidationResult ValidateAddress(IPAddress address, int port, string host)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentException.ThrowIfNullOrWhiteSpace(host);

        IPAddress normalized = address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address;
        string normalizedHost = host.Trim('[', ']');
        string authority = FormatAuthority(normalizedHost, port);
        string ipAuthority = FormatAuthority(normalized.ToString(), port);
        bool isAllowlistedLoopback =
            _policy.AllowedLoopbackAuthorities.Contains(authority) ||
            _policy.AllowedLoopbackAuthorities.Contains(ipAuthority);

        if (normalized.AddressFamily == AddressFamily.InterNetwork)
        {
            Span<byte> bytes = stackalloc byte[4];
            if (!normalized.TryWriteBytes(bytes, out _))
            {
                return new EndpointValidationResult(false, "Unable to inspect IPv4 address.");
            }

            if (_policy.BlockUnspecifiedAndMulticast &&
                (bytes[0] == 0 || bytes[0] >= 224))
            {
                return new EndpointValidationResult(false, $"IPv4 address '{normalized}' is unspecified, multicast, or reserved.");
            }

            if (bytes[0] == 127)
            {
                if (_policy.BlockLoopback && !isAllowlistedLoopback)
                {
                    return new EndpointValidationResult(false, $"Loopback IPv4 address '{normalized}:{port}' is blocked by EndpointSecurityPolicy.");
                }

                return new EndpointValidationResult(true);
            }

            if (_policy.BlockLinkLocalAndMetadata && bytes[0] == 169 && bytes[1] == 254)
            {
                return new EndpointValidationResult(false, $"Link-local/metadata IPv4 address '{normalized}' is blocked by EndpointSecurityPolicy.");
            }

            if (_policy.BlockPrivateNetworks &&
                (bytes[0] == 10 ||
                 (bytes[0] == 172 && bytes[1] >= 16 && bytes[1] <= 31) ||
                 (bytes[0] == 192 && bytes[1] == 168) ||
                 (bytes[0] == 100 && bytes[1] >= 64 && bytes[1] <= 127)))
            {
                return new EndpointValidationResult(false, $"Private network IPv4 address '{normalized}' is blocked by EndpointSecurityPolicy.");
            }

            return new EndpointValidationResult(true);
        }

        if (normalized.AddressFamily == AddressFamily.InterNetworkV6)
        {
            if (_policy.BlockUnspecifiedAndMulticast &&
                (normalized.Equals(IPAddress.IPv6Any) ||
                 normalized.Equals(IPAddress.IPv6None) ||
                 normalized.IsIPv6Multicast))
            {
                return new EndpointValidationResult(false, $"IPv6 address '{normalized}' is unspecified or multicast.");
            }

            if (IPAddress.IsLoopback(normalized))
            {
                if (_policy.BlockLoopback && !isAllowlistedLoopback)
                {
                    return new EndpointValidationResult(false, $"Loopback IPv6 address '[{normalized}]:{port}' is blocked by EndpointSecurityPolicy.");
                }

                return new EndpointValidationResult(true);
            }

            if (_policy.BlockLinkLocalAndMetadata &&
                (normalized.IsIPv6LinkLocal || normalized.IsIPv6SiteLocal))
            {
                return new EndpointValidationResult(false, $"Link-local IPv6 address '{normalized}' is blocked by EndpointSecurityPolicy.");
            }

            Span<byte> v6Bytes = stackalloc byte[16];
            if (_policy.BlockPrivateNetworks &&
                normalized.TryWriteBytes(v6Bytes, out _) &&
                (v6Bytes[0] & 0xFE) == 0xFC)
            {
                return new EndpointValidationResult(false, $"Private IPv6 ULA address '{normalized}' is blocked by EndpointSecurityPolicy.");
            }

            return new EndpointValidationResult(true);
        }

        return new EndpointValidationResult(false, $"Unsupported address family '{normalized.AddressFamily}'.");
    }

    internal static string FormatAuthority(string host, int port) =>
        host.Contains(':', StringComparison.Ordinal)
            ? $"[{host}]:{port}"
            : $"{host}:{port}";
}
