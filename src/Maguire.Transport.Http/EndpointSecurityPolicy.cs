using System.Globalization;
using System.Net;
using System.Net.Sockets;

namespace Maguire.Transport.Http;

/// <summary>
/// Security policy governing permitted URI schemes, hosts, ports, loopback exceptions,
/// and SSRF network range protections for <see cref="HttpTransport"/> (<c>TECHNICAL-SPEC.md</c> §9.1, §13.3).
/// </summary>
public sealed class EndpointSecurityPolicy
{
    private static readonly string[] DefaultCloudMetadataHosts =
    [
        "metadata.google.internal",
        "metadata.goog",
        "metadata",
        "instance-data",
        "instance-data.ec2.internal",
    ];

    /// <summary>
    /// Gets the default permitted TCP ports (<c>80</c> and <c>443</c>).
    /// </summary>
    public static IReadOnlySet<int> DefaultAllowedPorts { get; } = new HashSet<int>([80, 443]);

    /// <summary>
    /// Gets the allowed URI schemes (defaults to <c>http</c> and <c>https</c>).
    /// </summary>
    public IReadOnlySet<string> AllowedSchemes { get; init; } =
        new HashSet<string>(["http", "https"], StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets an optional whitelist of permitted TCP ports (defaults to <c>{ 80, 443 }</c>).
    /// Explicitly configured <see cref="AllowedLoopbackAuthorities"/> remain permitted on their authorized ports.
    /// </summary>
    public IReadOnlySet<int>? AllowedPorts { get; init; } = DefaultAllowedPorts;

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
    /// Gets an optional port allowlist used when <see cref="BlockLoopback"/> is <see langword="false"/>.
    /// </summary>
    public IReadOnlySet<int>? AllowedLoopbackPorts { get; init; }

    /// <summary>
    /// Gets a value indicating whether loopback addresses (<c>127.0.0.0/8</c>, <c>::1</c>, <c>localhost</c>) are blocked by default.
    /// </summary>
    public bool BlockLoopback { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether RFC1918/CGNAT/ULA/RFC6890/transition private networks are blocked.
    /// </summary>
    public bool BlockPrivateNetworks { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether link-local and cloud metadata addresses (<c>169.254.0.0/16</c>, <c>fe80::/10</c>) are blocked.
    /// </summary>
    public bool BlockLinkLocalAndMetadata { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether well-known cloud metadata hostnames (<c>metadata.google.internal</c>,
    /// <c>metadata.goog</c>, <c>instance-data</c>) are blocked.
    /// </summary>
    public bool BlockCloudMetadataHosts { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether unspecified and multicast addresses (<c>0.0.0.0/8</c>, <c>::</c>, <c>224.0.0.0/4</c>) are blocked.
    /// </summary>
    public bool BlockUnspecifiedAndMulticast { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether embedded <see cref="Uri.UserInfo"/> credentials (<c>user:pass@host</c>) are permitted (defaults to <see langword="false"/>).
    /// </summary>
    public bool AllowUserInfo { get; init; }

    /// <summary>
    /// Gets a value indicating whether hostnames should be resolved via DNS prior to connection to detect SSRF aliases.
    /// </summary>
    public bool ResolveDns { get; init; } = true;

    internal static IReadOnlyList<string> CloudMetadataHosts => DefaultCloudMetadataHosts;
}

/// <summary>
/// Result of validating a target URI or resolved remote endpoint against <see cref="EndpointSecurityPolicy"/>.
/// </summary>
/// <param name="IsAllowed"><see langword="true"/> if the endpoint satisfies security policy; otherwise <see langword="false"/>.</param>
/// <param name="RejectionReason">Human-readable rejection reason when <paramref name="IsAllowed"/> is <see langword="false"/>.</param>
public readonly record struct EndpointValidationResult(bool IsAllowed, string? RejectionReason = null);

/// <summary>
/// Validates URI schemes, userinfo, ports, hosts, and resolved IP addresses to prevent SSRF and DNS-rebinding attacks.
/// </summary>
public sealed class EndpointSecurityValidator
{
    private readonly EndpointSecurityPolicy _policy;
    private readonly Func<string, CancellationToken, ValueTask<IPAddress[]>>? _dnsResolver;

    /// <summary>
    /// Initializes a new <see cref="EndpointSecurityValidator"/>.
    /// </summary>
    /// <param name="policy">Security policy to enforce (defaults to strict SSRF blocking).</param>
    /// <param name="dnsResolver">Optional custom DNS resolution delegate (defaults to <see cref="Dns.GetHostAddressesAsync(string, CancellationToken)"/>).</param>
    public EndpointSecurityValidator(
        EndpointSecurityPolicy? policy = null,
        Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver = null)
    {
        _policy = policy ?? new EndpointSecurityPolicy();
        _dnsResolver = dnsResolver;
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

        string original = uri.OriginalString.TrimStart();
        if (original.StartsWith("//", StringComparison.Ordinal) ||
            original.StartsWith(@"\\", StringComparison.Ordinal) ||
            original.StartsWith(@"/\", StringComparison.Ordinal) ||
            original.StartsWith(@"\/", StringComparison.Ordinal))
        {
            return new EndpointValidationResult(false, "Protocol-relative or backslash-prefixed URI is blocked by EndpointSecurityPolicy.");
        }

        if (!uri.IsAbsoluteUri)
        {
            return new EndpointValidationResult(false, "Target URI must be absolute.");
        }

        if (!_policy.AllowedSchemes.Contains(uri.Scheme))
        {
            return new EndpointValidationResult(false, $"URI scheme '{uri.Scheme}' is not permitted.");
        }

        if (!string.IsNullOrEmpty(uri.UserInfo) && !_policy.AllowUserInfo)
        {
            return new EndpointValidationResult(false, "Embedded URI userinfo credentials are blocked by EndpointSecurityPolicy.");
        }

        if (uri.Port is <= 0 or > 65535)
        {
            return new EndpointValidationResult(false, string.Create(CultureInfo.InvariantCulture, $"URI port '{uri.Port}' is invalid."));
        }

        string normalizedHost = NormalizeHost(uri.IdnHost);
        if (string.IsNullOrEmpty(normalizedHost))
        {
            return new EndpointValidationResult(false, "URI host is missing or empty.");
        }

        string authority = FormatAuthority(normalizedHost, uri.Port);
        bool isAllowlistedLoopback = _policy.AllowedLoopbackAuthorities.Contains(authority);

        if (_policy.BlockCloudMetadataHosts && IsCloudMetadataHost(normalizedHost))
        {
            return new EndpointValidationResult(false, $"Cloud metadata host '{normalizedHost}' is blocked by EndpointSecurityPolicy.");
        }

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

        bool isLocalhost = IsLocalhostName(normalizedHost);
        if (isLocalhost)
        {
            if (_policy.BlockLoopback && !isAllowlistedLoopback)
            {
                return new EndpointValidationResult(false, $"Loopback host '{normalizedHost}' is blocked by EndpointSecurityPolicy.");
            }

            if (!IsPortAllowedForLoopback(uri.Port, isAllowlistedLoopback))
            {
                return new EndpointValidationResult(
                    false,
                    string.Create(CultureInfo.InvariantCulture, $"Loopback port '{uri.Port}' is not authorized by EndpointSecurityPolicy."));
            }
        }
        else if (!isAllowlistedLoopback && _policy.AllowedPorts is not null && !_policy.AllowedPorts.Contains(uri.Port))
        {
            return new EndpointValidationResult(
                false,
                string.Create(CultureInfo.InvariantCulture, $"URI port '{uri.Port}' is not in the allowed port list."));
        }

        if (_policy.ResolveDns)
        {
            IPAddress[] addresses;
            try
            {
                addresses = _dnsResolver is not null
                    ? await _dnsResolver(normalizedHost, ct).ConfigureAwait(false)
                    : await Dns.GetHostAddressesAsync(normalizedHost, ct).ConfigureAwait(false);
            }
            catch (SocketException ex)
            {
                return new EndpointValidationResult(false, $"DNS resolution failed for host '{normalizedHost}': {ex.Message}");
            }

            if (addresses is null || addresses.Length == 0)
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
    /// Never leaks URI userinfo credentials or query parameters in the exception message.
    /// </summary>
    public async ValueTask ValidateOrThrowAsync(Uri uri, CancellationToken ct = default)
    {
        EndpointValidationResult result = await ValidateAsync(uri, ct).ConfigureAwait(false);
        if (!result.IsAllowed)
        {
            throw new UnauthorizedAccessException(
                result.RejectionReason ?? $"Target URI '{SanitizeUriForError(uri)}' is blocked by security policy.");
        }
    }

    /// <summary>
    /// Validates a single resolved <see cref="IPAddress"/> for <paramref name="host"/> and <paramref name="port"/>.
    /// Blocks IPv4/IPv6 loopback, RFC1918, CGNAT, RFC 6890 special IPv4 ranges, cloud metadata, link-local, ULA,
    /// unspecified/multicast, NAT64 (<c>64:ff9b::/96</c>, <c>64:ff9b:1::/48</c>), 6to4 (<c>2002::/16</c>),
    /// Teredo (<c>2001::/32</c>), SIIT (<c>::ffff:0:0/96</c>, <c>::ffff:0:0:0/96</c>), and IPv4-compatible (<c>::/96</c>).
    /// </summary>
    public EndpointValidationResult ValidateAddress(IPAddress address, int port, string host)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentException.ThrowIfNullOrWhiteSpace(host);

        if (port is <= 0 or > 65535)
        {
            return new EndpointValidationResult(false, string.Create(CultureInfo.InvariantCulture, $"Target port '{port}' is invalid."));
        }

        string normalizedHost = NormalizeHost(host);
        if (_policy.BlockCloudMetadataHosts && IsCloudMetadataHost(normalizedHost))
        {
            return new EndpointValidationResult(false, $"Cloud metadata host '{normalizedHost}' is blocked by EndpointSecurityPolicy.");
        }

        string hostAuthority = FormatAuthority(normalizedHost, port);

        if (address.AddressFamily == AddressFamily.InterNetwork)
        {
            return ValidateIPv4Address(address, port, hostAuthority);
        }

        if (address.AddressFamily == AddressFamily.InterNetworkV6)
        {
            return ValidateIPv6Address(address, port, normalizedHost, hostAuthority);
        }

        return new EndpointValidationResult(false, $"Unsupported address family '{address.AddressFamily}'.");
    }

    private EndpointValidationResult ValidateIPv4Address(IPAddress ipv4, int port, string hostAuthority)
    {
        Span<byte> b = stackalloc byte[4];
        if (!ipv4.TryWriteBytes(b, out int written) || written != 4)
        {
            return new EndpointValidationResult(false, "Unable to inspect IPv4 address.");
        }

        string ipAuthority = FormatAuthority(ipv4.ToString(), port);
        bool isAllowlistedLoopback =
            _policy.AllowedLoopbackAuthorities.Contains(hostAuthority) ||
            _policy.AllowedLoopbackAuthorities.Contains(ipAuthority);

        // 0.0.0.0/8 (unspecified) & 224.0.0.0/4 (multicast) & 240.0.0.0/4 (reserved/broadcast)
        if (_policy.BlockUnspecifiedAndMulticast && (b[0] == 0 || b[0] >= 224))
        {
            return new EndpointValidationResult(false, $"IPv4 address '{ipv4}' is unspecified, multicast, or reserved.");
        }

        // 127.0.0.0/8 (loopback)
        if (b[0] == 127)
        {
            if (_policy.BlockLoopback && !isAllowlistedLoopback)
            {
                return new EndpointValidationResult(false, $"Loopback IPv4 address '{ipv4}:{port}' is blocked by EndpointSecurityPolicy.");
            }

            if (!IsPortAllowedForLoopback(port, isAllowlistedLoopback))
            {
                return new EndpointValidationResult(false, string.Create(CultureInfo.InvariantCulture, $"Loopback port '{port}' is not authorized by EndpointSecurityPolicy."));
            }

            return new EndpointValidationResult(true);
        }

        // 169.254.0.0/16 (link-local & cloud metadata 169.254.169.254)
        if (_policy.BlockLinkLocalAndMetadata && b[0] == 169 && b[1] == 254)
        {
            return new EndpointValidationResult(false, $"Link-local/metadata IPv4 address '{ipv4}' is blocked by EndpointSecurityPolicy.");
        }

        if (_policy.BlockPrivateNetworks)
        {
            // RFC1918 + RFC6598 CGNAT
            if (b[0] == 10 ||
                (b[0] == 172 && b[1] is >= 16 and <= 31) ||
                (b[0] == 192 && b[1] == 168) ||
                (b[0] == 100 && b[1] is >= 64 and <= 127))
            {
                return new EndpointValidationResult(false, $"Private network IPv4 address '{ipv4}' is blocked by EndpointSecurityPolicy.");
            }

            // RFC 6890 special-purpose IPv4 ranges:
            // 192.0.0.0/24 (IETF protocol), 192.0.2.0/24 (TEST-NET-1), 192.88.99.0/24 (6to4 relay),
            // 198.18.0.0/15 (benchmarking), 198.51.100.0/24 (TEST-NET-2), 203.0.113.0/24 (TEST-NET-3).
            if ((b[0] == 192 && b[1] == 0 && b[2] == 0) ||
                (b[0] == 192 && b[1] == 0 && b[2] == 2) ||
                (b[0] == 192 && b[1] == 88 && b[2] == 99) ||
                (b[0] == 198 && b[1] is 18 or 19) ||
                (b[0] == 198 && b[1] == 51 && b[2] == 100) ||
                (b[0] == 203 && b[1] == 0 && b[2] == 113))
            {
                return new EndpointValidationResult(false, $"RFC 6890 special-purpose IPv4 address '{ipv4}' is blocked by EndpointSecurityPolicy.");
            }
        }

        if (_policy.AllowedPorts is not null && !_policy.AllowedPorts.Contains(port))
        {
            return new EndpointValidationResult(
                false,
                string.Create(CultureInfo.InvariantCulture, $"Target port '{port}' is not in the allowed port list."));
        }

        return new EndpointValidationResult(true);
    }

    private EndpointValidationResult ValidateIPv6Address(IPAddress ipv6, int port, string normalizedHost, string hostAuthority)
    {
        Span<byte> b = stackalloc byte[16];
        if (!ipv6.TryWriteBytes(b, out int written) || written != 16)
        {
            return new EndpointValidationResult(false, "Unable to inspect IPv6 address.");
        }

        string ipAuthority = FormatAuthority(ipv6.ToString(), port);
        bool isAllowlistedLoopback =
            _policy.AllowedLoopbackAuthorities.Contains(hostAuthority) ||
            _policy.AllowedLoopbackAuthorities.Contains(ipAuthority);

        // Unspecified :: / multicast ff00::/8
        if (_policy.BlockUnspecifiedAndMulticast &&
            (IsAllZero(b) || ipv6.Equals(IPAddress.IPv6Any) || ipv6.Equals(IPAddress.IPv6None) || b[0] == 0xFF || ipv6.IsIPv6Multicast))
        {
            return new EndpointValidationResult(false, $"IPv6 address '{ipv6}' is unspecified or multicast.");
        }

        // Loopback ::1
        if (IPAddress.IsLoopback(ipv6))
        {
            if (_policy.BlockLoopback && !isAllowlistedLoopback)
            {
                return new EndpointValidationResult(false, $"Loopback IPv6 address '[{ipv6}]:{port}' is blocked by EndpointSecurityPolicy.");
            }

            if (!IsPortAllowedForLoopback(port, isAllowlistedLoopback))
            {
                return new EndpointValidationResult(false, string.Create(CultureInfo.InvariantCulture, $"Loopback port '{port}' is not authorized by EndpointSecurityPolicy."));
            }

            return new EndpointValidationResult(true);
        }

        // IPv4-mapped IPv6 (::ffff:0:0/96): block transition literal addresses (allow only explicitly allowlisted loopback mapped from non-literal hostname).
        if (ipv6.IsIPv4MappedToIPv6)
        {
            IPAddress mappedV4 = ipv6.MapToIPv4();
            bool mappedLoopbackAllowlisted =
                !normalizedHost.Contains(':', StringComparison.Ordinal) &&
                IPAddress.IsLoopback(mappedV4) &&
                (_policy.AllowedLoopbackAuthorities.Contains(hostAuthority) ||
                 _policy.AllowedLoopbackAuthorities.Contains(FormatAuthority(mappedV4.ToString(), port)));

            if (mappedLoopbackAllowlisted)
            {
                return new EndpointValidationResult(true);
            }

            if (_policy.BlockPrivateNetworks || _policy.BlockLinkLocalAndMetadata)
            {
                return new EndpointValidationResult(false, $"IPv4-mapped / SIIT IPv6 address '{ipv6}' (::ffff:0:0/96) is blocked by EndpointSecurityPolicy.");
            }

            return ValidateIPv4Address(mappedV4, port, hostAuthority);
        }

        // Deprecated IPv4-compatible IPv6 (::/96)
        if (IsAllZero(b[..12]))
        {
            return new EndpointValidationResult(false, $"IPv4-compatible IPv6 address '{ipv6}' (::/96) is blocked by EndpointSecurityPolicy.");
        }

        // IPv4-translated SIIT prefix ::ffff:0:0:0/96 (00..00 ff ff 00 00 <ipv4>)
        if (IsAllZero(b[..8]) && b[8] == 0xFF && b[9] == 0xFF && b[10] == 0x00 && b[11] == 0x00)
        {
            return new EndpointValidationResult(false, $"SIIT IPv6 address '{ipv6}' (::ffff:0:0:0/96) is blocked by EndpointSecurityPolicy.");
        }

        // Well-known NAT64 prefix 64:ff9b::/96 (RFC 6052)
        if (b[0] == 0x00 && b[1] == 0x64 && b[2] == 0xFF && b[3] == 0x9B && IsAllZero(b[4..12]))
        {
            return new EndpointValidationResult(false, $"NAT64 IPv6 address '{ipv6}' (64:ff9b::/96) is blocked by EndpointSecurityPolicy.");
        }

        // Local-use NAT64 prefix 64:ff9b:1::/48 (RFC 8215)
        if (b[0] == 0x00 && b[1] == 0x64 && b[2] == 0xFF && b[3] == 0x9B && b[4] == 0x00 && b[5] == 0x01)
        {
            return new EndpointValidationResult(false, $"Local-use NAT64 IPv6 address '{ipv6}' (64:ff9b:1::/48) is blocked by EndpointSecurityPolicy.");
        }

        // Discard-only prefix 100::/64 (RFC 6666)
        if (b[0] == 0x01 && b[1] == 0x00 && IsAllZero(b[2..8]))
        {
            return new EndpointValidationResult(false, $"Discard-only IPv6 address '{ipv6}' (100::/64) is blocked by EndpointSecurityPolicy.");
        }

        // Teredo tunneling prefix 2001::/32 (RFC 4380)
        if (b[0] == 0x20 && b[1] == 0x01 && b[2] == 0x00 && b[3] == 0x00)
        {
            return new EndpointValidationResult(false, $"Teredo IPv6 address '{ipv6}' (2001::/32) is blocked by EndpointSecurityPolicy.");
        }

        // Documentation prefix 2001:db8::/32 (RFC 3849)
        if (b[0] == 0x20 && b[1] == 0x01 && b[2] == 0x0D && b[3] == 0xB8)
        {
            return new EndpointValidationResult(false, $"Documentation IPv6 address '{ipv6}' (2001:db8::/32) is blocked by EndpointSecurityPolicy.");
        }

        // 6to4 transition prefix 2002::/16 (RFC 3056)
        if (b[0] == 0x20 && b[1] == 0x02)
        {
            return new EndpointValidationResult(false, $"6to4 IPv6 address '{ipv6}' (2002::/16) is blocked by EndpointSecurityPolicy.");
        }

        // Link-local fe80::/10 & deprecated site-local fec0::/10
        if (_policy.BlockLinkLocalAndMetadata &&
            ((b[0] == 0xFE && (b[1] & 0xC0) == 0x80) || ipv6.IsIPv6LinkLocal || ipv6.IsIPv6SiteLocal))
        {
            return new EndpointValidationResult(false, $"Link-local IPv6 address '{ipv6}' is blocked by EndpointSecurityPolicy.");
        }

        // Deprecated site-local fec0::/10 and Unique Local Address (ULA) fc00::/7
        if (_policy.BlockPrivateNetworks &&
            ((b[0] == 0xFE && (b[1] & 0xC0) == 0xC0) || (b[0] & 0xFE) == 0xFC))
        {
            return new EndpointValidationResult(false, $"Private IPv6 address '{ipv6}' is blocked by EndpointSecurityPolicy.");
        }

        if (_policy.AllowedPorts is not null && !_policy.AllowedPorts.Contains(port))
        {
            return new EndpointValidationResult(
                false,
                string.Create(CultureInfo.InvariantCulture, $"Target port '{port}' is not in the allowed port list."));
        }

        return new EndpointValidationResult(true);
    }

    private bool IsPortAllowedForLoopback(int port, bool isAllowlistedLoopback)
    {
        if (isAllowlistedLoopback)
        {
            return true;
        }

        if (_policy.AllowedLoopbackPorts is not null)
        {
            return _policy.AllowedLoopbackPorts.Contains(port);
        }

        return true;
    }

    private static bool IsCloudMetadataHost(string normalizedHost)
    {
        IReadOnlyList<string> hosts = EndpointSecurityPolicy.CloudMetadataHosts;
        for (int i = 0; i < hosts.Count; i++)
        {
            string rule = hosts[i];
            if (string.Equals(normalizedHost, rule, StringComparison.OrdinalIgnoreCase) ||
                normalizedHost.EndsWith("." + rule, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsLocalhostName(string normalizedHost) =>
        normalizedHost.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
        normalizedHost.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase);

    private static bool IsAllZero(ReadOnlySpan<byte> span)
    {
        for (int i = 0; i < span.Length; i++)
        {
            if (span[i] != 0)
            {
                return false;
            }
        }

        return true;
    }

    private static string NormalizeHost(string host)
    {
        string trimmed = host.Trim();
        if (trimmed.Length >= 2 && trimmed[0] == '[' && trimmed[^1] == ']')
        {
            trimmed = trimmed[1..^1];
        }

        return trimmed.TrimEnd('.');
    }

    internal static string FormatAuthority(string host, int port) =>
        host.Contains(':', StringComparison.Ordinal)
            ? $"[{host}]:{port}"
            : $"{host}:{port}";

    internal static string SanitizeUriForError(Uri uri)
    {
        if (!uri.IsAbsoluteUri)
        {
            string raw = uri.OriginalString;
            int cut = raw.IndexOfAny(['?', '#']);
            return cut >= 0 ? raw[..cut] : raw;
        }

        if (string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            return $"{uri.Scheme}://{uri.IdnHost}:{uri.Port}{uri.AbsolutePath}";
        }

        return $"{uri.Scheme}:<redacted>";
    }
}
