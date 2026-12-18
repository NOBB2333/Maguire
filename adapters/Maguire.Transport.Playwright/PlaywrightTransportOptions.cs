using System.Net;
using System.Net.Sockets;

namespace Maguire.Transport.Playwright;

/// <summary>
/// Configuration options for <see cref="PlaywrightBrowserTransport"/> (<c>TECHNICAL-SPEC.md</c> §9.2, <c>A04</c>).
/// </summary>
public sealed class PlaywrightTransportOptions
{
    /// <summary>
    /// Gets a value indicating whether Chromium runs in headless mode (defaults to <see langword="true"/>).
    /// </summary>
    public bool Headless { get; init; } = true;

    /// <summary>
    /// Gets the navigation timeout applied to <c>IPage.GotoAsync</c> (defaults to 30 seconds).
    /// </summary>
    public TimeSpan NavigationTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets an optional custom browser executable path override.
    /// </summary>
    public string? ExecutablePath { get; init; }

    /// <summary>
    /// Gets a value indicating whether non-network <c>about:</c>, <c>data:</c>, and <c>blob:</c> subresources are allowed (defaults to <see langword="true"/>).
    /// <c>file:</c> URIs are always blocked.
    /// </summary>
    public bool AllowDataAndBlobSubresources { get; init; } = true;

    /// <summary>
    /// Gets explicitly authorized loopback authorities (<c>host:port</c>) permitted for synthetic local test servers.
    /// </summary>
    public IReadOnlySet<string> AllowedLoopbackAuthorities { get; init; } =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets a value indicating whether SSRF IP range validation is enforced on every navigation and subresource request (defaults to <see langword="true"/>).
    /// </summary>
    public bool EnforceSsrfProtection { get; init; } = true;
}

internal static class PlaywrightEndpointSecurity
{
    internal static async ValueTask<(bool Allowed, string? Reason)> ValidateAsync(
        Uri uri,
        IReadOnlySet<string> allowedLoopbackAuthorities,
        bool enforceSsrf,
        CancellationToken ct)
    {
        if (!uri.IsAbsoluteUri)
        {
            return (false, $"Target URI '{uri}' must be absolute.");
        }

        if (!string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            return (false, $"URI scheme '{uri.Scheme}' is blocked by Playwright security policy.");
        }

        if (!enforceSsrf)
        {
            return (true, null);
        }

        string host = uri.Host.Trim('[', ']');
        string authority = host.Contains(':', StringComparison.Ordinal) ? $"[{host}]:{uri.Port}" : $"{host}:{uri.Port}";
        bool isAllowlisted = allowedLoopbackAuthorities.Contains(authority);

        if (IPAddress.TryParse(host, out IPAddress? literal))
        {
            return ValidateIp(literal, uri.Port, host, isAllowlisted);
        }

        if (!isAllowlisted &&
            (host.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
             host.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase)))
        {
            return (false, $"Loopback host '{host}' is blocked by SSRF policy.");
        }

        try
        {
            IPAddress[] addresses = await Dns.GetHostAddressesAsync(host, ct).ConfigureAwait(false);
            if (addresses.Length == 0)
            {
                return (false, $"DNS lookup returned no addresses for '{host}'.");
            }

            foreach (IPAddress address in addresses)
            {
                (bool ok, string? reason) = ValidateIp(address, uri.Port, host, isAllowlisted);
                if (!ok)
                {
                    return (false, reason);
                }
            }

            return (true, null);
        }
        catch (SocketException ex)
        {
            return (false, $"DNS lookup failed for '{host}': {ex.Message}");
        }
    }

    private static (bool Allowed, string? Reason) ValidateIp(IPAddress address, int port, string host, bool isAllowlisted)
    {
        IPAddress ip = address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address;
        if (ip.AddressFamily == AddressFamily.InterNetwork)
        {
            Span<byte> bytes = stackalloc byte[4];
            if (!ip.TryWriteBytes(bytes, out _))
            {
                return (false, "Unable to inspect IPv4 address.");
            }

            if (bytes[0] == 0 || bytes[0] >= 224)
            {
                return (false, $"Unspecified or multicast IPv4 '{ip}' is blocked.");
            }

            if (bytes[0] == 127)
            {
                return isAllowlisted
                    ? (true, null)
                    : (false, $"Loopback IPv4 '{host}:{port}' is blocked by SSRF policy.");
            }

            if (bytes[0] == 169 && bytes[1] == 254)
            {
                return (false, $"Metadata/link-local IPv4 '{ip}' is blocked.");
            }

            if (bytes[0] == 10 ||
                (bytes[0] == 172 && bytes[1] >= 16 && bytes[1] <= 31) ||
                (bytes[0] == 192 && bytes[1] == 168) ||
                (bytes[0] == 100 && bytes[1] >= 64 && bytes[1] <= 127))
            {
                return (false, $"Private IPv4 '{ip}' is blocked.");
            }

            return (true, null);
        }

        if (ip.AddressFamily == AddressFamily.InterNetworkV6)
        {
            if (IPAddress.IsLoopback(ip))
            {
                return isAllowlisted
                    ? (true, null)
                    : (false, $"Loopback IPv6 '[{ip}]:{port}' is blocked by SSRF policy.");
            }

            if (ip.IsIPv6LinkLocal ||
                ip.IsIPv6SiteLocal ||
                ip.IsIPv6Multicast ||
                ip.Equals(IPAddress.IPv6Any) ||
                ip.Equals(IPAddress.IPv6None))
            {
                return (false, $"Restricted IPv6 address '{ip}' is blocked.");
            }

            Span<byte> v6 = stackalloc byte[16];
            if (ip.TryWriteBytes(v6, out _) && (v6[0] & 0xFE) == 0xFC)
            {
                return (false, $"Private IPv6 ULA address '{ip}' is blocked.");
            }
        }

        return (true, null);
    }
}
