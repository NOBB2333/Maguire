using System.Net;
using System.Net.Sockets;

namespace Maguire.Transport.Downloader;

/// <summary>
/// Configuration options for <see cref="MeteredMultipartDownloaderTransport"/> (<c>TECHNICAL-SPEC.md</c> §9.2, <c>A04</c>).
/// </summary>
public sealed class MeteredDownloaderOptions
{
    /// <summary>
    /// Gets the maximum concurrent chunk requests allowed per download (defaults to 4).
    /// </summary>
    public int MaxChunkConcurrency { get; init; } = 4;

    /// <summary>
    /// Gets the target number of chunks split across a Range-capable server (defaults to 4).
    /// </summary>
    public int ChunkCount { get; init; } = 4;

    /// <summary>
    /// Gets the minimum payload size in bytes required before chunk splitting activates (defaults to 64 KiB).
    /// </summary>
    public long MinimumSizeOfChunking { get; init; } = 64 * 1024;

    /// <summary>
    /// Gets the maximum internal memory buffer ceiling passed to <c>Downloader</c> (defaults to 4 MiB).
    /// </summary>
    public long MaxMemoryBufferBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>
    /// Gets the per-request HTTP timeout (defaults to 30 seconds).
    /// </summary>
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets the staging directory used to spool downloaded payloads cleanly without unbounded RAM growth.
    /// </summary>
    public string StagingDirectory { get; init; } = Path.Combine(Path.GetTempPath(), "maguire-downloader-staging");

    /// <summary>
    /// Gets explicitly authorized loopback authorities (<c>host:port</c>) permitted for synthetic local test servers.
    /// </summary>
    public IReadOnlySet<string> AllowedLoopbackAuthorities { get; init; } =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets a value indicating whether private/link-local/unspecified SSRF IP ranges are blocked (defaults to <see langword="true"/>).
    /// </summary>
    public bool EnforceSsrfProtection { get; init; } = true;

    /// <summary>
    /// Gets the maximum number of hop-by-hop HTTP redirects allowed per request (defaults to 5).
    /// </summary>
    public int MaxRedirects { get; init; } = 5;
}

internal static class DownloaderEndpointSecurity
{
    internal static async ValueTask ValidateOrThrowAsync(
        Uri uri,
        IReadOnlySet<string> allowedLoopbackAuthorities,
        bool enforceSsrf,
        CancellationToken ct)
    {
        if (!uri.IsAbsoluteUri)
        {
            throw new UnauthorizedAccessException($"Target URI '{uri}' must be absolute.");
        }

        if (!string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            throw new UnauthorizedAccessException($"URI scheme '{uri.Scheme}' is not permitted by Downloader transport.");
        }

        if (!enforceSsrf)
        {
            return;
        }

        string host = uri.Host.Trim('[', ']');
        string authority = host.Contains(':', StringComparison.Ordinal) ? $"[{host}]:{uri.Port}" : $"{host}:{uri.Port}";
        bool isAllowlisted = allowedLoopbackAuthorities.Contains(authority);

        if (IPAddress.TryParse(host, out IPAddress? literal))
        {
            ValidateIp(literal, uri.Port, host, isAllowlisted);
            return;
        }

        if (!isAllowlisted &&
            (host.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
             host.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase)))
        {
            throw new UnauthorizedAccessException($"Loopback host '{host}' is blocked by SSRF policy.");
        }

        IPAddress[] addresses = await Dns.GetHostAddressesAsync(host, ct).ConfigureAwait(false);
        if (addresses.Length == 0)
        {
            throw new UnauthorizedAccessException($"DNS resolution returned no addresses for host '{host}'.");
        }

        foreach (IPAddress address in addresses)
        {
            ValidateIp(address, uri.Port, host, isAllowlisted);
        }
    }

    internal static async ValueTask<IPAddress[]> ResolveAndValidateAddressesAsync(
        string host,
        int port,
        IReadOnlySet<string> allowedLoopbackAuthorities,
        bool enforceSsrf,
        CancellationToken ct)
    {
        string normalizedHost = host.Trim('[', ']');
        string authority = normalizedHost.Contains(':', StringComparison.Ordinal)
            ? $"[{normalizedHost}]:{port}"
            : $"{normalizedHost}:{port}";
        bool isAllowlisted = allowedLoopbackAuthorities.Contains(authority);

        if (IPAddress.TryParse(normalizedHost, out IPAddress? literal))
        {
            if (enforceSsrf)
            {
                ValidateIp(literal, port, normalizedHost, isAllowlisted);
            }

            return [literal];
        }

        if (enforceSsrf &&
            !isAllowlisted &&
            (normalizedHost.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
             normalizedHost.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase)))
        {
            throw new UnauthorizedAccessException($"Loopback host '{normalizedHost}' is blocked by SSRF policy.");
        }

        IPAddress[] addresses = await Dns.GetHostAddressesAsync(normalizedHost, ct).ConfigureAwait(false);
        if (addresses.Length == 0)
        {
            throw new UnauthorizedAccessException($"DNS resolution returned no addresses for host '{normalizedHost}'.");
        }

        if (enforceSsrf)
        {
            foreach (IPAddress address in addresses)
            {
                ValidateIp(address, port, normalizedHost, isAllowlisted);
            }
        }

        return addresses;
    }

    private static void ValidateIp(IPAddress address, int port, string host, bool isAllowlisted)
    {
        IPAddress ip = address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address;
        if (ip.AddressFamily == AddressFamily.InterNetwork)
        {
            Span<byte> bytes = stackalloc byte[4];
            if (!ip.TryWriteBytes(bytes, out _))
            {
                throw new UnauthorizedAccessException("Unable to inspect IPv4 address.");
            }

            if (bytes[0] == 0 || bytes[0] >= 224)
            {
                throw new UnauthorizedAccessException($"Unspecified or multicast IPv4 '{ip}' is blocked.");
            }

            if (bytes[0] == 127)
            {
                if (!isAllowlisted)
                {
                    throw new UnauthorizedAccessException($"Loopback address '{host}:{port}' is blocked by SSRF policy.");
                }

                return;
            }

            if (bytes[0] == 169 && bytes[1] == 254)
            {
                throw new UnauthorizedAccessException($"Metadata/link-local IPv4 '{ip}' is blocked.");
            }

            if (bytes[0] == 10 ||
                (bytes[0] == 172 && bytes[1] >= 16 && bytes[1] <= 31) ||
                (bytes[0] == 192 && bytes[1] == 168) ||
                (bytes[0] == 100 && bytes[1] >= 64 && bytes[1] <= 127))
            {
                throw new UnauthorizedAccessException($"Private IPv4 '{ip}' is blocked.");
            }

            return;
        }

        if (ip.AddressFamily == AddressFamily.InterNetworkV6)
        {
            if (IPAddress.IsLoopback(ip))
            {
                if (!isAllowlisted)
                {
                    throw new UnauthorizedAccessException($"Loopback IPv6 '[{ip}]:{port}' is blocked.");
                }

                return;
            }

            if (ip.IsIPv6LinkLocal ||
                ip.IsIPv6SiteLocal ||
                ip.IsIPv6Multicast ||
                ip.Equals(IPAddress.IPv6Any) ||
                ip.Equals(IPAddress.IPv6None))
            {
                throw new UnauthorizedAccessException($"Restricted IPv6 address '{ip}' is blocked.");
            }

            Span<byte> v6 = stackalloc byte[16];
            if (ip.TryWriteBytes(v6, out _) && (v6[0] & 0xFE) == 0xFC)
            {
                throw new UnauthorizedAccessException($"Private IPv6 ULA address '{ip}' is blocked.");
            }
        }
    }
}
