using System.Buffers;
using System.Security.Cryptography;
using Maguire.Abstractions.Ports;

namespace Maguire.Runtime.Incremental;

/// <summary>
/// Single-pass content digest result paired with parser schema version (<c>TECHNICAL-SPEC.md</c> §11.1 #3).
/// </summary>
/// <param name="Sha256LowerHex">Lowercase 64-character SHA-256 hex digest of raw response bytes.</param>
/// <param name="TotalBytes">Total raw byte length observed during the single streaming pass.</param>
/// <param name="ParserSchemaVersion">Parser schema version.</param>
public readonly record struct ContentDigestResult(
    string Sha256LowerHex,
    long TotalBytes,
    int ParserSchemaVersion);

/// <summary>
/// Layer 3 single-pass streaming SHA-256 content hasher avoiding redundant raw storage
/// when both byte digest and parser schema version match (<c>TECHNICAL-SPEC.md</c> §6.2.5, §11.1 #3).
/// </summary>
public static class ContentStreamHasher
{
    private const int DefaultBufferSize = 81920;

    /// <summary>
    /// Computes SHA-256 in a single streaming pass using pooled buffers.
    /// </summary>
    public static async ValueTask<ContentDigestResult> HashStreamAsync(
        Stream stream,
        int parserSchemaVersion,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(stream);

        using IncrementalHash hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        byte[] buffer = ArrayPool<byte>.Shared.Rent(DefaultBufferSize);
        long total = 0;

        try
        {
            while (true)
            {
                int read = await stream.ReadAsync(buffer.AsMemory(), ct).ConfigureAwait(false);
                if (read <= 0)
                {
                    break;
                }

                hasher.AppendData(buffer.AsSpan(0, read));
                total += read;
            }

            Span<byte> digest = stackalloc byte[32];
            hasher.GetHashAndReset(digest);
            return new ContentDigestResult(Convert.ToHexStringLower(digest), total, parserSchemaVersion);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// Computes SHA-256 directly from an in-memory span without stream allocation.
    /// </summary>
    public static ContentDigestResult HashMemory(ReadOnlySpan<byte> content, int parserSchemaVersion)
    {
        Span<byte> digest = stackalloc byte[32];
        SHA256.HashData(content, digest);
        return new ContentDigestResult(Convert.ToHexStringLower(digest), content.Length, parserSchemaVersion);
    }

    /// <summary>
    /// Determines whether raw payload storage can be safely skipped because content digest AND parser schema version match.
    /// </summary>
    public static bool ShouldSkipRawStorage(
        HttpValidatorEntry? cachedEntry,
        ContentDigestResult currentDigest) =>
        cachedEntry is not null &&
        cachedEntry.Key.ParserSchemaVersion == currentDigest.ParserSchemaVersion &&
        string.Equals(cachedEntry.ContentSha256, currentDigest.Sha256LowerHex, StringComparison.Ordinal);
}
