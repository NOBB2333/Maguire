using System.Buffers.Binary;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text;

namespace Maguire.Hosting.Plugins.Packaging;

/// <summary>
/// Computes identical canonical SHA-256 package content hashes for both compiled directory packages
/// and <c>.spider</c> ZIP archives (<c>05-SPIDER-PACKAGE.md</c> §1, <c>D05</c>).
/// </summary>
public static class SpiderPackageHasher
{
    /// <summary>
    /// Computes the canonical logical package SHA-256 hash (<c>sha256:&lt;hex&gt;</c>) for a directory package.
    /// </summary>
    public static string ComputeDirectoryHash(string directoryPath, SpiderPackageSecurityOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directoryPath);
        if (!Directory.Exists(directoryPath))
        {
            throw new SpiderPackageValidationException($"Package directory '{directoryPath}' does not exist.");
        }

        SpiderPackageSecurityOptions opts = options ?? new SpiderPackageSecurityOptions();
        opts.Validate();

        string rootFull = Path.GetFullPath(directoryPath);
        List<(string RelativePath, string FullPath)> entries = [];
        long totalBytes = 0;

        foreach (string dir in Directory.EnumerateDirectories(rootFull, "*", SearchOption.AllDirectories))
        {
            SpiderPackagePathValidator.EnsureNoSymlinkEscape(rootFull, dir);
        }

        foreach (string filePath in Directory.EnumerateFiles(rootFull, "*", SearchOption.AllDirectories))
        {
            SpiderPackagePathValidator.EnsureNoSymlinkEscape(rootFull, filePath);

            string fileName = Path.GetFileName(filePath);
            if (SpiderPackagePathValidator.IsIncompleteMarker(fileName))
            {
                throw new SpiderPackageValidationException(
                    $"Package directory '{directoryPath}' contains incomplete staging marker '{fileName}'.");
            }

            if (SpiderPackagePathValidator.IsIgnoredNoiseFile(fileName))
            {
                continue;
            }

            string relRaw = Path.GetRelativePath(rootFull, filePath);
            string normalized = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(relRaw);
            long len = new FileInfo(filePath).Length;
            if (len > opts.MaxEntryBytes)
            {
                throw new SpiderPackageValidationException($"Entry '{normalized}' exceeds MaxEntryBytes ({opts.MaxEntryBytes}).");
            }

            totalBytes += len;
            if (totalBytes > opts.MaxUncompressedBytes)
            {
                throw new SpiderPackageValidationException($"Package exceeds MaxUncompressedBytes ({opts.MaxUncompressedBytes}).");
            }

            entries.Add((normalized, filePath));
            if (entries.Count > opts.MaxEntryCount)
            {
                throw new SpiderPackageValidationException($"Package exceeds MaxEntryCount ({opts.MaxEntryCount}).");
            }
        }

        entries.Sort(static (a, b) => StringComparer.Ordinal.Compare(a.RelativePath, b.RelativePath));

        using IncrementalHash hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        byte[] buffer = new byte[64 * 1024];
        Span<byte> lenBytes = stackalloc byte[8];

        foreach ((string rel, string fullPath) in entries)
        {
            byte[] pathBytes = Encoding.UTF8.GetBytes(rel);
            hasher.AppendData(pathBytes);
            hasher.AppendData([0]);

            long length = new FileInfo(fullPath).Length;
            BinaryPrimitives.WriteInt64LittleEndian(lenBytes, length);
            hasher.AppendData(lenBytes);

            using FileStream fs = File.OpenRead(fullPath);
            int read;
            while ((read = fs.Read(buffer, 0, buffer.Length)) > 0)
            {
                hasher.AppendData(buffer.AsSpan(0, read));
            }
        }

        return $"sha256:{Convert.ToHexStringLower(hasher.GetHashAndReset())}";
    }

    /// <summary>
    /// Computes the canonical logical package SHA-256 hash (<c>sha256:&lt;hex&gt;</c>) for a <c>.spider</c> ZIP archive.
    /// Produces the exact same digest as <see cref="ComputeDirectoryHash"/> for identical package contents.
    /// </summary>
    public static string ComputeArchiveHash(string archivePath, SpiderPackageSecurityOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(archivePath);
        if (!File.Exists(archivePath))
        {
            throw new SpiderPackageValidationException($"Package archive '{archivePath}' does not exist.");
        }

        SpiderPackageSecurityOptions opts = options ?? new SpiderPackageSecurityOptions();
        opts.Validate();

        try
        {
            using FileStream fs = File.OpenRead(archivePath);
            using ZipArchive archive = new(fs, ZipArchiveMode.Read, leaveOpen: false);

            List<(string RelativePath, ZipArchiveEntry Entry)> entries = [];
            foreach (ZipArchiveEntry entry in archive.Entries)
            {
                if (entry.FullName.EndsWith('/') || entry.FullName.EndsWith('\\'))
                {
                    continue;
                }

                string fileName = Path.GetFileName(entry.FullName);
                if (SpiderPackagePathValidator.IsIncompleteMarker(fileName))
                {
                    throw new SpiderPackageValidationException(
                        $"Package archive '{archivePath}' contains incomplete staging marker '{fileName}'.");
                }

                if (SpiderPackagePathValidator.IsIgnoredNoiseFile(fileName))
                {
                    continue;
                }

                string normalized = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(entry.FullName);
                entries.Add((normalized, entry));

                if (entries.Count > opts.MaxEntryCount)
                {
                    throw new SpiderPackageValidationException($"Package archive exceeds MaxEntryCount ({opts.MaxEntryCount}).");
                }
            }

            entries.Sort(static (a, b) => StringComparer.Ordinal.Compare(a.RelativePath, b.RelativePath));

            using IncrementalHash hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            byte[] buffer = new byte[64 * 1024];
            Span<byte> lenBytes = stackalloc byte[8];
            long totalBytes = 0;

            foreach ((string rel, ZipArchiveEntry entry) in entries)
            {
                using Stream entryStream = entry.Open();
                using MemoryStream measured = new();
                long entryBytes = 0;
                int read;
                while ((read = entryStream.Read(buffer, 0, buffer.Length)) > 0)
                {
                    entryBytes += read;
                    totalBytes += read;

                    if (entryBytes > opts.MaxEntryBytes)
                    {
                        throw new SpiderPackageValidationException(
                            $"Archive entry '{rel}' exceeds MaxEntryBytes ({opts.MaxEntryBytes}).");
                    }

                    if (totalBytes > opts.MaxUncompressedBytes)
                    {
                        throw new SpiderPackageValidationException(
                            $"Package archive exceeds MaxUncompressedBytes ({opts.MaxUncompressedBytes}).");
                    }

                    measured.Write(buffer, 0, read);
                }

                hasher.AppendData(Encoding.UTF8.GetBytes(rel));
                hasher.AppendData([0]);
                BinaryPrimitives.WriteInt64LittleEndian(lenBytes, entryBytes);
                hasher.AppendData(lenBytes);
                hasher.AppendData(measured.GetBuffer().AsSpan(0, (int)entryBytes));
            }

            return $"sha256:{Convert.ToHexStringLower(hasher.GetHashAndReset())}";
        }
        catch (InvalidDataException ex)
        {
            throw new SpiderPackageValidationException($"Corrupt .spider ZIP archive '{archivePath}': {ex.Message}", ex);
        }
    }
}
