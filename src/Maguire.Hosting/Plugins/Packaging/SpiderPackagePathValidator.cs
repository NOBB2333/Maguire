using System.IO.Compression;

namespace Maguire.Hosting.Plugins.Packaging;

internal static class SpiderPackagePathValidator
{
    private const int UnixFileTypeMask = 0xF000;
    private const int UnixSymlinkMode = 0xA000;

    private static readonly HashSet<string> WindowsReservedDeviceNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "CON", "PRN", "AUX", "NUL",
        "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
        "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    };

    private static readonly HashSet<string> ForbiddenFrameworkDlls = new(StringComparer.OrdinalIgnoreCase)
    {
        "Maguire.Abstractions.dll",
        "Maguire.Sdk.dll",
        "System.Private.CoreLib.dll",
        "System.Runtime.dll",
    };

    private static readonly HashSet<string> IgnoredNoiseFiles = new(StringComparer.OrdinalIgnoreCase)
    {
        ".DS_Store",
        "Thumbs.db",
        ".verified",
    };

    private static readonly HashSet<string> IncompleteMarkers = new(StringComparer.OrdinalIgnoreCase)
    {
        ".writing",
        ".incomplete",
        ".tmp",
    };

    public static bool IsIgnoredNoiseFile(string fileName) =>
        IgnoredNoiseFiles.Contains(fileName);

    public static bool IsIncompleteMarker(string fileName) =>
        IncompleteMarkers.Contains(fileName) ||
        fileName.EndsWith(".writing", StringComparison.OrdinalIgnoreCase) ||
        fileName.EndsWith(".incomplete", StringComparison.OrdinalIgnoreCase);

    public static bool IsForbiddenFrameworkAssembly(string normalizedRelativePath)
    {
        string fileName = Path.GetFileName(normalizedRelativePath);
        return ForbiddenFrameworkDlls.Contains(fileName);
    }

    public static bool IsUnixSymlink(ZipArchiveEntry entry)
    {
        int unixMode = (entry.ExternalAttributes >> 16) & UnixFileTypeMask;
        return unixMode == UnixSymlinkMode;
    }

    public static bool IsRootDirectoryEntry(string rawPath)
    {
        if (string.IsNullOrEmpty(rawPath))
        {
            return false;
        }

        string replaced = rawPath.Replace('\\', '/');
        return replaced.StartsWith('/') && replaced.Trim('/').Length == 0;
    }

    public static bool IsWindowsReservedName(string segment)
    {
        if (string.IsNullOrWhiteSpace(segment))
        {
            return false;
        }

        string trimmed = segment.TrimEnd(' ', '.');
        int dotIdx = trimmed.IndexOf('.');
        string baseName = (dotIdx >= 0 ? trimmed[..dotIdx] : trimmed).TrimEnd(' ');
        return WindowsReservedDeviceNames.Contains(baseName);
    }

    public static string NormalizeAndValidateRelativePath(string rawPath)
    {
        if (string.IsNullOrWhiteSpace(rawPath))
        {
            throw new SpiderPackageValidationException("Package entry path cannot be empty.");
        }

        foreach (char c in rawPath)
        {
            if (c < 0x20)
            {
                throw new SpiderPackageValidationException("Package entry path contains illegal control character.");
            }
        }

        string replaced = rawPath.Replace('\\', '/');
        if (replaced.StartsWith('/') ||
            replaced.StartsWith('~') ||
            (replaced.Length >= 2 && replaced[1] == ':') ||
            Path.IsPathRooted(replaced))
        {
            throw new SpiderPackageValidationException($"Path traversal / rooted path rejected: '{rawPath}'.");
        }

        string[] segments = replaced.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (segments.Length == 0)
        {
            throw new SpiderPackageValidationException($"Invalid package entry path '{rawPath}'.");
        }

        foreach (string seg in segments)
        {
            if (seg == "." || seg == "..")
            {
                throw new SpiderPackageValidationException($"Path traversal segment '{seg}' rejected in '{rawPath}'.");
            }

            if (seg.EndsWith(' ') || seg.EndsWith('.'))
            {
                throw new SpiderPackageValidationException($"Illegal trailing space or dot in package path segment '{seg}'.");
            }

            if (seg.IndexOf(':') >= 0)
            {
                throw new SpiderPackageValidationException($"Illegal drive/stream colon in package path segment '{seg}'.");
            }

            if (seg.IndexOfAny(['*', '?']) >= 0)
            {
                throw new SpiderPackageValidationException($"Illegal wildcard character in package path segment '{seg}'.");
            }

            if (IsWindowsReservedName(seg))
            {
                throw new SpiderPackageValidationException($"Windows reserved device name '{seg}' rejected in package path '{rawPath}'.");
            }
        }

        return string.Join('/', segments);
    }

    public static string ResolveSafeDestinationPath(string rootDirectory, string normalizedRelativePath)
    {
        string rootFull = EnsureTrailingSeparator(Path.GetFullPath(rootDirectory));
        string candidate = Path.GetFullPath(Path.Combine(rootFull, normalizedRelativePath.Replace('/', Path.DirectorySeparatorChar)));

        StringComparison comparison = OperatingSystem.IsWindows()
            ? StringComparison.OrdinalIgnoreCase
            : StringComparison.Ordinal;
        if (!candidate.StartsWith(rootFull, comparison))
        {
            throw new SpiderPackageValidationException($"Resolved path '{normalizedRelativePath}' escapes staging root.");
        }

        return candidate;
    }

    public static void EnsureNoSymlinkEscape(string rootDirectory, string path)
    {
        string rootFull = EnsureTrailingSeparator(Path.GetFullPath(rootDirectory));
        FileSystemInfo info = Directory.Exists(path) ? new DirectoryInfo(path) : new FileInfo(path);

        if ((info.Attributes & FileAttributes.ReparsePoint) != 0 || info.LinkTarget is not null)
        {
            FileSystemInfo? target = info.ResolveLinkTarget(returnFinalTarget: true);
            if (target is null)
            {
                throw new SpiderPackageValidationException($"Unresolvable symlink rejected in package: '{path}'.");
            }

            string targetFull = Path.GetFullPath(target.FullName);
            StringComparison comparison = OperatingSystem.IsWindows()
                ? StringComparison.OrdinalIgnoreCase
                : StringComparison.Ordinal;
            if (!targetFull.StartsWith(rootFull, comparison))
            {
                throw new SpiderPackageValidationException($"Symlink escaping package root rejected: '{path}' -> '{targetFull}'.");
            }
        }
    }

    public static void RejectAnySymlinkOrReparsePoint(string path)
    {
        try
        {
            FileAttributes attrs = File.GetAttributes(path);
            if ((attrs & FileAttributes.ReparsePoint) != 0)
            {
                throw new SpiderPackageValidationException($"Symlink or reparse point rejected in package: '{path}'.");
            }
        }
        catch (SpiderPackageValidationException)
        {
            throw;
        }
        catch (FileNotFoundException)
        {
            // May be a dangling symlink on Unix where stat fails but lstat / LinkTarget sees it.
        }
        catch (DirectoryNotFoundException)
        {
        }

        FileInfo fileInfo = new(path);
        if (fileInfo.LinkTarget is not null)
        {
            throw new SpiderPackageValidationException($"Symlink rejected in package: '{path}'.");
        }

        DirectoryInfo dirInfo = new(path);
        if (dirInfo.LinkTarget is not null)
        {
            throw new SpiderPackageValidationException($"Directory symlink rejected in package: '{path}'.");
        }
    }

    private static string EnsureTrailingSeparator(string path) =>
        path.EndsWith(Path.DirectorySeparatorChar) ? path : path + Path.DirectorySeparatorChar;
}
