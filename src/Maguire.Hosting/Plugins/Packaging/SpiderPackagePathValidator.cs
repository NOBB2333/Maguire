namespace Maguire.Hosting.Plugins.Packaging;

internal static class SpiderPackagePathValidator
{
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

    public static string NormalizeAndValidateRelativePath(string rawPath)
    {
        if (string.IsNullOrWhiteSpace(rawPath))
        {
            throw new SpiderPackageValidationException("Package entry path cannot be empty.");
        }

        if (rawPath.IndexOf('\0') >= 0)
        {
            throw new SpiderPackageValidationException("Package entry path contains illegal NUL character.");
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
        }

        return string.Join('/', segments);
    }

    public static string ResolveSafeDestinationPath(string rootDirectory, string normalizedRelativePath)
    {
        string rootFull = EnsureTrailingSeparator(Path.GetFullPath(rootDirectory));
        string candidate = Path.GetFullPath(Path.Combine(rootFull, normalizedRelativePath.Replace('/', Path.DirectorySeparatorChar)));

        if (!candidate.StartsWith(rootFull, StringComparison.Ordinal))
        {
            throw new SpiderPackageValidationException($"Resolved path '{normalizedRelativePath}' escapes staging root.");
        }

        return candidate;
    }

    public static void EnsureNoSymlinkEscape(string rootDirectory, string path)
    {
        string rootFull = EnsureTrailingSeparator(Path.GetFullPath(rootDirectory));
        FileSystemInfo info = Directory.Exists(path) ? new DirectoryInfo(path) : new FileInfo(path);

        if ((info.Attributes & FileAttributes.ReparsePoint) != 0)
        {
            FileSystemInfo? target = info.ResolveLinkTarget(returnFinalTarget: true);
            if (target is null)
            {
                throw new SpiderPackageValidationException($"Unresolvable symlink rejected in package: '{path}'.");
            }

            string targetFull = Path.GetFullPath(target.FullName);
            if (!targetFull.StartsWith(rootFull, StringComparison.Ordinal))
            {
                throw new SpiderPackageValidationException($"Symlink escaping package root rejected: '{path}' -> '{targetFull}'.");
            }
        }
    }

    private static string EnsureTrailingSeparator(string path) =>
        path.EndsWith(Path.DirectorySeparatorChar) ? path : path + Path.DirectorySeparatorChar;
}
