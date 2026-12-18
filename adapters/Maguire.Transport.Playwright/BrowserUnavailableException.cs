namespace Maguire.Transport.Playwright;

/// <summary>
/// Exception thrown when Playwright browser binaries are not installed locally or fail to launch
/// (<c>TECHNICAL-SPEC.md</c> §9.2, WP05).
/// </summary>
public sealed class BrowserUnavailableException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new <see cref="BrowserUnavailableException"/>.
    /// </summary>
    public BrowserUnavailableException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
