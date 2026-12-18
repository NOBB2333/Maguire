namespace Maguire.Abstractions.Lifecycle;

/// <summary>
/// Exception thrown when an illegal lifecycle state transition or fencing check fails.
/// </summary>
public sealed class InvalidStateTransitionException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new <see cref="InvalidStateTransitionException"/>.
    /// </summary>
    /// <param name="message">Descriptive transition or fencing failure message.</param>
    public InvalidStateTransitionException(string message)
        : base(message)
    {
    }
}
