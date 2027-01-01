using Maguire.Abstractions.Ports;

namespace Maguire.JsSandbox.Node;

/// <summary>
/// Configuration options for <see cref="NodeJsSandbox"/> (<c>ADR-0018</c>).
/// </summary>
public sealed class NodeJsSandboxOptions
{
    /// <summary>
    /// Gets a value indicating whether the Node.js sandbox is enabled on this Host (defaults to <see langword="false"/>).
    /// </summary>
    public bool Enabled { get; init; }

    /// <summary>
    /// Gets the path or command name of the Node.js executable (requires Node.js 24 LTS+).
    /// </summary>
    public string NodeExecutable { get; init; } = "node";

    /// <summary>
    /// Gets an optional override path to <c>maguire-js-runner.mjs</c>. Defaults to <c>runner/maguire-js-runner.mjs</c> beside the assembly.
    /// </summary>
    public string? RunnerScriptPath { get; init; }

    /// <summary>
    /// Gets the maximum number of concurrent Node child processes hosted by this worker (defaults to 4).
    /// </summary>
    public int MaxProcesses { get; init; } = 4;

    /// <summary>
    /// Gets the hard upper bound on JS invocation timeout in milliseconds (defaults to 3000 ms).
    /// </summary>
    public int MaxTimeoutMs { get; init; } = 3000;

    /// <summary>
    /// Gets the hard upper bound on V8 old-space heap size in MiB (defaults to 256 MiB).
    /// </summary>
    public int MaxMemoryMb { get; init; } = 256;

    /// <summary>
    /// Gets the maximum stdin/stdout JSON frame payload size in bytes (defaults to 256 KiB).
    /// </summary>
    public int MaxFrameBytes { get; init; } = JsFrameCodec.DefaultMaxFrameBytes;

    /// <summary>
    /// Gets the maximum number of UTF-8 characters retained from child stderr for diagnostics (defaults to 2048).
    /// </summary>
    public int MaxStderrChars { get; init; } = 2048;

    /// <summary>
    /// Gets a value indicating whether Node's built-in <c>--permission</c> flag is enforced (defaults to <see langword="true"/>).
    /// Note: OS/container network isolation is still required because Node's permission model does not restrict outbound sockets.
    /// </summary>
    public bool EnablePermissionFlag { get; init; } = true;

    /// <summary>
    /// Gets the advertised capability profile identifier.
    /// </summary>
    public string ProfileId { get; init; } = JsSandboxCapabilities.NodeV1;

    /// <summary>
    /// Validates option invariants.
    /// </summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(NodeExecutable);
        ArgumentException.ThrowIfNullOrWhiteSpace(ProfileId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxProcesses);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxTimeoutMs);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxMemoryMb);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxFrameBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxStderrChars);
    }
}
