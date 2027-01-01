using System.Text.Json;
using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Canonical capability identifier required by Spider packages that invoke the Node.js sandbox adapter.
/// </summary>
public static class JsSandboxCapabilities
{
    /// <summary>
    /// Capability string advertised by Hosts with an operational Node.js v1 sandbox.
    /// </summary>
    public const string NodeV1 = "js.node.v1";
}

/// <summary>
/// Canonical runtime capability strings shared across <c>spider.json</c>, Worker capability filtering, and <c>GET /v1/capabilities</c>.
/// </summary>
public static class RuntimeCapabilityNames
{
    /// <summary>
    /// Standard HTTP transport capability (built-in).
    /// </summary>
    public const string Http = "http";

    /// <summary>
    /// Metered multipart file downloader capability (built-in).
    /// </summary>
    public const string Downloader = "downloader";

    /// <summary>
    /// Isolated Node.js 24+ JavaScript sandbox capability (<c>ADR-0018</c>).
    /// </summary>
    public const string JsNodeV1 = JsSandboxCapabilities.NodeV1;

    /// <summary>
    /// Playwright Chromium browser transport capability.
    /// </summary>
    public const string PlaywrightV1 = "transport.playwright.v1";
}

/// <summary>
/// Live telemetry snapshot of an <see cref="IJsSandbox"/> child process pool.
/// </summary>
public sealed record JsSandboxPoolStats(
    bool Enabled,
    IReadOnlyCollection<string> SupportedProfiles,
    int ActiveProcesses,
    int MaxProcesses,
    int MaxTimeoutMs,
    int MaxMemoryMb,
    bool PermissionFlag);

/// <summary>
/// Optional read-only metrics contract implemented by bounded JS sandbox adapters.
/// </summary>
public interface IJsSandboxMetricsSource
{
    /// <summary>
    /// Returns a point-in-time snapshot of JS sandbox pool usage and limits.
    /// </summary>
    JsSandboxPoolStats GetPoolStats();
}

/// <summary>
/// Snapshot describing Playwright Chromium availability on the current Host.
/// </summary>
public sealed record HostPlaywrightCapability(
    bool Available,
    string? Detail = null);

/// <summary>
/// Non-blocking single authoritative provider exposing Host runtime capabilities
/// (built-in transports, JS sandbox profiles/stats, and probed Playwright Chromium status).
/// </summary>
public interface IHostCapabilityProvider
{
    /// <summary>
    /// Returns the latest cached Playwright availability snapshot without blocking callers.
    /// </summary>
    HostPlaywrightCapability GetPlaywrightStatus();

    /// <summary>
    /// Returns a point-in-time snapshot of the Host JS sandbox pool (disabled snapshot when absent).
    /// </summary>
    JsSandboxPoolStats GetJsSandboxStatus() =>
        new(false, Array.Empty<string>(), 0, 0, 0, 0, PermissionFlag: true);

    /// <summary>
    /// Returns the canonical list of runtime capabilities currently satisfied by this Host.
    /// </summary>
    IReadOnlyCollection<string> GetRuntimeCapabilities()
    {
        List<string> caps = [RuntimeCapabilityNames.Http, RuntimeCapabilityNames.Downloader];
        JsSandboxPoolStats js = GetJsSandboxStatus();
        if (js.Enabled)
        {
            foreach (string profile in js.SupportedProfiles)
            {
                if (!string.IsNullOrWhiteSpace(profile) && !caps.Contains(profile, StringComparer.Ordinal))
                {
                    caps.Add(profile.Trim());
                }
            }
        }

        if (GetPlaywrightStatus().Available && !caps.Contains(RuntimeCapabilityNames.PlaywrightV1, StringComparer.Ordinal))
        {
            caps.Add(RuntimeCapabilityNames.PlaywrightV1);
        }

        return caps;
    }
}

/// <summary>
/// Immutable identity of a registered JS bundle bound to a tenant and pinned Spider version.
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="VersionId">Pinned Spider package version identity.</param>
/// <param name="BundleId">Logical bundle identifier declared in <c>spider.json</c>.</param>
public readonly record struct JsBundleKey(
    TenantId TenantId,
    SpiderVersionId VersionId,
    string BundleId);

/// <summary>
/// Verified on-disk metadata describing a single JS bundle inside a staged Spider package (<c>ADR-0018</c>).
/// </summary>
/// <param name="BundleId">Logical bundle identifier.</param>
/// <param name="RootDirectory">Absolute normalized directory containing the bundle files.</param>
/// <param name="EntryPath">Absolute normalized path to the entry JS file inside <paramref name="RootDirectory"/>.</param>
/// <param name="ExportName">Exported function name (sync or async) to invoke.</param>
/// <param name="Format">Module format: <c>"commonjs"</c> or <c>"esm"</c>.</param>
/// <param name="EnvProfile">Required sandbox profile (e.g., <c>"js.node.v1"</c>).</param>
/// <param name="TimeoutMs">Declared execution timeout in milliseconds (clamped by Host maximum).</param>
/// <param name="MemoryLimitMb">Declared V8 old-space heap cap in MiB (clamped by Host maximum).</param>
/// <param name="Sha256">Canonical digest computed over <paramref name="RootDirectory"/>.</param>
public sealed record JsBundleDescriptor(
    string BundleId,
    string RootDirectory,
    string EntryPath,
    string ExportName,
    string Format,
    string EnvProfile,
    int TimeoutMs,
    int MemoryLimitMb,
    string Sha256);

/// <summary>
/// Error classification emitted by <see cref="JsSandboxException"/>.
/// </summary>
public enum JsSandboxErrorKind
{
    /// <summary>
    /// JS sandbox is disabled or Node runtime is absent on this Host.
    /// </summary>
    Unavailable = 0,

    /// <summary>
    /// Requested bundle profile or format is not supported by this adapter.
    /// </summary>
    Unsupported = 1,

    /// <summary>
    /// Declared bundle is missing or failed integrity validation.
    /// </summary>
    BundleError = 2,

    /// <summary>
    /// Execution exceeded the configured timeout and the child process was killed.
    /// </summary>
    Timeout = 3,

    /// <summary>
    /// Child process exceeded memory limits or exited unexpectedly with OOM.
    /// </summary>
    MemoryLimit = 4,

    /// <summary>
    /// Child process exited unexpectedly or broke the IPC framing protocol.
    /// </summary>
    ProcessCrashed = 5,

    /// <summary>
    /// Script attempted an operation denied by the Node permission model.
    /// </summary>
    PermissionDenied = 6,

    /// <summary>
    /// Script returned invalid output or threw an unhandled JavaScript error.
    /// </summary>
    InvalidOutput = 7,

    /// <summary>
    /// Sandbox pool is currently saturated.
    /// </summary>
    Busy = 8,
}

/// <summary>
/// Typed failure raised when JS sandbox execution cannot complete safely.
/// </summary>
public sealed class JsSandboxException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new <see cref="JsSandboxException"/>.
    /// </summary>
    public JsSandboxException(JsSandboxErrorKind errorKind, string message, Exception? innerException = null)
        : base(message, innerException)
    {
        ErrorKind = errorKind;
    }

    /// <summary>
    /// Gets the classified sandbox failure reason.
    /// </summary>
    public JsSandboxErrorKind ErrorKind { get; }
}

/// <summary>
/// Status returned when attempting to rent a JS sandbox worker slot.
/// </summary>
public enum JsRentStatus
{
    /// <summary>
    /// A worker slot was reserved and <see cref="JsRentResult.Lease"/> is non-null.
    /// </summary>
    Ready = 0,

    /// <summary>
    /// All sandbox slots are currently occupied.
    /// </summary>
    Busy = 1,

    /// <summary>
    /// The bundle profile is unsupported by this sandbox adapter.
    /// </summary>
    Unsupported = 2,

    /// <summary>
    /// The sandbox is disabled or its Node runtime is unavailable.
    /// </summary>
    Unavailable = 3,
}

/// <summary>
/// Outcome of <see cref="IJsSandbox.TryRentAsync"/>.
/// </summary>
/// <param name="Status">Slot reservation outcome.</param>
/// <param name="Lease">Active execution lease when <paramref name="Status"/> is <see cref="JsRentStatus.Ready"/>.</param>
/// <param name="RetryAfter">Suggested backoff when <paramref name="Status"/> is <see cref="JsRentStatus.Busy"/>.</param>
public sealed record JsRentResult(
    JsRentStatus Status,
    IJsExecutionLease? Lease,
    TimeSpan? RetryAfter = null);

/// <summary>
/// Result returned from executing a JS bundle function inside an isolated child process.
/// </summary>
/// <param name="Value">Cloned JSON value returned by the exported JS function.</param>
/// <param name="DurationMicroseconds">Elapsed execution wall time in microseconds.</param>
/// <param name="WorkerRecycled">Whether the underlying child process was recycled after this execution.</param>
public sealed record JsExecutionResult(
    JsonElement Value,
    long DurationMicroseconds,
    bool WorkerRecycled);

/// <summary>
/// Single-use leased handle over a JS sandbox slot. Always dispose to return capacity to the pool.
/// </summary>
public interface IJsExecutionLease : IAsyncDisposable
{
    /// <summary>
    /// Executes the bundle's declared exported function with an explicit JSON input payload.
    /// Network cookies and host credentials are never injected automatically.
    /// </summary>
    ValueTask<JsExecutionResult> EvaluateAsync(
        Guid invocationId,
        JsonElement input,
        CancellationToken ct = default);
}

/// <summary>
/// Optional extension implemented by <see cref="IJsExecutionLease"/> pools that may defer slot
/// reclamation when a timed-out child process has not yet confirmed OS termination.
/// Transferred permits are disposed strictly after the process exits.
/// </summary>
public interface IDeferredReleaseJsLease : IJsExecutionLease
{
    /// <summary>
    /// Transfers ownership of <paramref name="permit"/> to this lease so it is released only after
    /// the underlying child process confirms exit.
    /// </summary>
    void AttachResourcePermit(IResourcePermit permit);
}

/// <summary>
/// Optional isolated JavaScript execution port (<c>ADR-0018</c>).
/// Backed by bounded out-of-process workers (e.g., <c>Maguire.JsSandbox.Node</c>) or <see cref="DisabledJsSandbox"/>.
/// </summary>
public interface IJsSandbox : IAsyncDisposable
{
    /// <summary>
    /// Gets the capability/env profiles supported by this Host (e.g., <c>"js.node.v1"</c>).
    /// </summary>
    IReadOnlyCollection<string> SupportedProfiles { get; }

    /// <summary>
    /// Registers verified bundle metadata for a loaded Spider package version.
    /// </summary>
    void RegisterBundles(SpiderVersionId versionId, IReadOnlyList<JsBundleDescriptor> bundles);

    /// <summary>
    /// Evicts all bundle metadata and terminates any live idle processes associated with <paramref name="versionId"/>.
    /// </summary>
    ValueTask EvictVersionAsync(SpiderVersionId versionId, CancellationToken ct = default);

    /// <summary>
    /// Attempts to non-blockingly reserve a sandbox execution slot for <paramref name="bundle"/>.
    /// </summary>
    ValueTask<JsRentResult> TryRentAsync(
        JsBundleKey bundle,
        CancellationToken ct = default);
}

/// <summary>
/// Fail-closed default <see cref="IJsSandbox"/> used when JS execution is disabled or Node.js is absent.
/// </summary>
public sealed class DisabledJsSandbox : IJsSandbox
{
    /// <summary>
    /// Gets the singleton disabled sandbox instance.
    /// </summary>
    public static DisabledJsSandbox Instance { get; } = new();

    private DisabledJsSandbox()
    {
    }

    /// <inheritdoc />
    public IReadOnlyCollection<string> SupportedProfiles => Array.Empty<string>();

    /// <inheritdoc />
    public void RegisterBundles(SpiderVersionId versionId, IReadOnlyList<JsBundleDescriptor> bundles)
    {
        _ = versionId;
        _ = bundles;
    }

    /// <inheritdoc />
    public ValueTask EvictVersionAsync(SpiderVersionId versionId, CancellationToken ct = default)
    {
        _ = versionId;
        _ = ct;
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<JsRentResult> TryRentAsync(JsBundleKey bundle, CancellationToken ct = default)
    {
        _ = bundle;
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(new JsRentResult(JsRentStatus.Unavailable, Lease: null, RetryAfter: null));
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
