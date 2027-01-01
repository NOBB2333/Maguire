using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Sdk;

/// <summary>
/// Controlled JavaScript execution helper exposed via <see cref="SpiderContext.Js"/> (<c>ADR-0018</c>).
/// Automatically binds calls to the current tenant and pinned Spider package version.
/// </summary>
public interface ISpiderJsClient
{
    /// <summary>
    /// Gets the sandbox capability profiles available on the current Host.
    /// </summary>
    IReadOnlyCollection<string> SupportedProfiles { get; }

    /// <summary>
    /// Invokes the declared exported function of <paramref name="bundleId"/> with <paramref name="input"/>
    /// and deserializes its JSON result as <typeparamref name="TResult"/>.
    /// </summary>
    ValueTask<TResult> EvaluateAsync<TResult>(
        string bundleId,
        object? input,
        CancellationToken ct = default);

    /// <summary>
    /// Invokes the declared exported function of <paramref name="bundleId"/> with a raw JSON <paramref name="input"/>
    /// and returns the cloned JSON result element.
    /// </summary>
    ValueTask<JsonElement> EvaluateJsonAsync(
        string bundleId,
        JsonElement input,
        CancellationToken ct = default);
}

/// <summary>
/// Fail-closed default <see cref="ISpiderJsClient"/> when JS execution is disabled or unavailable on the Host.
/// </summary>
public sealed class DisabledSpiderJsClient : ISpiderJsClient
{
    /// <summary>
    /// Gets the shared singleton instance.
    /// </summary>
    public static DisabledSpiderJsClient Instance { get; } = new();

    private DisabledSpiderJsClient()
    {
    }

    /// <inheritdoc />
    public IReadOnlyCollection<string> SupportedProfiles => Array.Empty<string>();

    /// <inheritdoc />
    public ValueTask<TResult> EvaluateAsync<TResult>(string bundleId, object? input, CancellationToken ct = default)
    {
        _ = bundleId;
        _ = input;
        ct.ThrowIfCancellationRequested();
        throw new JsSandboxException(
            JsSandboxErrorKind.Unavailable,
            "JavaScript sandbox is disabled or unavailable on this Host.");
    }

    /// <inheritdoc />
    public ValueTask<JsonElement> EvaluateJsonAsync(string bundleId, JsonElement input, CancellationToken ct = default)
    {
        _ = bundleId;
        _ = input;
        ct.ThrowIfCancellationRequested();
        throw new JsSandboxException(
            JsSandboxErrorKind.Unavailable,
            "JavaScript sandbox is disabled or unavailable on this Host.");
    }
}

/// <summary>
/// Bridges <see cref="ISpiderJsClient"/> calls to an <see cref="IJsSandbox"/> implementation.
/// </summary>
public sealed class SandboxBackedSpiderJsClient : ISpiderJsClient
{
    private readonly IJsSandbox _sandbox;
    private readonly TenantId _tenantId;
    private readonly SpiderVersionId _versionId;
    private readonly Guid _invocationId;
    private readonly CancellationToken _attemptCt;
    private readonly IResourceGovernor? _resourceGovernor;
    private readonly JsSandboxAdmissionRequest? _admissionTemplate;
    private readonly Func<bool>? _hasActiveStreamingHttpPermit;

    /// <summary>
    /// Initializes a new <see cref="SandboxBackedSpiderJsClient"/>.
    /// </summary>
    public SandboxBackedSpiderJsClient(
        IJsSandbox sandbox,
        TenantId tenantId,
        SpiderVersionId versionId,
        Guid invocationId,
        CancellationToken attemptCancellationToken = default,
        IResourceGovernor? resourceGovernor = null,
        SolutionId? solutionId = null,
        SpiderId? spiderId = null,
        RunId? runId = null,
        WorkerIdentity? workerIdentity = null)
        : this(sandbox, tenantId, versionId, invocationId, attemptCancellationToken, resourceGovernor, solutionId, spiderId, runId, workerIdentity, hasActiveStreamingHttpPermit: null)
    {
    }

    internal SandboxBackedSpiderJsClient(
        IJsSandbox sandbox,
        TenantId tenantId,
        SpiderVersionId versionId,
        Guid invocationId,
        CancellationToken attemptCancellationToken,
        IResourceGovernor? resourceGovernor,
        SolutionId? solutionId,
        SpiderId? spiderId,
        RunId? runId,
        WorkerIdentity? workerIdentity,
        Func<bool>? hasActiveStreamingHttpPermit)
    {
        ArgumentNullException.ThrowIfNull(sandbox);
        ArgumentNullException.ThrowIfNull(versionId);
        _sandbox = sandbox;
        _tenantId = tenantId;
        _versionId = versionId;
        _invocationId = invocationId;
        _attemptCt = attemptCancellationToken;
        _resourceGovernor = resourceGovernor;
        _hasActiveStreamingHttpPermit = hasActiveStreamingHttpPermit;
        if (resourceGovernor is not null && solutionId.HasValue && spiderId.HasValue && runId.HasValue && workerIdentity.HasValue)
        {
            _admissionTemplate = new JsSandboxAdmissionRequest(
                tenantId,
                solutionId.Value,
                spiderId.Value,
                runId.Value,
                workerIdentity.Value,
                string.Empty);
        }
    }

    /// <inheritdoc />
    public IReadOnlyCollection<string> SupportedProfiles => _sandbox.SupportedProfiles;

    /// <inheritdoc />
    public async ValueTask<TResult> EvaluateAsync<TResult>(
        string bundleId,
        object? input,
        CancellationToken ct = default)
    {
        JsonElement inputElement = input is JsonElement el
            ? el
            : JsonSerializer.SerializeToElement(
                input,
                input is null ? typeof(object) : input.GetType(),
                SpiderJsonDefaults.ForValue(input));
        JsonElement result = await EvaluateJsonAsync(bundleId, inputElement, ct).ConfigureAwait(false);
        TResult? typed = result.Deserialize<TResult>(SpiderJsonDefaults.ForType<TResult>());
        if (typed is null)
        {
            throw new JsSandboxException(
                JsSandboxErrorKind.InvalidOutput,
                $"JS bundle '{bundleId}' returned null for non-nullable target type '{typeof(TResult).Name}'.");
        }

        return typed;
    }

    /// <inheritdoc />
    public async ValueTask<JsonElement> EvaluateJsonAsync(
        string bundleId,
        JsonElement input,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bundleId);

        using CancellationTokenSource? linked = ct.CanBeCanceled && _attemptCt.CanBeCanceled && ct != _attemptCt
            ? CancellationTokenSource.CreateLinkedTokenSource(ct, _attemptCt)
            : null;
        CancellationToken effectiveCt = linked?.Token ?? (ct.CanBeCanceled ? ct : _attemptCt);
        effectiveCt.ThrowIfCancellationRequested();

        // Mirror RequestExecutor's nested-permit guard: fail closed instead of borrowing or deadlocking
        // when the Task attempt still holds an active streaming HTTP response permit (EOF or Dispose releases it).
        if (_hasActiveStreamingHttpPermit?.Invoke() == true)
        {
            throw new JsSandboxException(
                JsSandboxErrorKind.Unsupported,
                "Cannot invoke context.Js while holding an active streaming HTTP response permit in the same Task attempt; consume to EOF or dispose the response first.");
        }

        string normalizedBundleId = bundleId.Trim();
        JsBundleKey key = new(_tenantId, _versionId, normalizedBundleId);
        IResourcePermit? governorPermit = null;
        try
        {
            if (_resourceGovernor is not null && _admissionTemplate is not null)
            {
                governorPermit = await _resourceGovernor.AcquireJsSandboxPermitAsync(
                    _admissionTemplate with { BundleId = normalizedBundleId },
                    effectiveCt).ConfigureAwait(false);
            }

            IJsExecutionLease? lease = null;

            // Cooperatively wait when the local sandbox pool is temporarily saturated rather than turning
            // normal concurrency contention into a permanent task failure (ADR-0018, Codex review P0-02).
            while (lease is null)
            {
                JsRentResult rent = await _sandbox.TryRentAsync(key, effectiveCt).ConfigureAwait(false);
                if (rent.Status == JsRentStatus.Ready && rent.Lease is not null)
                {
                    lease = rent.Lease;
                    break;
                }

                if (rent.Status == JsRentStatus.Busy)
                {
                    TimeSpan delay = rent.RetryAfter is { } r && r > TimeSpan.Zero ? r : TimeSpan.FromMilliseconds(25);
                    if (delay > TimeSpan.FromMilliseconds(250))
                    {
                        delay = TimeSpan.FromMilliseconds(250);
                    }

                    await Task.Delay(delay, effectiveCt).ConfigureAwait(false);
                    continue;
                }

                JsSandboxErrorKind errorKind = rent.Status switch
                {
                    JsRentStatus.Unsupported => JsSandboxErrorKind.Unsupported,
                    _ => JsSandboxErrorKind.Unavailable,
                };
                throw new JsSandboxException(
                    errorKind,
                    $"Cannot execute JS bundle '{bundleId}': sandbox status is '{rent.Status}'.");
            }

            // Transfer permit ownership to leases supporting deferred exit-confirmed release so zombie Node processes
            // never return their cluster Spider/Run quota early (Codex sign-off P1-01).
            if (governorPermit is not null && lease is IDeferredReleaseJsLease deferredLease)
            {
                deferredLease.AttachResourcePermit(governorPermit);
                governorPermit = null;
            }

            await using IJsExecutionLease activeLease = lease;
            JsExecutionResult outcome = await activeLease.EvaluateAsync(_invocationId, input, effectiveCt).ConfigureAwait(false);
            return outcome.Value;
        }
        finally
        {
            if (governorPermit is not null)
            {
                await governorPermit.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
