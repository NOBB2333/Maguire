using System.Diagnostics;
using System.Text.RegularExpressions;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;

namespace Maguire.Transport.Playwright;

/// <summary>
/// Isolated <see cref="ITransport"/> adapter backed by <c>Microsoft.Playwright</c>
/// (<c>TECHNICAL-SPEC.md</c> §9.2, <c>A03</c>, <c>A04 P0</c>).
/// Enforces bounded <see cref="ResourceStageKind.Browser"/> slots, per-session/tenant isolated browser contexts,
/// route-level SSRF/origin validation, and mandatory per-physical-subrequest <see cref="IResourceGovernor.AcquireHttpPermitAsync"/> metering.
/// </summary>
public sealed partial class PlaywrightBrowserTransport : ITransport, IBrowserRuntimeMetricsSource, IAsyncDisposable
{
    private readonly IResourceGovernor _resourceGovernor;
    private readonly IPlaywrightBrowserProvider _browserProvider;
    private readonly PlaywrightTransportOptions _options;
    private readonly IBrowserSessionTracker _sessionTracker;
    private readonly bool _ownsProvider;
    private readonly SemaphoreSlim _proxyGate = new(1, 1);
    private PlaywrightEgressProxy? _egressProxy;
    private long _totalMeteredSubrequests;
    private long _totalBlockedSubrequests;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="PlaywrightBrowserTransport"/>.
    /// </summary>
    public PlaywrightBrowserTransport(
        IResourceGovernor resourceGovernor,
        PlaywrightTransportOptions? options = null,
        IPlaywrightBrowserProvider? browserProvider = null,
        IBrowserSessionTracker? sessionTracker = null)
    {
        ArgumentNullException.ThrowIfNull(resourceGovernor);
        _resourceGovernor = resourceGovernor;
        _options = options ?? new PlaywrightTransportOptions();
        _ownsProvider = browserProvider is null;
        _browserProvider = browserProvider ?? new ChromiumPlaywrightBrowserProvider(_options);
        _sessionTracker = sessionTracker ?? new BrowserSessionRegistry();
    }

    /// <summary>
    /// Gets the active isolated browser session tracker (<c>F03</c>).
    /// </summary>
    public IBrowserSessionTracker SessionTracker => _sessionTracker;

    /// <inheritdoc />
    public int BrowserProcessCount =>
        (_browserProvider as IBrowserRuntimeMetricsSource)?.BrowserProcessCount ?? 0;

    /// <inheritdoc />
    public long BrowserCrashRestartCount =>
        (_browserProvider as IBrowserRuntimeMetricsSource)?.BrowserCrashRestartCount ?? 0;

    /// <summary>
    /// Gets the total number of physical page and subresource HTTP requests metered through <see cref="IResourceGovernor"/>.
    /// </summary>
    public long TotalMeteredSubrequests => Interlocked.Read(ref _totalMeteredSubrequests);

    /// <summary>
    /// Gets the total number of subresource requests blocked by origin/SSRF policy or quota rejection.
    /// </summary>
    public long TotalBlockedSubrequests => Interlocked.Read(ref _totalBlockedSubrequests);

    /// <summary>
    /// Probes whether the Chromium browser executable is installed and available on disk without faking execution.
    /// </summary>
    public ValueTask<BrowserAvailabilityProbeResult> ProbeBrowserAvailabilityAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return _browserProvider.ProbeBrowserAvailabilityAsync(ct);
    }

    /// <summary>
    /// Lazily starts and returns the embedded pure-BCL loopback validating HTTP/CONNECT egress proxy.
    /// </summary>
    public async ValueTask<PlaywrightEgressProxy> GetOrStartEgressProxyAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (Volatile.Read(ref _egressProxy) is PlaywrightEgressProxy existing)
        {
            return existing;
        }

        await _proxyGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (Volatile.Read(ref _egressProxy) is PlaywrightEgressProxy started)
            {
                return started;
            }

            PlaywrightEgressProxy proxy = new(
                _resourceGovernor,
                _options.DnsResolver,
                PlaywrightEgressProxy.DefaultMaxConcurrentConnections,
                _options.MaxTotalBufferedBytes);
            Volatile.Write(ref _egressProxy, proxy);
            return proxy;
        }
        finally
        {
            _proxyGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<TransportResponse> SendAsync(
        PreparedRequest request,
        TransportContext context,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        ct.ThrowIfCancellationRequested();

        if (!request.ResolvedUri.IsAbsoluteUri)
        {
            throw new InvalidOperationException($"PreparedRequest URI '{request.ResolvedUri}' must be absolute.");
        }

        if (!context.Target.MatchesOrigin(request.ResolvedUri))
        {
            throw new UnauthorizedAccessException(
                $"Target URI '{request.ResolvedUri}' violates RequestTarget.AllowedOrigin '{context.Target.AllowedOrigin}'.");
        }

        (bool allowed, string? reason) = await PlaywrightEndpointSecurity.ValidateAsync(
            request.ResolvedUri,
            _options.AllowedLoopbackAuthorities,
            _options.EnforceSsrfProtection,
            ct,
            _options.DnsResolver).ConfigureAwait(false);
        if (!allowed)
        {
            throw new UnauthorizedAccessException(reason ?? $"Target URI '{request.ResolvedUri}' is blocked.");
        }

        TenantId effectiveTenant = context.TenantId ?? TenantId.Create(
            string.IsNullOrWhiteSpace(context.Target.AuthorizationScope) ? "default" : context.Target.AuthorizationScope);
        ResourceScopeKey browserScope = new(ResourceScopeKind.Tenant, effectiveTenant.Value);
        await using IResourcePermit browserSlot = await _resourceGovernor
            .AcquireStagePermitAsync(ResourceStageKind.Browser, browserScope, estimatedBytes: 0, ct)
            .ConfigureAwait(false);

        string isolationKey = $"{effectiveTenant.Value}:{context.Target.AuthorizationScope}:{context.SessionId ?? Guid.NewGuid().ToString("N")}";
        PlaywrightProxySessionLease? proxyLease = null;
        IPlaywrightBrowserSession session;
        try
        {
            if (_browserProvider.UsesEgressProxy)
            {
                PlaywrightEgressProxy proxy = await GetOrStartEgressProxyAsync(ct).ConfigureAwait(false);
                PlaywrightProxySessionPolicy proxyPolicy = new(
                    context.Target,
                    context.Worker,
                    effectiveTenant,
                    context.SolutionId ?? SolutionId.Create("default"),
                    context.SpiderId ?? SpiderId.Create("playwright"),
                    context.RunId ?? RunId.FromInt64(1),
                    _options.AllowedLoopbackAuthorities,
                    _options.EnforceSsrfProtection,
                    request.Spec.Timeout > TimeSpan.Zero ? request.Spec.Timeout : _options.OverallDeadline,
                    context.MaxResponseBytes > 0 ? context.MaxResponseBytes : _options.DefaultMaxResponseBytes,
                    TryTakePreAcquiredPrimaryPermit: context.TryTakePreAcquiredPrimaryPermit,
                    TryConsumePreAcquiredPrimaryPermit: context.TryConsumePreAcquiredPrimaryPermit,
                    OnMetered: () => Interlocked.Increment(ref _totalMeteredSubrequests));

                proxyLease = proxy.RegisterSession(
                    proxyPolicy,
                    onBlocked: _ => Interlocked.Increment(ref _totalBlockedSubrequests));
            }

            session = await _browserProvider
                .CreateIsolatedSessionAsync(isolationKey, proxyLease, ct)
                .ConfigureAwait(false);
        }
        catch
        {
            if (proxyLease is not null)
            {
                await proxyLease.DisposeAsync().ConfigureAwait(false);
            }

            _sessionTracker.RecordCreateFailure();
            throw;
        }

        long startTimestamp = Stopwatch.GetTimestamp();
        DateTimeOffset startedAtUtc = DateTimeOffset.UtcNow;

        // Register strictly AFTER CreateIsolatedSessionAsync succeeds; never expose isolationKey, cookies, or headers.
        IDisposable sessionRegistration = _sessionTracker.RegisterActiveSession(
            context.Worker,
            effectiveTenant,
            context.RunId,
            context.SpiderId,
            startedAtUtc);

        PlaywrightNavigationResult navResult;
        try
        {
            TimeSpan navTimeout = request.Spec.Timeout > TimeSpan.Zero && request.Spec.Timeout < _options.NavigationTimeout
                ? request.Spec.Timeout
                : _options.NavigationTimeout;

            bool proxyOwnsHttpMetering = proxyLease is not null;
            navResult = await session.NavigateAsync(
                request.ResolvedUri,
                request.EffectiveHeaders,
                (routeReq, routeCt) => EvaluateAndMeterRouteAsync(routeReq, context, effectiveTenant, proxyOwnsHttpMetering, routeCt),
                navTimeout,
                ct).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                await session.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception closeEx)
            {
                string sanitized = SanitizeCloseException(closeEx);
                _sessionTracker.RecordCloseFailure(sanitized);
            }
            finally
            {
                if (proxyLease is not null)
                {
                    await proxyLease.DisposeAsync().ConfigureAwait(false);
                }

                sessionRegistration.Dispose();
            }
        }

        if (!context.Target.MatchesOrigin(navResult.FinalUri))
        {
            Interlocked.Increment(ref _totalBlockedSubrequests);
            throw new UnauthorizedAccessException(
                $"Final Playwright URI '{navResult.FinalUri}' violates RequestTarget.AllowedOrigin '{context.Target.AllowedOrigin}'.");
        }

        (bool finalAllowed, string? finalReason) = await PlaywrightEndpointSecurity.ValidateAsync(
            navResult.FinalUri,
            _options.AllowedLoopbackAuthorities,
            _options.EnforceSsrfProtection,
            ct,
            _options.DnsResolver).ConfigureAwait(false);
        if (!finalAllowed)
        {
            Interlocked.Increment(ref _totalBlockedSubrequests);
            throw new UnauthorizedAccessException(finalReason ?? $"Final Playwright URI '{navResult.FinalUri}' is blocked.");
        }

        long maxBytes = context.MaxResponseBytes > 0 ? context.MaxResponseBytes : long.MaxValue;
        if (navResult.HtmlUtf8Bytes.LongLength > maxBytes)
        {
            throw new InvalidOperationException(
                $"Rendered HTML length {navResult.HtmlUtf8Bytes.LongLength} exceeds MaxResponseBytes ceiling {maxBytes}.");
        }

        TimeSpan elapsed = Stopwatch.GetElapsedTime(startTimestamp);
        TransportTimings timings = new(
            AdmissionWait: TimeSpan.Zero,
            ConnectAndHeaders: elapsed,
            BodyRead: elapsed,
            TotalElapsed: elapsed,
            StartedAtUtc: startedAtUtc,
            CompletedAtUtc: DateTimeOffset.UtcNow);

        TransportMetadata metadata = new(
            navResult.StatusCode,
            navResult.FinalUri,
            navResult.Headers,
            navResult.ContentType,
            navResult.HtmlUtf8Bytes.LongLength,
            "HTTP/1.1",
            timings);

        return new TransportResponse(metadata, ResponseBody.FromMemory(navResult.HtmlUtf8Bytes));
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        PlaywrightEgressProxy? proxy = Interlocked.Exchange(ref _egressProxy, null);
        if (proxy is not null)
        {
            await proxy.DisposeAsync().ConfigureAwait(false);
        }

        if (_ownsProvider)
        {
            await _browserProvider.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async ValueTask<PlaywrightRouteDecision> EvaluateAndMeterRouteAsync(
        PlaywrightRouteRequest routeRequest,
        TransportContext context,
        TenantId effectiveTenant,
        bool proxyOwnsHttpMetering,
        CancellationToken ct)
    {
        if (!Uri.TryCreate(routeRequest.Url, UriKind.Absolute, out Uri? subUri))
        {
            Interlocked.Increment(ref _totalBlockedSubrequests);
            return new PlaywrightRouteDecision(false, DenialReason: $"Invalid subresource URL '{routeRequest.Url}'.");
        }

        if (subUri.Scheme.Equals("file", StringComparison.OrdinalIgnoreCase))
        {
            Interlocked.Increment(ref _totalBlockedSubrequests);
            return new PlaywrightRouteDecision(false, DenialReason: "file:// scheme is strictly forbidden.");
        }

        if (subUri.Scheme.Equals("about", StringComparison.OrdinalIgnoreCase) ||
            subUri.Scheme.Equals("data", StringComparison.OrdinalIgnoreCase) ||
            subUri.Scheme.Equals("blob", StringComparison.OrdinalIgnoreCase))
        {
            if (_options.AllowDataAndBlobSubresources)
            {
                return new PlaywrightRouteDecision(true);
            }

            Interlocked.Increment(ref _totalBlockedSubrequests);
            return new PlaywrightRouteDecision(false, DenialReason: $"Non-network scheme '{subUri.Scheme}' disabled.");
        }

        if (!context.Target.MatchesOrigin(subUri))
        {
            Interlocked.Increment(ref _totalBlockedSubrequests);
            return new PlaywrightRouteDecision(
                false,
                DenialReason: $"Subresource '{subUri}' violates RequestTarget.AllowedOrigin '{context.Target.AllowedOrigin}'.");
        }

        (bool allowed, string? reason) = await PlaywrightEndpointSecurity.ValidateAsync(
            subUri,
            _options.AllowedLoopbackAuthorities,
            _options.EnforceSsrfProtection,
            ct,
            _options.DnsResolver).ConfigureAwait(false);
        if (!allowed)
        {
            Interlocked.Increment(ref _totalBlockedSubrequests);
            return new PlaywrightRouteDecision(false, DenialReason: reason);
        }

        // U3-01: Single-authoritative HTTP permit metering! When PlaywrightEgressProxy is bound to this
        // browser context, the proxy acquires/consumes the exact single HTTP permit per physical egress request
        // (eliminating nested routeInterceptor -> proxy double-metering self-deadlock under MaxConcurrency = 1).
        if (proxyOwnsHttpMetering)
        {
            return new PlaywrightRouteDecision(true);
        }

        // A04 P0: Every physical browser document & subresource request acquires its own governor HTTP permit
        // (taking true ownership of RequestExecutor's pre-acquired primary permit at most once for the initial document request).
        if (string.Equals(routeRequest.ResourceType, "document", StringComparison.OrdinalIgnoreCase))
        {
            IResourcePermit? preAcquired = context.TryTakePreAcquiredPrimaryPermit?.Invoke();
            if (preAcquired is not null)
            {
                Interlocked.Increment(ref _totalMeteredSubrequests);
                return new PlaywrightRouteDecision(true, preAcquired);
            }

            if (context.TryConsumePreAcquiredPrimaryPermit?.Invoke() == true)
            {
                Interlocked.Increment(ref _totalMeteredSubrequests);
                return new PlaywrightRouteDecision(true, PreAcquiredNonOwningPermit.Instance);
            }
        }

        HttpAdmissionRequest admission = new(
            effectiveTenant,
            context.SolutionId ?? SolutionId.Create("default"),
            context.SpiderId ?? SpiderId.Create("playwright"),
            context.RunId ?? RunId.FromInt64(1),
            context.Target,
            context.Worker,
            EstimatedResponseBytes: 4096,
            ConsumeRateToken: true);

        try
        {
            IResourcePermit permit = await _resourceGovernor.AcquireHttpPermitAsync(admission, ct).ConfigureAwait(false);
            Interlocked.Increment(ref _totalMeteredSubrequests);
            return new PlaywrightRouteDecision(true, permit);
        }
        catch (QuotaAdmissionException ex)
        {
            Interlocked.Increment(ref _totalBlockedSubrequests);
            return new PlaywrightRouteDecision(false, DenialReason: ex.Message);
        }
    }

    [GeneratedRegex(@"([a-zA-Z][a-zA-Z0-9+.\-]*://)[^/\s@:]+:[^/\s@]+@", RegexOptions.CultureInvariant)]
    private static partial Regex UriCredentialsRegex();

    [GeneratedRegex(@"((?:password|passwd|pwd|secret|token|api[-_]?key|access[-_]?key|auth|authorization|cookie|set-cookie|signature)\s*[=:]\s*)([^\s;,&""']+)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex SecretKeyValueRegex();

    private static string SanitizeCloseException(Exception ex)
    {
        string raw = $"{ex.GetType().Name}: {ex.Message}";
        string cleaned = raw.Replace('\r', ' ').Replace('\n', ' ').Trim();
        cleaned = UriCredentialsRegex().Replace(cleaned, "$1[REDACTED]@");
        cleaned = SecretKeyValueRegex().Replace(cleaned, "$1[REDACTED]");
        return cleaned.Length > 256 ? cleaned[..256] : cleaned;
    }

    private sealed class PreAcquiredNonOwningPermit : IResourcePermit
    {
        public static readonly PreAcquiredNonOwningPermit Instance = new();
        public long PermitId => 0;
        public PolicyRevision PolicyRevision => PolicyRevision.Zero;
        public ResourceStageKind Stage => ResourceStageKind.Http;
        public long ReservedBytes => 0;
        public void Dispose() { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
