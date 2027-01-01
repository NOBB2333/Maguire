using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Microsoft.Playwright;

namespace Maguire.Transport.Playwright;

/// <summary>
/// Intercepted Playwright page or subresource network request evaluated before hitting the wire (<c>A04 P0</c>).
/// </summary>
/// <param name="Url">Requested URL string.</param>
/// <param name="Method">HTTP method.</param>
/// <param name="ResourceType">Playwright resource type (e.g. <c>document</c>, <c>script</c>, <c>image</c>, <c>xhr</c>).</param>
/// <param name="Headers">Request headers.</param>
public sealed record PlaywrightRouteRequest(
    string Url,
    string Method,
    string ResourceType,
    IReadOnlyDictionary<string, string> Headers);

/// <summary>
/// Policy and quota-metering decision returned for an intercepted Playwright route.
/// </summary>
/// <param name="Allowed"><see langword="true"/> to allow continuation; <see langword="false"/> to abort.</param>
/// <param name="Permit">Acquired <see cref="IResourcePermit"/> for physical network requests; disposed upon completion.</param>
/// <param name="DenialReason">Diagnostic denial reason when <paramref name="Allowed"/> is <see langword="false"/>.</param>
public sealed record PlaywrightRouteDecision(
    bool Allowed,
    IResourcePermit? Permit = null,
    string? DenialReason = null);

/// <summary>
/// Captured page navigation result produced by an isolated <see cref="IPlaywrightBrowserSession"/>.
/// </summary>
/// <param name="StatusCode">Primary document HTTP status code.</param>
/// <param name="FinalUri">Final document URI.</param>
/// <param name="Headers">Response headers.</param>
/// <param name="ContentType">Response content type.</param>
/// <param name="HtmlUtf8Bytes">Rendered UTF-8 HTML document bytes.</param>
public sealed record PlaywrightNavigationResult(
    int StatusCode,
    Uri FinalUri,
    IReadOnlyDictionary<string, IReadOnlyList<string>> Headers,
    string? ContentType,
    byte[] HtmlUtf8Bytes);

/// <summary>
/// Isolated per-tenant/session browser context seam (<c>TECHNICAL-SPEC.md</c> §9.2, <c>A03</c>, <c>A04</c>).
/// </summary>
public interface IPlaywrightBrowserSession : IAsyncDisposable
{
    /// <summary>
    /// Gets the isolation key (<c>tenant/authorizationScope/sessionId</c>) binding this context.
    /// </summary>
    string IsolationKey { get; }

    /// <summary>
    /// Navigates to <paramref name="targetUri"/> while intercepting every navigation and subresource request
    /// through <paramref name="routeInterceptor"/>.
    /// </summary>
    ValueTask<PlaywrightNavigationResult> NavigateAsync(
        Uri targetUri,
        IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
        Func<PlaywrightRouteRequest, CancellationToken, ValueTask<PlaywrightRouteDecision>> routeInterceptor,
        TimeSpan timeout,
        CancellationToken ct = default);
}

/// <summary>
/// Diagnostic probe result returned by <see cref="PlaywrightBrowserTransport.ProbeBrowserAvailabilityAsync"/>.
/// </summary>
/// <param name="IsAvailable"><see langword="true"/> if the Chromium executable is present on disk.</param>
/// <param name="ExecutablePath">Resolved executable path probed, if known.</param>
/// <param name="Reason">Human-readable probe status or actionable install guidance.</param>
public sealed record BrowserAvailabilityProbeResult(
    bool IsAvailable,
    string? ExecutablePath,
    string Reason);

/// <summary>
/// Factory producing isolated <see cref="IPlaywrightBrowserSession"/> instances backed by <c>Microsoft.Playwright</c>.
/// </summary>
public interface IPlaywrightBrowserProvider : IAsyncDisposable
{
    /// <summary>
    /// Gets a value indicating whether sessions created by this provider route all physical browser egress
    /// through <see cref="PlaywrightEgressProxy"/> (making the proxy the single authoritative HTTP permit meter).
    /// </summary>
    bool UsesEgressProxy => false;

    /// <summary>
    /// Creates a fresh isolated browser context with zero shared cookies, storage, or cache across tenants/sessions.
    /// </summary>
    ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(
        string isolationKey,
        CancellationToken ct = default);

    /// <summary>
    /// Creates a fresh isolated browser context optionally bound to a per-context <see cref="PlaywrightProxySessionLease"/>.
    /// </summary>
    ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(
        string isolationKey,
        PlaywrightProxySessionLease? proxyLease,
        CancellationToken ct = default) =>
        CreateIsolatedSessionAsync(isolationKey, ct);

    /// <summary>
    /// Probes whether the underlying browser executable is installed and available on disk.
    /// </summary>
    ValueTask<BrowserAvailabilityProbeResult> ProbeBrowserAvailabilityAsync(CancellationToken ct = default) =>
        ValueTask.FromResult(new BrowserAvailabilityProbeResult(true, null, "Custom IPlaywrightBrowserProvider supplied."));
}

/// <summary>
/// Default <see cref="IPlaywrightBrowserProvider"/> launching headless Chromium via <c>Microsoft.Playwright</c>
/// and throwing <see cref="BrowserUnavailableException"/> when browser binaries are absent.
/// </summary>
public sealed class ChromiumPlaywrightBrowserProvider : IPlaywrightBrowserProvider, IBrowserRuntimeMetricsSource
{
    private readonly PlaywrightTransportOptions _options;
    private readonly Func<CancellationToken, ValueTask<IBrowser>>? _browserLauncher;
    private readonly SemaphoreSlim _initGate = new(1, 1);
    private IPlaywright? _playwright;
    private IBrowser? _browser;
    private long _crashRestartCount;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="ChromiumPlaywrightBrowserProvider"/>.
    /// </summary>
    public ChromiumPlaywrightBrowserProvider(PlaywrightTransportOptions? options = null)
        : this(options, browserLauncher: null)
    {
    }

    internal ChromiumPlaywrightBrowserProvider(
        PlaywrightTransportOptions? options,
        Func<CancellationToken, ValueTask<IBrowser>>? browserLauncher)
    {
        _options = options ?? new PlaywrightTransportOptions();
        _browserLauncher = browserLauncher;
    }

    internal static IPlaywrightBrowserSession CreateSessionForTest(string isolationKey, IBrowserContext context) =>
        new ChromiumPlaywrightSession(isolationKey, context);

    /// <inheritdoc />
    public bool UsesEgressProxy => true;

    /// <inheritdoc />
    public int BrowserProcessCount => Volatile.Read(ref _browser) is { IsConnected: true } ? 1 : 0;

    /// <inheritdoc />
    public long BrowserCrashRestartCount => Interlocked.Read(ref _crashRestartCount);

    /// <summary>
    /// Builds <see cref="BrowserTypeLaunchOptions"/> for Chromium with the required <c>"per-context"</c> proxy sentinel
    /// so Windows Chromium honors per-context <see cref="BrowserNewContextOptions.Proxy"/>.
    /// </summary>
    public static BrowserTypeLaunchOptions BuildChromiumLaunchOptions(PlaywrightTransportOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        BrowserTypeLaunchOptions launchOptions = new()
        {
            Headless = options.Headless,
            ChromiumSandbox = true,
            Proxy = new Proxy { Server = "per-context" },
        };

        if (!string.IsNullOrWhiteSpace(options.ExecutablePath))
        {
            launchOptions.ExecutablePath = Path.GetFullPath(options.ExecutablePath);
        }

        return launchOptions;
    }

    /// <inheritdoc />
    public async ValueTask<BrowserAvailabilityProbeResult> ProbeBrowserAvailabilityAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);
        ct.ThrowIfCancellationRequested();

        if (!string.IsNullOrWhiteSpace(_options.ExecutablePath))
        {
            string fullPath = Path.GetFullPath(_options.ExecutablePath);
            if (File.Exists(fullPath))
            {
                return new BrowserAvailabilityProbeResult(true, fullPath, "Configured Chromium executable path exists.");
            }

            return new BrowserAvailabilityProbeResult(
                false,
                fullPath,
                $"Configured Playwright Chromium executable was not found at '{fullPath}'. Install Chromium via 'playwright install chromium' or set a valid ExecutablePath.");
        }

        await _initGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            try
            {
                _playwright ??= await Microsoft.Playwright.Playwright.CreateAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                return new BrowserAvailabilityProbeResult(
                    false,
                    null,
                    $"Failed to initialize Playwright driver: {ex.Message}. Run 'playwright install chromium'.");
            }

            string execPath = _playwright.Chromium.ExecutablePath;
            if (!string.IsNullOrWhiteSpace(execPath) && File.Exists(execPath))
            {
                return new BrowserAvailabilityProbeResult(true, execPath, "Playwright managed Chromium binary is installed.");
            }

            return new BrowserAvailabilityProbeResult(
                false,
                execPath,
                $"Playwright Chromium binary is not installed at '{execPath ?? "<unknown>"}'. Run 'playwright install chromium'.");
        }
        finally
        {
            _initGate.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(
        string isolationKey,
        CancellationToken ct = default) =>
        CreateIsolatedSessionAsync(isolationKey, proxyLease: null, ct);

    /// <inheritdoc />
    public async ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(
        string isolationKey,
        PlaywrightProxySessionLease? proxyLease,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(isolationKey);

        IBrowser browser = await EnsureBrowserAsync(ct).ConfigureAwait(false);
        BrowserNewContextOptions contextOptions = new()
        {
            IgnoreHTTPSErrors = false,
            AcceptDownloads = false,
            ServiceWorkers = ServiceWorkerPolicy.Block,
        };

        if (proxyLease is not null)
        {
            contextOptions.Proxy = new Proxy
            {
                Server = proxyLease.ProxyUri.AbsoluteUri,
                Username = proxyLease.Username,
                Password = proxyLease.Password,
            };
        }

        IBrowserContext context = await browser.NewContextAsync(contextOptions).ConfigureAwait(false);

        // Fail-closed WebSocket interception: block all WebSockets before handshake!
        await context.RouteWebSocketAsync("**/*", ws =>
        {
            _ = ws.CloseAsync();
        }).ConfigureAwait(false);

        return new ChromiumPlaywrightSession(isolationKey, context);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Volatile.Read(ref _disposed))
        {
            return;
        }

        await _initGate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            if (_browser is not null)
            {
                await _browser.DisposeAsync().ConfigureAwait(false);
                _browser = null;
            }

            _playwright?.Dispose();
            _playwright = null;
        }
        finally
        {
            _initGate.Release();
            _initGate.Dispose();
        }
    }

    private async ValueTask<IBrowser> EnsureBrowserAsync(CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);
        IBrowser? existing = Volatile.Read(ref _browser);
        if (existing is not null && existing.IsConnected)
        {
            return existing;
        }

        await _initGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_browser is not null && _browser.IsConnected)
            {
                return _browser;
            }

            if (_browser is not null)
            {
                Interlocked.Increment(ref _crashRestartCount);
                IBrowser deadBrowser = _browser;
                Volatile.Write(ref _browser, null);
                try
                {
                    await deadBrowser.DisposeAsync().ConfigureAwait(false);
                }
                catch
                {
                    // Disposing a crashed/disconnected browser instance may throw; suppress so Chromium can relaunch.
                }
            }

            try
            {
                IBrowser launched;
                if (_browserLauncher is not null)
                {
                    launched = await _browserLauncher(ct).ConfigureAwait(false);
                }
                else
                {
                    _playwright ??= await Microsoft.Playwright.Playwright.CreateAsync().ConfigureAwait(false);
                    BrowserTypeLaunchOptions launchOptions = BuildChromiumLaunchOptions(_options);
                    launched = await _playwright.Chromium.LaunchAsync(launchOptions).ConfigureAwait(false);
                }

                Volatile.Write(ref _browser, launched);
                return launched;
            }
            catch (PlaywrightException ex)
            {
                throw new BrowserUnavailableException(
                    $"Playwright Chromium browser binary is unavailable or failed to launch: {ex.Message}",
                    ex);
            }
        }
        finally
        {
            _initGate.Release();
        }
    }

    private sealed class ChromiumPlaywrightSession(string isolationKey, IBrowserContext context) : IPlaywrightBrowserSession
    {
        private readonly ConcurrentDictionary<IRequest, IResourcePermit> _inFlightPermits = new();

        public string IsolationKey { get; } = isolationKey;

        public async ValueTask<PlaywrightNavigationResult> NavigateAsync(
            Uri targetUri,
            IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
            Func<PlaywrightRouteRequest, CancellationToken, ValueTask<PlaywrightRouteDecision>> routeInterceptor,
            TimeSpan timeout,
            CancellationToken ct = default)
        {
            IPage page = await context.NewPageAsync().ConfigureAwait(false);

            void ReleaseRequestPermit(IRequest req)
            {
                if (_inFlightPermits.TryRemove(req, out IResourcePermit? permit))
                {
                    permit.Dispose();
                }
            }

            page.RequestFinished += (_, req) => ReleaseRequestPermit(req);
            page.RequestFailed += (_, req) => ReleaseRequestPermit(req);

            if (headers.Count > 0)
            {
                Dictionary<string, string> extraHeaders = new(StringComparer.OrdinalIgnoreCase);
                foreach ((string name, IReadOnlyList<string> values) in headers)
                {
                    if (values.Count > 0 && !name.Equals("Host", StringComparison.OrdinalIgnoreCase))
                    {
                        extraHeaders[name] = string.Join(", ", values);
                    }
                }

                if (extraHeaders.Count > 0)
                {
                    await page.SetExtraHTTPHeadersAsync(extraHeaders).ConfigureAwait(false);
                }
            }

            await page.RouteAsync("**/*", async route =>
            {
                string initialUrl = route.Request.Url;
                if (Uri.TryCreate(initialUrl, UriKind.Absolute, out Uri? hopUri) &&
                    (hopUri.Scheme.Equals("http", StringComparison.OrdinalIgnoreCase) ||
                     hopUri.Scheme.Equals("https", StringComparison.OrdinalIgnoreCase)))
                {
                    const int maxRedirects = 5;
                    string currentMethod = route.Request.Method;
                    Dictionary<string, string> currentHeaders = new(route.Request.Headers, StringComparer.OrdinalIgnoreCase);

                    for (int hop = 0; hop <= maxRedirects; hop++)
                    {
                        PlaywrightRouteRequest hopDto = new(
                            hopUri.AbsoluteUri,
                            currentMethod,
                            hop == 0 ? route.Request.ResourceType : "other",
                            new ReadOnlyDictionary<string, string>(new Dictionary<string, string>(currentHeaders, StringComparer.OrdinalIgnoreCase)));

                        PlaywrightRouteDecision decision;
                        try
                        {
                            decision = await routeInterceptor(hopDto, ct).ConfigureAwait(false);
                        }
                        catch
                        {
                            await route.AbortAsync("failed").ConfigureAwait(false);
                            return;
                        }

                        if (!decision.Allowed)
                        {
                            decision.Permit?.Dispose();
                            await route.AbortAsync("accessdenied").ConfigureAwait(false);
                            return;
                        }

                        IAPIResponse? apiResponse = null;
                        IResourcePermit? activePermit = decision.Permit;
                        try
                        {
                            RouteFetchOptions fetchOptions = new()
                            {
                                Url = hopUri.AbsoluteUri,
                                Method = currentMethod,
                                Headers = currentHeaders,
                                MaxRedirects = 0,
                            };

                            if (hop == 0 && route.Request.PostDataBuffer is { Length: > 0 } postData)
                            {
                                fetchOptions.PostData = postData;
                            }

                            apiResponse = await route.FetchAsync(fetchOptions).ConfigureAwait(false);
                            int status = apiResponse.Status;

                            if (status is 301 or 302 or 303 or 307 or 308 &&
                                TryGetHeaderCaseInsensitive(apiResponse.Headers, "location", out string? location) &&
                                !string.IsNullOrWhiteSpace(location))
                            {
                                await apiResponse.DisposeAsync().ConfigureAwait(false);
                                apiResponse = null;
                                if (activePermit is not null)
                                {
                                    await activePermit.DisposeAsync().ConfigureAwait(false);
                                    activePermit = null;
                                }

                                if (hop >= maxRedirects ||
                                    !Uri.TryCreate(hopUri, location.Trim(), out Uri? nextUri) ||
                                    !nextUri.IsAbsoluteUri)
                                {
                                    await route.AbortAsync("failed").ConfigureAwait(false);
                                    return;
                                }

                                bool sameOrigin =
                                    string.Equals(hopUri.Scheme, nextUri.Scheme, StringComparison.OrdinalIgnoreCase) &&
                                    string.Equals(hopUri.Host, nextUri.Host, StringComparison.OrdinalIgnoreCase) &&
                                    hopUri.Port == nextUri.Port;

                                if (!sameOrigin)
                                {
                                    currentHeaders.Remove("Authorization");
                                    currentHeaders.Remove("Proxy-Authorization");
                                    currentHeaders.Remove("Cookie");
                                    currentHeaders.Remove("Host");
                                }

                                if (status == 303 ||
                                    ((status is 301 or 302) &&
                                     !string.Equals(currentMethod, "GET", StringComparison.OrdinalIgnoreCase) &&
                                     !string.Equals(currentMethod, "HEAD", StringComparison.OrdinalIgnoreCase)))
                                {
                                    currentMethod = "GET";
                                }

                                hopUri = nextUri;
                                continue;
                            }

                            await route.FulfillAsync(new RouteFulfillOptions
                            {
                                Response = apiResponse,
                            }).ConfigureAwait(false);
                            return;
                        }
                        catch
                        {
                            await route.AbortAsync("failed").ConfigureAwait(false);
                            return;
                        }
                        finally
                        {
                            if (apiResponse is not null)
                            {
                                await apiResponse.DisposeAsync().ConfigureAwait(false);
                            }

                            if (activePermit is not null)
                            {
                                await activePermit.DisposeAsync().ConfigureAwait(false);
                                activePermit = null;
                            }
                        }
                    }

                    await route.AbortAsync("failed").ConfigureAwait(false);
                    return;
                }

                PlaywrightRouteRequest reqDto = new(
                    initialUrl,
                    route.Request.Method,
                    route.Request.ResourceType,
                    new ReadOnlyDictionary<string, string>(new Dictionary<string, string>(route.Request.Headers, StringComparer.OrdinalIgnoreCase)));

                PlaywrightRouteDecision nonHttpDecision;
                try
                {
                    nonHttpDecision = await routeInterceptor(reqDto, ct).ConfigureAwait(false);
                }
                catch
                {
                    await route.AbortAsync("failed").ConfigureAwait(false);
                    return;
                }

                if (!nonHttpDecision.Allowed)
                {
                    nonHttpDecision.Permit?.Dispose();
                    await route.AbortAsync("accessdenied").ConfigureAwait(false);
                    return;
                }

                if (nonHttpDecision.Permit is not null)
                {
                    _inFlightPermits[route.Request] = nonHttpDecision.Permit;
                }

                await route.ContinueAsync().ConfigureAwait(false);
            }).ConfigureAwait(false);

            try
            {
                IResponse? response = await page.GotoAsync(
                    targetUri.AbsoluteUri,
                    new PageGotoOptions
                    {
                        Timeout = (float)Math.Max(1000, timeout.TotalMilliseconds),
                        WaitUntil = WaitUntilState.Load,
                    }).ConfigureAwait(false);

                string html = await page.ContentAsync().ConfigureAwait(false);
                byte[] htmlBytes = System.Text.Encoding.UTF8.GetBytes(html);

                Dictionary<string, IReadOnlyList<string>> responseHeaders = new(StringComparer.OrdinalIgnoreCase);
                if (response is not null)
                {
                    foreach (KeyValuePair<string, string> h in response.Headers)
                    {
                        responseHeaders[h.Key] = [h.Value];
                    }
                }

                Uri finalUri = Uri.TryCreate(page.Url, UriKind.Absolute, out Uri? parsedFinal)
                    ? parsedFinal
                    : targetUri;

                return new PlaywrightNavigationResult(
                    response?.Status ?? 200,
                    finalUri,
                    new ReadOnlyDictionary<string, IReadOnlyList<string>>(responseHeaders),
                    responseHeaders.TryGetValue("content-type", out IReadOnlyList<string>? ctValues) && ctValues.Count > 0
                        ? ctValues[0]
                        : "text/html; charset=utf-8",
                    htmlBytes);
            }
            finally
            {
                try
                {
                    await page.CloseAsync().ConfigureAwait(false);
                }
                finally
                {
                    ReleaseAllPermits();
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            ReleaseAllPermits();
            try
            {
                await context.CloseAsync().ConfigureAwait(false);
            }
            finally
            {
                await context.DisposeAsync().ConfigureAwait(false);
            }
        }

        private static bool TryGetHeaderCaseInsensitive(
            IReadOnlyDictionary<string, string> headers,
            string key,
            out string? value)
        {
            if (headers.TryGetValue(key, out value))
            {
                return true;
            }

            foreach ((string k, string v) in headers)
            {
                if (k.Equals(key, StringComparison.OrdinalIgnoreCase))
                {
                    value = v;
                    return true;
                }
            }

            value = null;
            return false;
        }

        private void ReleaseAllPermits()
        {
            foreach (IRequest req in _inFlightPermits.Keys.ToArray())
            {
                if (_inFlightPermits.TryRemove(req, out IResourcePermit? permit))
                {
                    permit.Dispose();
                }
            }
        }
    }
}
