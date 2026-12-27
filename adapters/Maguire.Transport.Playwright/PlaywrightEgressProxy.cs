using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Transport.Playwright;

/// <summary>
/// Per-context security, timeout, size-cap, and metering policy registered on <see cref="PlaywrightEgressProxy"/>.
/// </summary>
public sealed record PlaywrightProxySessionPolicy(
    RequestTarget Target,
    WorkerIdentity Worker,
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    RunId RunId,
    IReadOnlySet<string> AllowedLoopbackAuthorities,
    bool EnforceSsrfProtection = true,
    TimeSpan? OverallDeadline = null,
    long MaxResponseBytes = 16 * 1024 * 1024,
    IReadOnlyList<string>? AllowedOrigins = null,
    Func<IResourcePermit?>? TryTakePreAcquiredPrimaryPermit = null,
    Func<bool>? TryConsumePreAcquiredPrimaryPermit = null,
    Action? OnMetered = null)
{
    /// <summary>
    /// Gets the effective per-request deadline (defaults to 45 seconds).
    /// </summary>
    public TimeSpan EffectiveDeadline => OverallDeadline is { } d && d > TimeSpan.Zero ? d : TimeSpan.FromSeconds(45);

    /// <summary>
    /// Gets the effective maximum response byte ceiling.
    /// </summary>
    public long EffectiveMaxResponseBytes => MaxResponseBytes > 0 ? MaxResponseBytes : 16 * 1024 * 1024;
}

/// <summary>
/// Per-browser-context credentials and cleanup lease registered on <see cref="PlaywrightEgressProxy"/>.
/// </summary>
public sealed class PlaywrightProxySessionLease : IDisposable, IAsyncDisposable
{
    private readonly Action _onDispose;
    private readonly Func<Task>? _onBeginCloseAndDrain;
    private int _disposed;

    internal PlaywrightProxySessionLease(
        Uri proxyUri,
        string username,
        string password,
        Action onDispose,
        Func<Task>? onBeginCloseAndDrain = null)
    {
        ProxyUri = proxyUri;
        Username = username;
        Password = password;
        _onDispose = onDispose;
        _onBeginCloseAndDrain = onBeginCloseAndDrain;
    }

    /// <summary>Gets the loopback HTTP proxy endpoint URI (<c>http://127.0.0.1:&lt;port&gt;</c>).</summary>
    public Uri ProxyUri { get; }

    /// <summary>Gets the cryptographic per-context proxy username.</summary>
    public string Username { get; }

    /// <summary>Gets the cryptographic per-context proxy password.</summary>
    public string Password { get; }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _onDispose();
        }
    }

    /// <summary>
    /// Revokes the session lease, cancels active proxy operations, and waits briefly for in-flight
    /// handlers to release their <see cref="IResourcePermit"/> instances before returning.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        Dispose();
        if (_onBeginCloseAndDrain is null)
        {
            return;
        }

        try
        {
            await _onBeginCloseAndDrain().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
        }
    }
}

/// <summary>
/// Embedded pure-BCL loopback validating HTTP/CONNECT egress proxy (<c>127.0.0.1:0</c>) gating ALL browser network
/// egress from <see cref="PlaywrightBrowserTransport"/> (<c>TECHNICAL-SPEC.md</c> §9.2, §13.3).
/// Enforces constant-time per-context <c>Proxy-Authorization</c>, ref-counted teardown immediately aborting active
/// <c>CONNECT</c> tunnels on lease disposal, graceful drain of active client handlers before shutdown CTS disposal,
/// DNS-rebinding-safe <see cref="SocketsHttpHandler.ConnectCallback"/> IP validation on all HTTP and <c>CONNECT</c>
/// traffic, hop-by-hop redirect multi-<c>Location</c>/SSRF blocking, <c>Transfer-Encoding</c>/conflicting
/// <c>Content-Length</c> request smuggling rejection, fail-closed WebSocket upgrade blocking, per-request
/// <c>OverallDeadline</c> &amp; <c>MaxResponseBytes</c> enforcement, and exact per-physical-request
/// <see cref="IResourceGovernor"/> metering.
/// </summary>
public sealed class PlaywrightEgressProxy : IAsyncDisposable
{
    /// <summary>Default global buffered-byte ceiling across all concurrent proxy connections (64 MiB).</summary>
    public const long DefaultMaxTotalBufferedBytes = 64L * 1024 * 1024;

    private const int MaxRequestHeaderBytes = 64 * 1024;
    private const long MaxRequestBodyBytes = 8L * 1024 * 1024;
    private const int CopyBufferBytes = 32 * 1024;
    internal const int DefaultMaxConcurrentConnections = 256;

    private static readonly HashSet<string> HopByHopRequestHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        "Proxy-Authorization",
        "Proxy-Connection",
        "Connection",
        "Keep-Alive",
        "TE",
        "Trailer",
        "Transfer-Encoding",
        "Upgrade",
        "Host",
    };

    private static readonly HashSet<string> HopByHopResponseHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        "Connection",
        "Keep-Alive",
        "Proxy-Authenticate",
        "Proxy-Authorization",
        "TE",
        "Trailer",
        "Transfer-Encoding",
        "Upgrade",
    };

    private static readonly HashSet<string> ContentHeaderNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "Content-Type",
        "Content-Length",
        "Content-Encoding",
        "Content-Language",
        "Content-Disposition",
        "Content-Location",
        "Content-MD5",
        "Content-Range",
        "Expires",
        "Last-Modified",
    };

    private readonly IResourceGovernor _resourceGovernor;
    private readonly Func<string, CancellationToken, ValueTask<IPAddress[]>>? _dnsResolver;
    private readonly SemaphoreSlim _connectionGate;
    private readonly long _maxTotalBufferedBytes;
    private readonly TcpListener _listener;
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly ConcurrentDictionary<string, ProxySessionEntry> _sessions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<long, Task> _activeClientTasks = new();
    private readonly Task _acceptLoopTask;

    private long _nextClientId;
    private long _currentBufferedBytes;
    private long _blockedRequestCount;
    private long _forwardedRequestCount;
    private int _disposed;

    /// <summary>
    /// Starts a loopback validating HTTP/CONNECT egress proxy bound to <c>127.0.0.1:0</c>.
    /// </summary>
    public PlaywrightEgressProxy(
        IResourceGovernor resourceGovernor,
        Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver = null)
        : this(resourceGovernor, dnsResolver, DefaultMaxConcurrentConnections, DefaultMaxTotalBufferedBytes)
    {
    }

    /// <summary>
    /// Starts a loopback validating HTTP/CONNECT egress proxy bound to <c>127.0.0.1:0</c> with a bounded
    /// concurrent TCP connection ceiling.
    /// </summary>
    public PlaywrightEgressProxy(
        IResourceGovernor resourceGovernor,
        Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver,
        int maxConcurrentConnections)
        : this(resourceGovernor, dnsResolver, maxConcurrentConnections, DefaultMaxTotalBufferedBytes)
    {
    }

    /// <summary>
    /// Starts a loopback validating HTTP/CONNECT egress proxy bound to <c>127.0.0.1:0</c> with bounded
    /// concurrent TCP connections and a global buffered-byte budget across all connections.
    /// </summary>
    public PlaywrightEgressProxy(
        IResourceGovernor resourceGovernor,
        Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver,
        int maxConcurrentConnections,
        long maxTotalBufferedBytes)
    {
        ArgumentNullException.ThrowIfNull(resourceGovernor);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxConcurrentConnections);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxTotalBufferedBytes);
        _resourceGovernor = resourceGovernor;
        _dnsResolver = dnsResolver;
        _connectionGate = new SemaphoreSlim(maxConcurrentConnections, maxConcurrentConnections);
        _maxTotalBufferedBytes = maxTotalBufferedBytes;

        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        IPEndPoint ep = (IPEndPoint)_listener.LocalEndpoint;
        ProxyUri = new Uri(string.Create(CultureInfo.InvariantCulture, $"http://127.0.0.1:{ep.Port}"), UriKind.Absolute);
        _acceptLoopTask = Task.Run(() => AcceptLoopAsync(_shutdownCts.Token));
    }

    /// <summary>Gets the bound loopback proxy URI (<c>http://127.0.0.1:&lt;port&gt;</c>).</summary>
    public Uri ProxyUri { get; }

    /// <summary>Gets the configured global buffered-byte budget across all concurrent proxy connections.</summary>
    public long MaxTotalBufferedBytes => _maxTotalBufferedBytes;

    /// <summary>Gets the current number of buffered bytes reserved across all active proxy connections.</summary>
    public long CurrentBufferedBytes => Volatile.Read(ref _currentBufferedBytes);

    /// <summary>Gets the cumulative count of requests, redirects, WebSockets, or CONNECT tunnels blocked by policy.</summary>
    public long BlockedRequestCount => Volatile.Read(ref _blockedRequestCount);

    /// <summary>Gets the cumulative count of physical outbound HTTP requests and CONNECT tunnels forwarded.</summary>
    public long ForwardedRequestCount => Volatile.Read(ref _forwardedRequestCount);

    /// <summary>
    /// Registers an isolated per-context session with fresh cryptographic credentials bound to <paramref name="policy"/>.
    /// </summary>
    public PlaywrightProxySessionLease RegisterSession(
        PlaywrightProxySessionPolicy policy,
        Action<string>? onBlocked = null)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(policy);

        string username = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(16));
        string password = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(24));
        ProxySessionEntry entry = new(
            username,
            Encoding.UTF8.GetBytes(password),
            policy,
            onBlocked,
            CreateOutboundInvoker(policy, _dnsResolver));

        _sessions[username] = entry;
        return new PlaywrightProxySessionLease(
            ProxyUri,
            username,
            password,
            () =>
            {
                _sessions.TryRemove(username, out _);
                // Immediately cancel active CONNECT tunnels / HTTP ops and defer invoker disposal until in-flight == 0!
                entry.BeginClose();
            },
            () =>
            {
                _sessions.TryRemove(username, out _);
                entry.BeginClose();
                return entry.DrainAsync();
            });
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            await _shutdownCts.CancelAsync().ConfigureAwait(false);
        }
        catch
        {
        }

        foreach (KeyValuePair<string, ProxySessionEntry> kvp in _sessions)
        {
            if (_sessions.TryRemove(kvp.Key, out ProxySessionEntry? entry))
            {
                entry.BeginClose();
            }
        }

        try
        {
            _listener.Stop();
        }
        catch
        {
        }

        try
        {
            await _acceptLoopTask.ConfigureAwait(false);
        }
        catch
        {
        }

        // Drain ALL active client handlers BEFORE disposing _shutdownCts and _connectionGate!
        Task[] remainingClients = _activeClientTasks.Values.ToArray();
        if (remainingClients.Length > 0)
        {
            try
            {
                await Task.WhenAll(remainingClients).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            }
            catch
            {
            }
        }

        _connectionGate.Dispose();
        _shutdownCts.Dispose();
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await _connectionGate.WaitAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ObjectDisposedException)
            {
                break;
            }

            TcpClient client;
            try
            {
                client = await _listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                ReleaseConnectionSlot();
                break;
            }
            catch (SocketException)
            {
                ReleaseConnectionSlot();
                break;
            }
            catch (ObjectDisposedException)
            {
                ReleaseConnectionSlot();
                break;
            }
            catch
            {
                ReleaseConnectionSlot();
                throw;
            }

            long clientId = Interlocked.Increment(ref _nextClientId);
            TaskCompletionSource registered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            Task handlerTask = Task.Run(async () =>
            {
                try
                {
                    await registered.Task.ConfigureAwait(false);
                    await HandleClientTrackedAsync(client, clientId, ct).ConfigureAwait(false);
                }
                finally
                {
                    ReleaseConnectionSlot();
                }
            }, CancellationToken.None);
            _activeClientTasks[clientId] = handlerTask;
            registered.TrySetResult();
        }
    }

    private void ReleaseConnectionSlot()
    {
        try
        {
            _connectionGate.Release();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private async Task HandleClientTrackedAsync(TcpClient client, long clientId, CancellationToken ct)
    {
        try
        {
            await HandleClientAsync(client, ct).ConfigureAwait(false);
        }
        finally
        {
            _activeClientTasks.TryRemove(clientId, out _);
        }
    }

    private async Task HandleClientAsync(TcpClient client, CancellationToken ct)
    {
        using (client)
        {
            client.NoDelay = true;
            using NetworkStream clientStream = client.GetStream();

            ProxySessionEntry? enteredSession = null;
            try
            {
                using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                readCts.CancelAfter(TimeSpan.FromSeconds(30));

                ParsedProxyRequest? parsed = await ReadHttpRequestHeadAsync(clientStream, readCts.Token).ConfigureAwait(false);
                if (parsed is null)
                {
                    return;
                }

                // 1. Authenticate Proxy-Authorization: Basic <user:pass> in constant time AND acquire session ref-count!
                if (!TryAuthenticateAndEnterSession(parsed.Headers, out enteredSession))
                {
                    await WriteSimpleResponseAsync(
                        clientStream,
                        407,
                        "Proxy Authentication Required",
                        extraHeaders: [("Proxy-Authenticate", "Basic realm=\"maguire\"")],
                        ct).ConfigureAwait(false);
                    return;
                }

                // 2. Link proxy shutdown token + per-session cancel token + per-request OverallDeadline across ALL I/O!
                using CancellationTokenSource opCts = CancellationTokenSource.CreateLinkedTokenSource(ct, enteredSession.CancellationToken);
                opCts.CancelAfter(enteredSession.Policy.EffectiveDeadline);

                // 3. Dispatch CONNECT vs standard HTTP proxy forwarding.
                if (string.Equals(parsed.Method, "CONNECT", StringComparison.OrdinalIgnoreCase))
                {
                    await HandleConnectTunnelAsync(clientStream, parsed, enteredSession, opCts.Token).ConfigureAwait(false);
                }
                else
                {
                    await HandleHttpForwardAsync(client, clientStream, parsed, enteredSession, opCts.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (IOException)
            {
            }
            catch (SocketException)
            {
            }
            catch
            {
                try
                {
                    await WriteSimpleResponseAsync(clientStream, 502, "Bad Gateway", extraHeaders: null, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch
                {
                }
            }
            finally
            {
                enteredSession?.Exit();
            }
        }
    }

    private async Task HandleConnectTunnelAsync(
        NetworkStream clientStream,
        ParsedProxyRequest request,
        ProxySessionEntry session,
        CancellationToken ct)
    {
        if (!TryParseHostPort(request.Target, out string host, out int port))
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Maguire-Ssrf-Blocked", "1")], ct)
                .ConfigureAwait(false);
            return;
        }

        if (!IsConnectOriginAllowed(host, port, session.Policy))
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Maguire-Ssrf-Blocked", "origin")], ct)
                .ConfigureAwait(false);
            return;
        }

        // Validate hostname, port, and ALL DNS-resolved IPs BEFORE opening outbound socket!
        (bool allowed, _, IPAddress[] addresses) = await PlaywrightEndpointSecurity.ResolveAndValidateAddressesAsync(
            host,
            port,
            session.Policy.AllowedLoopbackAuthorities,
            session.Policy.EnforceSsrfProtection,
            ct,
            _dnsResolver).ConfigureAwait(false);

        if (!allowed || addresses.Length == 0)
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Maguire-Ssrf-Blocked", "dns")], ct)
                .ConfigureAwait(false);
            return;
        }

        // Meter every CONNECT tunnel via IResourceGovernor (single-authoritative egress metering).
        IResourcePermit permit;
        try
        {
            permit = await AcquireProxyPermitAsync(session.Policy, ct).ConfigureAwait(false);
        }
        catch (QuotaAdmissionException)
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 429, "Too Many Requests", extraHeaders: null, ct)
                .ConfigureAwait(false);
            return;
        }

        await using (permit)
        {
            Socket? upstreamSocket;
            try
            {
                upstreamSocket = await ConnectValidatedSocketAsync(addresses, port, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch
            {
                await WriteSimpleResponseAsync(clientStream, 502, "Bad Gateway", extraHeaders: null, CancellationToken.None)
                    .ConfigureAwait(false);
                return;
            }

            long tunnelBufferBytes = CopyBufferBytes * 2L;
            if (!TryReserveBufferedBytes(tunnelBufferBytes))
            {
                RecordBlocked(session, request.Target);
                await WriteSimpleResponseAsync(
                    clientStream,
                    503,
                    "Service Unavailable",
                    [("X-Maguire-BufferBudget-Exceeded", "1")],
                    ct).ConfigureAwait(false);
                return;
            }

            try
            {
                Interlocked.Increment(ref _forwardedRequestCount);
                using (upstreamSocket)
                using (NetworkStream upstreamStream = new(upstreamSocket, ownsSocket: false))
                {
                    byte[] established = "HTTP/1.1 200 Connection Established\r\n\r\n"u8.ToArray();
                    await clientStream.WriteAsync(established, ct).ConfigureAwait(false);
                    await clientStream.FlushAsync(ct).ConfigureAwait(false);

                    if (request.BufferedBodyPrefix.Length > 0)
                    {
                        await upstreamStream.WriteAsync(request.BufferedBodyPrefix, ct).ConfigureAwait(false);
                    }

                    using CancellationTokenSource tunnelCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    using CancellationTokenRegistration abortSocketReg = tunnelCts.Token.Register(() =>
                    {
                        // Force immediate unblock of pending socket I/O when session lease disposes or deadline expires!
                        try
                        {
                            upstreamSocket.Dispose();
                        }
                        catch
                        {
                        }
                    });

                    Task c2u = CopyUntilEofAsync(clientStream, upstreamStream, tunnelCts.Token);
                    Task u2c = CopyUntilEofAsync(upstreamStream, clientStream, tunnelCts.Token);
                    await Task.WhenAny(c2u, u2c).ConfigureAwait(false);
                    await tunnelCts.CancelAsync().ConfigureAwait(false);
                    try
                    {
                        await Task.WhenAll(c2u, u2c).ConfigureAwait(false);
                    }
                    catch
                    {
                    }
                }
            }
            finally
            {
                ReleaseBufferedBytes(tunnelBufferBytes);
            }
        }
    }

    private async Task HandleHttpForwardAsync(
        TcpClient client,
        NetworkStream clientStream,
        ParsedProxyRequest request,
        ProxySessionEntry session,
        CancellationToken ct)
    {
        // Reject Transfer-Encoding (chunked request smuggling) with 501 Not Implemented!
        if (HasHeader(request.Headers, "Transfer-Encoding"))
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 501, "Not Implemented", extraHeaders: null, ct)
                .ConfigureAwait(false);
            return;
        }

        // Validate Content-Length strictly (reject multiple / conflicting / malformed Content-Length with 400 Bad Request)!
        if (!TryParseSingleContentLength(request.Headers, out long contentLength))
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 400, "Bad Request", extraHeaders: null, ct)
                .ConfigureAwait(false);
            return;
        }

        // Fail-closed WebSocket upgrade rejection!
        if (IsWebSocketUpgradeRequest(request.Headers))
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Maguire-Ssrf-Blocked", "websocket")], ct)
                .ConfigureAwait(false);
            return;
        }

        if (!Uri.TryCreate(request.Target, UriKind.Absolute, out Uri? targetUri) ||
            (!string.Equals(targetUri.Scheme, "http", StringComparison.OrdinalIgnoreCase) &&
             !string.Equals(targetUri.Scheme, "https", StringComparison.OrdinalIgnoreCase)))
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Maguire-Ssrf-Blocked", "1")], ct)
                .ConfigureAwait(false);
            return;
        }

        if (!await IsTargetUriAllowedAsync(targetUri, session.Policy, ct).ConfigureAwait(false))
        {
            RecordBlocked(session, targetUri.AbsoluteUri);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Maguire-Ssrf-Blocked", "1")], ct)
                .ConfigureAwait(false);
            return;
        }

        byte[]? requestBody = null;
        long reservedRequestBytes = 0;
        if (contentLength > 0)
        {
            if (contentLength > MaxRequestBodyBytes || contentLength > _maxTotalBufferedBytes)
            {
                RecordBlocked(session, targetUri.AbsoluteUri);
                await WriteSimpleResponseAsync(
                    clientStream,
                    413,
                    "Payload Too Large",
                    [("X-Maguire-BufferBudget-Exceeded", "1")],
                    ct).ConfigureAwait(false);
                return;
            }

            if (!TryReserveBufferedBytes(contentLength))
            {
                RecordBlocked(session, targetUri.AbsoluteUri);
                await WriteSimpleResponseAsync(
                    clientStream,
                    503,
                    "Service Unavailable",
                    [("X-Maguire-BufferBudget-Exceeded", "1")],
                    ct).ConfigureAwait(false);
                return;
            }

            reservedRequestBytes = contentLength;
        }

        IResourcePermit ownedPermit;
        HttpResponseMessage upstreamResponse;
        try
        {
            if (contentLength > 0)
            {
                requestBody = new byte[contentLength];
                int copied = Math.Min(request.BufferedBodyPrefix.Length, (int)contentLength);
                if (copied > 0)
                {
                    Buffer.BlockCopy(request.BufferedBodyPrefix, 0, requestBody, 0, copied);
                }

                while (copied < requestBody.Length)
                {
                    int read = await clientStream.ReadAsync(requestBody.AsMemory(copied, requestBody.Length - copied), ct)
                        .ConfigureAwait(false);
                    if (read == 0)
                    {
                        return;
                    }

                    copied += read;
                }
            }

            // Meter EVERY physical HTTP request / subresource via IResourceGovernor (single-authoritative egress metering)!
            try
            {
                ownedPermit = await AcquireProxyPermitAsync(session.Policy, ct).ConfigureAwait(false);
            }
            catch (QuotaAdmissionException)
            {
                RecordBlocked(session, targetUri.AbsoluteUri);
                await WriteSimpleResponseAsync(clientStream, 429, "Too Many Requests", extraHeaders: null, ct)
                    .ConfigureAwait(false);
                return;
            }

            try
            {
                using HttpRequestMessage outbound = new(new HttpMethod(request.Method), targetUri);
                if (requestBody is not null)
                {
                    outbound.Content = new ByteArrayContent(requestBody);
                }

                for (int i = 0; i < request.Headers.Count; i++)
                {
                    (string name, string value) = request.Headers[i];
                    if (HopByHopRequestHeaders.Contains(name) ||
                        string.Equals(name, "Content-Length", StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    if (ContentHeaderNames.Contains(name))
                    {
                        outbound.Content?.Headers.TryAddWithoutValidation(name, value);
                    }
                    else
                    {
                        outbound.Headers.TryAddWithoutValidation(name, value);
                    }
                }

                try
                {
                    Interlocked.Increment(ref _forwardedRequestCount);
                    upstreamResponse = await session.OutboundInvoker.SendAsync(outbound, ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (HasSsrfBlockedException(ex))
                {
                    RecordBlocked(session, targetUri.AbsoluteUri);
                    await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Maguire-Ssrf-Blocked", "dns")], ct)
                        .ConfigureAwait(false);
                    return;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    return;
                }
                catch
                {
                    await WriteSimpleResponseAsync(clientStream, 502, "Bad Gateway", extraHeaders: null, CancellationToken.None)
                        .ConfigureAwait(false);
                    return;
                }
            }
            catch
            {
                await ownedPermit.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            requestBody = null;
            ReleaseBufferedBytes(reservedRequestBytes);
        }

        await using IResourcePermit permitScope = ownedPermit;

        using (upstreamResponse)
        {
            int statusCode = (int)upstreamResponse.StatusCode;

            // Reject multi-Location 3xx responses AND validate redirect Location via SSRF + origin policy!
            if (statusCode is 301 or 302 or 303 or 307 or 308 &&
                upstreamResponse.Headers.TryGetValues("Location", out IEnumerable<string>? locValues))
            {
                List<string> locations = locValues.Where(static v => !string.IsNullOrWhiteSpace(v)).Select(static v => v.Trim()).ToList();
                if (locations.Count > 1)
                {
                    RecordBlocked(session, string.Join(", ", locations));
                    await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Maguire-Ssrf-Blocked", "redirect-multi")], ct)
                        .ConfigureAwait(false);
                    return;
                }

                if (locations.Count == 1)
                {
                    if (!TryResolveRedirectUri(targetUri, locations[0], out Uri? nextUri) ||
                        nextUri is null ||
                        !await IsTargetUriAllowedAsync(nextUri, session.Policy, ct).ConfigureAwait(false))
                    {
                        RecordBlocked(session, locations[0]);
                        await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Maguire-Ssrf-Blocked", "redirect")], ct)
                            .ConfigureAwait(false);
                        return;
                    }
                }
            }

            // Enforce hard MaxResponseBytes cap BEFORE forwarding headers when Content-Length is known!
            long maxForwardBytes = session.Policy.EffectiveMaxResponseBytes;
            if (upstreamResponse.Content.Headers.ContentLength is long declaredRespLen &&
                declaredRespLen > maxForwardBytes)
            {
                RecordBlocked(session, targetUri.AbsoluteUri);
                await WriteSimpleResponseAsync(
                    clientStream,
                    502,
                    "Bad Gateway",
                    [("X-Maguire-MaxBytes-Exceeded", "1")],
                    ct).ConfigureAwait(false);
                return;
            }

            StringBuilder sb = new(512);
            sb.Append("HTTP/1.1 ")
                .Append(statusCode.ToString(CultureInfo.InvariantCulture))
                .Append(' ')
                .Append(string.IsNullOrWhiteSpace(upstreamResponse.ReasonPhrase) ? "OK" : upstreamResponse.ReasonPhrase)
                .Append("\r\n");

            foreach (KeyValuePair<string, IEnumerable<string>> h in upstreamResponse.Headers)
            {
                if (HopByHopResponseHeaders.Contains(h.Key))
                {
                    continue;
                }

                foreach (string v in h.Value)
                {
                    sb.Append(h.Key).Append(": ").Append(v).Append("\r\n");
                }
            }

            foreach (KeyValuePair<string, IEnumerable<string>> h in upstreamResponse.Content.Headers)
            {
                if (HopByHopResponseHeaders.Contains(h.Key))
                {
                    continue;
                }

                foreach (string v in h.Value)
                {
                    sb.Append(h.Key).Append(": ").Append(v).Append("\r\n");
                }
            }

            sb.Append("Connection: close\r\n\r\n");
            byte[] headerBytes = Encoding.ASCII.GetBytes(sb.ToString());

            bool hasResponseBody =
                !string.Equals(request.Method, "HEAD", StringComparison.OrdinalIgnoreCase) &&
                statusCode is not (204 or 304);
            long responseBufferBytes = 0;
            if (hasResponseBody)
            {
                long? declaredLen = upstreamResponse.Content.Headers.ContentLength;
                if (declaredLen == 0)
                {
                    hasResponseBody = false;
                }
                else
                {
                    long desired = declaredLen is > 0
                        ? Math.Min(CopyBufferBytes, declaredLen.Value)
                        : CopyBufferBytes;
                    responseBufferBytes = Math.Min(desired, maxForwardBytes);
                    if (responseBufferBytes > 0 && !TryReserveBufferedBytes(responseBufferBytes))
                    {
                        RecordBlocked(session, targetUri.AbsoluteUri);
                        await WriteSimpleResponseAsync(
                            clientStream,
                            503,
                            "Service Unavailable",
                            [("X-Maguire-BufferBudget-Exceeded", "1")],
                            ct).ConfigureAwait(false);
                        return;
                    }
                }
            }

            try
            {
                await clientStream.WriteAsync(headerBytes, ct).ConfigureAwait(false);

                if (hasResponseBody)
                {
                    await using Stream bodyStream = await upstreamResponse.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
                    int chunkLimit = (int)Math.Max(1, responseBufferBytes);
                    byte[] buf = ArrayPool<byte>.Shared.Rent(chunkLimit);
                    long forwardedBytes = 0;
                    try
                    {
                        while (true)
                        {
                            int read = await bodyStream.ReadAsync(buf.AsMemory(0, chunkLimit), ct).ConfigureAwait(false);
                            if (read == 0)
                            {
                                break;
                            }

                            forwardedBytes += read;
                            if (forwardedBytes > maxForwardBytes)
                            {
                                RecordBlocked(session, targetUri.AbsoluteUri);
                                client.Close();
                                return;
                            }

                            await clientStream.WriteAsync(buf.AsMemory(0, read), ct).ConfigureAwait(false);
                        }
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(buf);
                    }
                }

                await clientStream.FlushAsync(ct).ConfigureAwait(false);
            }
            finally
            {
                ReleaseBufferedBytes(responseBufferBytes);
            }
        }
    }

    private async ValueTask<IResourcePermit> AcquireProxyPermitAsync(PlaywrightProxySessionPolicy policy, CancellationToken ct)
    {
        IResourcePermit? preAcquired = policy.TryTakePreAcquiredPrimaryPermit?.Invoke();
        if (preAcquired is not null)
        {
            policy.OnMetered?.Invoke();
            return preAcquired;
        }

        if (policy.TryConsumePreAcquiredPrimaryPermit?.Invoke() == true)
        {
            policy.OnMetered?.Invoke();
            return NonOwningProxyPermit.Instance;
        }

        HttpAdmissionRequest admission = new(
            policy.TenantId,
            policy.SolutionId,
            policy.SpiderId,
            policy.RunId,
            policy.Target,
            policy.Worker,
            EstimatedResponseBytes: 4096,
            ConsumeRateToken: true);
        IResourcePermit permit = await _resourceGovernor.AcquireHttpPermitAsync(admission, ct).ConfigureAwait(false);
        policy.OnMetered?.Invoke();
        return permit;
    }

    private sealed class NonOwningProxyPermit : IResourcePermit
    {
        public static readonly NonOwningProxyPermit Instance = new();
        public long PermitId => 0;
        public PolicyRevision PolicyRevision => PolicyRevision.Zero;
        public ResourceStageKind Stage => ResourceStageKind.Http;
        public long ReservedBytes => 0;
        public void Dispose() { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private bool TryReserveBufferedBytes(long bytes)
    {
        if (bytes <= 0)
        {
            return true;
        }

        while (true)
        {
            long current = Volatile.Read(ref _currentBufferedBytes);
            if (bytes > _maxTotalBufferedBytes - current)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref _currentBufferedBytes, current + bytes, current) == current)
            {
                return true;
            }
        }
    }

    private void ReleaseBufferedBytes(long bytes)
    {
        if (bytes <= 0)
        {
            return;
        }

        Interlocked.Add(ref _currentBufferedBytes, -bytes);
    }

    private void RecordBlocked(ProxySessionEntry session, string target)
    {
        Interlocked.Increment(ref _blockedRequestCount);
        session.OnBlocked?.Invoke(target);
    }

    private bool TryAuthenticateAndEnterSession(
        IReadOnlyList<(string Name, string Value)> headers,
        [NotNullWhen(true)] out ProxySessionEntry? session)
    {
        session = null;
        if (!TryGetHeader(headers, "Proxy-Authorization", out string authHeader) ||
            !authHeader.StartsWith("Basic ", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        string encoded = authHeader["Basic ".Length..].Trim();
        byte[] decodedBytes;
        try
        {
            decodedBytes = Convert.FromBase64String(encoded);
        }
        catch (FormatException)
        {
            return false;
        }

        string decoded = Encoding.UTF8.GetString(decodedBytes);
        int colon = decoded.IndexOf(':');
        if (colon <= 0)
        {
            return false;
        }

        string user = decoded[..colon];
        byte[] passBytes = Encoding.UTF8.GetBytes(decoded[(colon + 1)..]);
        if (!_sessions.TryGetValue(user, out ProxySessionEntry? candidate))
        {
            return false;
        }

        if (passBytes.Length != candidate.PasswordUtf8.Length ||
            !CryptographicOperations.FixedTimeEquals(passBytes, candidate.PasswordUtf8))
        {
            return false;
        }

        if (!candidate.TryEnter())
        {
            return false;
        }

        session = candidate;
        return true;
    }

    private static HttpMessageInvoker CreateOutboundInvoker(
        PlaywrightProxySessionPolicy policy,
        Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver)
    {
        SocketsHttpHandler handler = new()
        {
            AllowAutoRedirect = false,
            UseProxy = false,
            UseCookies = false,
            AutomaticDecompression = DecompressionMethods.None,
            PooledConnectionLifetime = TimeSpan.FromMinutes(1),
            ConnectCallback = async (context, token) =>
            {
                string host = context.DnsEndPoint.Host;
                int port = context.DnsEndPoint.Port;
                (bool allowed, string? reason, IPAddress[] addresses) = await PlaywrightEndpointSecurity
                    .ResolveAndValidateAddressesAsync(
                        host,
                        port,
                        policy.AllowedLoopbackAuthorities,
                        policy.EnforceSsrfProtection,
                        token,
                        dnsResolver)
                    .ConfigureAwait(false);

                if (!allowed || addresses.Length == 0)
                {
                    throw new UnauthorizedAccessException(reason ?? $"Egress connection to '{host}:{port}' blocked by SSRF policy.");
                }

                Socket socket = await ConnectValidatedSocketAsync(addresses, port, token).ConfigureAwait(false);
                return new NetworkStream(socket, ownsSocket: true);
            },
        };

        return new HttpMessageInvoker(handler, disposeHandler: true);
    }

    private async ValueTask<bool> IsTargetUriAllowedAsync(
        Uri uri,
        PlaywrightProxySessionPolicy policy,
        CancellationToken ct)
    {
        if (!policy.Target.MatchesOrigin(uri))
        {
            return false;
        }

        if (policy.AllowedOrigins is { Count: > 0 })
        {
            string origin = uri.GetLeftPart(UriPartial.Authority);
            bool matched = false;
            for (int i = 0; i < policy.AllowedOrigins.Count; i++)
            {
                if (string.Equals(origin, policy.AllowedOrigins[i].TrimEnd('/'), StringComparison.OrdinalIgnoreCase))
                {
                    matched = true;
                    break;
                }
            }

            if (!matched)
            {
                return false;
            }
        }

        (bool allowed, _) = await PlaywrightEndpointSecurity.ValidateAsync(
            uri,
            policy.AllowedLoopbackAuthorities,
            policy.EnforceSsrfProtection,
            ct,
            _dnsResolver).ConfigureAwait(false);
        return allowed;
    }

    private static bool IsConnectOriginAllowed(string host, int port, PlaywrightProxySessionPolicy policy)
    {
        string formattedHost = host.Contains(':', StringComparison.Ordinal) ? $"[{host}]" : host;
        Uri httpsCandidate = new(string.Create(CultureInfo.InvariantCulture, $"https://{formattedHost}:{port}"), UriKind.Absolute);

        if (!policy.Target.MatchesOrigin(httpsCandidate))
        {
            return false;
        }

        if (policy.AllowedOrigins is not { Count: > 0 })
        {
            return true;
        }

        string originWithPort = string.Create(CultureInfo.InvariantCulture, $"https://{formattedHost}:{port}");
        string originDefault = port == 443 ? $"https://{formattedHost}" : originWithPort;

        for (int i = 0; i < policy.AllowedOrigins.Count; i++)
        {
            string allowed = policy.AllowedOrigins[i].TrimEnd('/');
            if (string.Equals(allowed, originWithPort, StringComparison.OrdinalIgnoreCase) ||
                string.Equals(allowed, originDefault, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static async ValueTask<Socket> ConnectValidatedSocketAsync(
        IPAddress[] addresses,
        int port,
        CancellationToken ct)
    {
        Exception? lastError = null;
        for (int i = 0; i < addresses.Length; i++)
        {
            Socket socket = new(addresses[i].AddressFamily, SocketType.Stream, ProtocolType.Tcp)
            {
                NoDelay = true,
            };
            try
            {
                await socket.ConnectAsync(new IPEndPoint(addresses[i], port), ct).ConfigureAwait(false);
                return socket;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                socket.Dispose();
                lastError = ex;
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        }

        throw lastError ?? new SocketException((int)SocketError.HostUnreachable);
    }

    private static async Task<ParsedProxyRequest?> ReadHttpRequestHeadAsync(Stream stream, CancellationToken ct)
    {
        byte[] buffer = ArrayPool<byte>.Shared.Rent(MaxRequestHeaderBytes);
        try
        {
            int total = 0;
            int headerEnd = -1;

            while (total < MaxRequestHeaderBytes)
            {
                int read = await stream.ReadAsync(buffer.AsMemory(total, MaxRequestHeaderBytes - total), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    return null;
                }

                total += read;
                headerEnd = FindHeaderTerminator(buffer.AsSpan(0, total));
                if (headerEnd >= 0)
                {
                    break;
                }
            }

            if (headerEnd < 0)
            {
                return null;
            }

            string headText = Encoding.ASCII.GetString(buffer, 0, headerEnd);
            string[] lines = headText.Split("\r\n", StringSplitOptions.None);
            if (lines.Length == 0 || string.IsNullOrWhiteSpace(lines[0]))
            {
                return null;
            }

            string[] requestParts = lines[0].Split(' ', StringSplitOptions.RemoveEmptyEntries);
            if (requestParts.Length < 3)
            {
                return null;
            }

            List<(string Name, string Value)> headers = new(lines.Length);
            for (int i = 1; i < lines.Length; i++)
            {
                string line = lines[i];
                if (line.Length == 0)
                {
                    continue;
                }

                int colon = line.IndexOf(':');
                if (colon <= 0)
                {
                    continue;
                }

                headers.Add((line[..colon].Trim(), line[(colon + 1)..].Trim()));
            }

            int bodyStart = headerEnd + 4;
            int prefixLen = total - bodyStart;
            byte[] prefix = prefixLen > 0 ? buffer.AsSpan(bodyStart, prefixLen).ToArray() : [];
            return new ParsedProxyRequest(requestParts[0], requestParts[1], headers, prefix);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static int FindHeaderTerminator(ReadOnlySpan<byte> span)
    {
        for (int i = 0; i <= span.Length - 4; i++)
        {
            if (span[i] == '\r' && span[i + 1] == '\n' && span[i + 2] == '\r' && span[i + 3] == '\n')
            {
                return i;
            }
        }

        return -1;
    }

    private static async Task WriteSimpleResponseAsync(
        Stream stream,
        int statusCode,
        string reason,
        IReadOnlyList<(string Name, string Value)>? extraHeaders,
        CancellationToken ct)
    {
        StringBuilder sb = new(128);
        sb.Append("HTTP/1.1 ")
            .Append(statusCode.ToString(CultureInfo.InvariantCulture))
            .Append(' ')
            .Append(reason)
            .Append("\r\n");

        if (extraHeaders is not null)
        {
            for (int i = 0; i < extraHeaders.Count; i++)
            {
                sb.Append(extraHeaders[i].Name).Append(": ").Append(extraHeaders[i].Value).Append("\r\n");
            }
        }

        sb.Append("Content-Length: 0\r\nConnection: close\r\n\r\n");
        byte[] bytes = Encoding.ASCII.GetBytes(sb.ToString());
        await stream.WriteAsync(bytes, ct).ConfigureAwait(false);
        await stream.FlushAsync(ct).ConfigureAwait(false);
    }

    private static async Task CopyUntilEofAsync(Stream source, Stream destination, CancellationToken ct)
    {
        byte[] buf = ArrayPool<byte>.Shared.Rent(CopyBufferBytes);
        try
        {
            while (true)
            {
                int read = await source.ReadAsync(buf.AsMemory(0, buf.Length), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                await destination.WriteAsync(buf.AsMemory(0, read), ct).ConfigureAwait(false);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
        }
    }

    private static bool IsWebSocketUpgradeRequest(IReadOnlyList<(string Name, string Value)> headers)
    {
        for (int i = 0; i < headers.Count; i++)
        {
            if (string.Equals(headers[i].Name, "Upgrade", StringComparison.OrdinalIgnoreCase) &&
                headers[i].Value.Contains("websocket", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            if (string.Equals(headers[i].Name, "Sec-WebSocket-Key", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasHeader(IReadOnlyList<(string Name, string Value)> headers, string name)
    {
        for (int i = 0; i < headers.Count; i++)
        {
            if (string.Equals(headers[i].Name, name, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool TryParseSingleContentLength(IReadOnlyList<(string Name, string Value)> headers, out long contentLength)
    {
        contentLength = 0;
        long? seen = null;

        for (int i = 0; i < headers.Count; i++)
        {
            if (!string.Equals(headers[i].Name, "Content-Length", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string[] rawParts = headers[i].Value.Split(',', StringSplitOptions.TrimEntries);
            if (rawParts.Length == 0)
            {
                return false;
            }

            for (int j = 0; j < rawParts.Length; j++)
            {
                if (!long.TryParse(rawParts[j], NumberStyles.None, CultureInfo.InvariantCulture, out long parsed) ||
                    parsed < 0)
                {
                    return false;
                }

                if (seen.HasValue && seen.Value != parsed)
                {
                    return false;
                }

                seen = parsed;
            }
        }

        contentLength = seen ?? 0;
        return true;
    }

    private static bool TryGetHeader(IReadOnlyList<(string Name, string Value)> headers, string name, out string value)
    {
        for (int i = 0; i < headers.Count; i++)
        {
            if (string.Equals(headers[i].Name, name, StringComparison.OrdinalIgnoreCase))
            {
                value = headers[i].Value;
                return true;
            }
        }

        value = string.Empty;
        return false;
    }

    private static bool TryParseHostPort(string target, out string host, out int port)
    {
        host = string.Empty;
        port = 0;
        if (string.IsNullOrWhiteSpace(target))
        {
            return false;
        }

        string trimmed = target.Trim();
        if (trimmed.StartsWith('['))
        {
            int close = trimmed.IndexOf(']');
            if (close <= 1 || close + 2 >= trimmed.Length || trimmed[close + 1] != ':')
            {
                return false;
            }

            host = trimmed[1..close];
            return int.TryParse(trimmed[(close + 2)..], NumberStyles.None, CultureInfo.InvariantCulture, out port) &&
                   port is > 0 and <= 65535;
        }

        int colon = trimmed.LastIndexOf(':');
        if (colon <= 0 || colon == trimmed.Length - 1)
        {
            return false;
        }

        host = trimmed[..colon];
        return int.TryParse(trimmed[(colon + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out port) &&
               port is > 0 and <= 65535;
    }

    private static bool TryResolveRedirectUri(Uri baseUri, string rawLocation, out Uri? nextUri)
    {
        nextUri = null;
        string trimmed = rawLocation.Trim();
        if (trimmed.StartsWith("//", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"\\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"/\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"\/", StringComparison.Ordinal))
        {
            return false;
        }

        if (!trimmed.StartsWith('/') && Uri.TryCreate(trimmed, UriKind.Absolute, out Uri? absolute))
        {
            nextUri = absolute;
            return true;
        }

        if (Uri.TryCreate(baseUri, trimmed, out Uri? relative) && relative.IsAbsoluteUri)
        {
            nextUri = relative;
            return true;
        }

        return false;
    }

    private static bool HasSsrfBlockedException(Exception ex)
    {
        Exception? cur = ex;
        while (cur is not null)
        {
            if (cur is UnauthorizedAccessException)
            {
                return true;
            }

            cur = cur.InnerException;
        }

        return false;
    }

    private sealed record ParsedProxyRequest(
        string Method,
        string Target,
        IReadOnlyList<(string Name, string Value)> Headers,
        byte[] BufferedBodyPrefix);

    private sealed class ProxySessionEntry(
        string username,
        byte[] passwordUtf8,
        PlaywrightProxySessionPolicy policy,
        Action<string>? onBlocked,
        HttpMessageInvoker outboundInvoker)
    {
        private readonly CancellationTokenSource _sessionCts = new();
        private readonly TaskCompletionSource _drainedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _inFlight;
        private int _closing;
        private int _resourcesDisposed;

        public string Username => username;
        public byte[] PasswordUtf8 => passwordUtf8;
        public PlaywrightProxySessionPolicy Policy => policy;
        public Action<string>? OnBlocked => onBlocked;
        public HttpMessageInvoker OutboundInvoker => outboundInvoker;
        public CancellationToken CancellationToken => _sessionCts.Token;

        public bool TryEnter()
        {
            if (Volatile.Read(ref _closing) != 0)
            {
                return false;
            }

            Interlocked.Increment(ref _inFlight);
            if (Volatile.Read(ref _closing) != 0)
            {
                Exit();
                return false;
            }

            return true;
        }

        public void Exit()
        {
            if (Interlocked.Decrement(ref _inFlight) == 0 && Volatile.Read(ref _closing) != 0)
            {
                TryDisposeResources();
            }
        }

        public void BeginClose()
        {
            if (Interlocked.Exchange(ref _closing, 1) != 0)
            {
                return;
            }

            try
            {
                _sessionCts.Cancel();
            }
            catch
            {
            }

            if (Volatile.Read(ref _inFlight) == 0)
            {
                TryDisposeResources();
            }
        }

        public Task DrainAsync() => _drainedTcs.Task;

        private void TryDisposeResources()
        {
            if (Interlocked.CompareExchange(ref _resourcesDisposed, 1, 0) == 0)
            {
                try
                {
                    outboundInvoker.Dispose();
                    _sessionCts.Dispose();
                }
                finally
                {
                    _drainedTcs.TrySetResult();
                }
            }
        }
    }
}
