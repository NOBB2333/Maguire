using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Maguire.Benchmarks.WorkloadServer;

/// <summary>
/// Configuration options for <see cref="SyntheticWorkloadServer"/>.
/// </summary>
public sealed class WorkloadServerOptions
{
    /// <summary>
    /// Gets the listen port (<c>0</c> binds to an ephemeral free loopback port).
    /// </summary>
    public int Port { get; init; }

    /// <summary>
    /// Gets the freshness window for HMAC signatures (<c>X-Sign-V1</c> and <c>X-Sign-V3</c>).
    /// Defaults to 5 seconds to tolerate cold-JIT startup jitter in functional suites;
    /// dedicated TTL tests override this explicitly with sub-second windows.
    /// </summary>
    public TimeSpan SignatureWindow { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets the payload size in bytes streamed by <c>POST /api/download</c> (defaults to 256 KiB).
    /// </summary>
    public int DownloadPayloadBytes { get; init; } = 256 * 1024;

    /// <summary>
    /// Gets the shared secret used to verify <c>X-Sign-V1</c>.
    /// </summary>
    public string V1Secret { get; init; } = "maguire-v1-secret";

    /// <summary>
    /// Gets the shared secret used to verify <c>X-Sign-V3</c>.
    /// </summary>
    public string V3Secret { get; init; } = "maguire-v3-secret";
}

/// <summary>
/// Immutable snapshot of a physical HTTP request observed by <see cref="SyntheticWorkloadServer"/>.
/// </summary>
public sealed record CapturedRequestRecord(
    string Method,
    string Path,
    string QueryString,
    IReadOnlyDictionary<string, IReadOnlyList<string>> Headers,
    DateTimeOffset ReceivedAtUtc);

/// <summary>
/// Thread-safe telemetry and fault-injection state exposed by <see cref="SyntheticWorkloadServer"/>.
/// </summary>
public sealed class WorkloadServerStats
{
    private long _totalPhysicalRequests;
    private long _currentInFlight;
    private long _maxObservedInFlight;
    private long _signatureRejections;
    private readonly ConcurrentDictionary<string, long> _requestsByPath = new(StringComparer.Ordinal);
    private readonly ConcurrentQueue<CapturedRequestRecord> _capturedRequests = new();
    private readonly ConcurrentDictionary<string, int> _flakyRemaining = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, RangeFileState> _rangeFiles = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ConditionalProductState> _conditionalProducts = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, TaskCompletionSource> _holdGates = new(StringComparer.Ordinal);
    private readonly ConcurrentQueue<RecordedWebhookDelivery> _webhookDeliveries = new();
    private readonly Lock _webhookGate = new();
    private int _webhookFailRemaining;
    private int _webhookConfirmLossRemaining;
    private TimeSpan _webhookConfirmLossDelay = TimeSpan.Zero;
    private string _webhookSecret = "maguire-webhook-secret";

    /// <summary>
    /// Gets the total number of physical HTTP requests received.
    /// </summary>
    public long TotalPhysicalRequests => Interlocked.Read(ref _totalPhysicalRequests);

    /// <summary>
    /// Gets the number of HTTP requests currently executing inside the server.
    /// </summary>
    public long CurrentInFlight => Interlocked.Read(ref _currentInFlight);

    /// <summary>
    /// Gets the peak concurrent in-flight HTTP requests observed.
    /// </summary>
    public long MaxObservedInFlight => Interlocked.Read(ref _maxObservedInFlight);

    /// <summary>
    /// Gets the number of requests rejected due to invalid or expired signatures.
    /// </summary>
    public long SignatureRejections => Interlocked.Read(ref _signatureRejections);

    /// <summary>
    /// Gets physical request counts grouped by request path.
    /// </summary>
    public IReadOnlyDictionary<string, long> RequestsByPath =>
        new ReadOnlyDictionary<string, long>(new Dictionary<string, long>(_requestsByPath, StringComparer.Ordinal));

    /// <summary>
    /// Gets an immutable snapshot of all captured physical requests.
    /// </summary>
    public IReadOnlyList<CapturedRequestRecord> CapturedRequests => _capturedRequests.ToArray();

    /// <summary>
    /// Configures how many initial transient failures <c>/api/flaky/{key}</c> should emit.
    /// </summary>
    public void ConfigureFlakyFailures(string key, int failureCount)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentOutOfRangeException.ThrowIfNegative(failureCount);
        _flakyRemaining[key] = failureCount;
    }

    internal int DecrementFlakyOrInitialize(string key, int defaultFailures)
    {
        int remaining = _flakyRemaining.AddOrUpdate(
            key,
            _ => defaultFailures,
            (_, current) => current > 0 ? current - 1 : 0);

        // On first insertion AddOrUpdate sets defaultFailures; return remaining (> 0 fails, 0 succeeds).
        return remaining;
    }

    /// <summary>
    /// Gets all recorded webhook deliveries observed at <c>POST /api/webhook-receiver</c>.
    /// </summary>
    public IReadOnlyList<RecordedWebhookDelivery> WebhookDeliveries => _webhookDeliveries.ToArray();

    /// <summary>
    /// Configures or updates a synthetic product served by <c>GET /api/conditional-product/{sku}</c>.
    /// </summary>
    public void ConfigureConditionalProduct(string sku, decimal price, string version = "v1")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sku);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);
        _conditionalProducts[sku] = new ConditionalProductState(sku, price, version);
    }

    internal ConditionalProductState GetOrCreateConditionalProduct(string sku) =>
        _conditionalProducts.GetOrAdd(sku, static s => new ConditionalProductState(s, 100.00m, "v1"));

    /// <summary>
    /// Creates an unreleased server-side hold gate identified by <paramref name="holdId"/> for deterministic slow-stream tests.
    /// </summary>
    public void CreateHoldGate(string holdId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(holdId);
        _holdGates[holdId] = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>
    /// Releases a previously created server-side hold gate.
    /// </summary>
    public void ReleaseHoldGate(string holdId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(holdId);
        if (_holdGates.TryGetValue(holdId, out TaskCompletionSource? tcs))
        {
            tcs.TrySetResult();
        }
    }

    internal bool TryGetHoldGate(string holdId, out TaskCompletionSource? gate) =>
        _holdGates.TryGetValue(holdId, out gate);

    /// <summary>
    /// Configures failure and lost-confirm simulation on <c>POST /api/webhook-receiver</c>.
    /// </summary>
    public void ConfigureWebhookReceiver(
        string? secret = null,
        int failNextCount = 0,
        int confirmLossNextCount = 0,
        TimeSpan? confirmLossDelay = null)
    {
        using (_webhookGate.EnterScope())
        {
            if (!string.IsNullOrWhiteSpace(secret))
            {
                _webhookSecret = secret;
            }

            _webhookFailRemaining = Math.Max(0, failNextCount);
            _webhookConfirmLossRemaining = Math.Max(0, confirmLossNextCount);
            _webhookConfirmLossDelay = confirmLossDelay ?? TimeSpan.Zero;
        }
    }

    internal (string Secret, bool ShouldFail, bool ShouldSimulateConfirmLoss, TimeSpan ConfirmLossDelay) BeginWebhookAttempt()
    {
        using (_webhookGate.EnterScope())
        {
            bool fail = false;
            bool confirmLoss = false;
            if (_webhookConfirmLossRemaining > 0)
            {
                _webhookConfirmLossRemaining--;
                confirmLoss = true;
            }
            else if (_webhookFailRemaining > 0)
            {
                _webhookFailRemaining--;
                fail = true;
            }

            return (_webhookSecret, fail, confirmLoss, _webhookConfirmLossDelay);
        }
    }

    internal void RecordWebhookDelivery(RecordedWebhookDelivery delivery) => _webhookDeliveries.Enqueue(delivery);

    internal sealed record ConditionalProductState(string Sku, decimal Price, string Version)
    {
        public string ETag => $"\"prod-{Sku}-{Price.ToString("0.00", CultureInfo.InvariantCulture)}-{Version}\"";
    }
    public void ConfigureRangeFile(
        string key,
        int payloadBytes = 1024 * 1024,
        string version = "v1",
        bool supportRange = true,
        int? dropAfterBytes = null,
        int dropCount = 0,
        string? rotateToVersionAfterFirstRequest = null,
        bool emitMismatched206OnRotation = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(payloadBytes);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);

        _rangeFiles[key] = new RangeFileState(
            key,
            payloadBytes,
            version,
            supportRange,
            dropAfterBytes,
            dropCount,
            rotateToVersionAfterFirstRequest,
            emitMismatched206OnRotation);
    }

    internal RangeFileState GetOrCreateRangeFile(string key, int defaultSize) =>
        _rangeFiles.GetOrAdd(
            key,
            k => new RangeFileState(k, defaultSize, "v1", true, null, 0, null, false));

    internal sealed class RangeFileState(
        string key,
        int payloadBytes,
        string version,
        bool supportRange,
        int? dropAfterBytes,
        int dropRemaining,
        string? rotateToVersionAfterFirstRequest,
        bool emitMismatched206OnRotation)
    {
        private readonly Lock _gate = new();
        private readonly string _initialVersion = version;
        private string _version = version;
        private int _dropRemaining = dropRemaining;
        private string? _pendingRotationVersion = rotateToVersionAfterFirstRequest;

        public string Key { get; } = key;
        public int PayloadBytes { get; } = payloadBytes;
        public bool SupportRange { get; } = supportRange;
        public int? DropAfterBytes { get; } = dropAfterBytes;
        public bool EmitMismatched206OnRotation { get; } = emitMismatched206OnRotation;

        public (string Version, string ETag, bool ShouldDrop, int DropBytes, bool ForceMismatched206) BeginAttemptAndAdvance()
        {
            using (_gate.EnterScope())
            {
                string currentVer = _version;
                string currentETag = $"\"{currentVer}-{Key}\"";
                bool shouldDrop = DropAfterBytes.HasValue && _dropRemaining > 0;
                int dropBytes = DropAfterBytes ?? 0;
                bool forceMismatched206 = false;

                if (shouldDrop)
                {
                    _dropRemaining--;
                }

                // If a drop just happened (or first request ran), rotate version for the *next* request if configured.
                if (_pendingRotationVersion is not null && shouldDrop)
                {
                    _version = _pendingRotationVersion;
                    _pendingRotationVersion = null;
                }
                else if (EmitMismatched206OnRotation && !shouldDrop && !string.Equals(_version, _initialVersion, StringComparison.Ordinal))
                {
                    forceMismatched206 = true;
                }

                return (currentVer, currentETag, shouldDrop, dropBytes, forceMismatched206);
            }
        }
    }

    internal void RecordStart(HttpRequest request)
    {
        Interlocked.Increment(ref _totalPhysicalRequests);
        long inFlight = Interlocked.Increment(ref _currentInFlight);

        while (true)
        {
            long observed = Volatile.Read(ref _maxObservedInFlight);
            if (inFlight <= observed)
            {
                break;
            }

            if (Interlocked.CompareExchange(ref _maxObservedInFlight, inFlight, observed) == observed)
            {
                break;
            }
        }

        string path = request.Path.Value ?? "/";
        _requestsByPath.AddOrUpdate(path, 1, static (_, c) => c + 1);

        Dictionary<string, IReadOnlyList<string>> headers = new(StringComparer.OrdinalIgnoreCase);
        foreach (var kvp in request.Headers)
        {
            headers[kvp.Key] = Array.AsReadOnly(kvp.Value.Select(static v => v ?? string.Empty).ToArray());
        }

        _capturedRequests.Enqueue(new CapturedRequestRecord(
            request.Method,
            path,
            request.QueryString.Value ?? string.Empty,
            new ReadOnlyDictionary<string, IReadOnlyList<string>>(headers),
            DateTimeOffset.UtcNow));
    }

    internal void RecordEnd() => Interlocked.Decrement(ref _currentInFlight);

    internal void RecordSignatureRejection() => Interlocked.Increment(ref _signatureRejections);
}

/// <summary>
/// Recorded webhook delivery received by <c>POST /api/webhook-receiver</c>.
/// </summary>
public sealed record RecordedWebhookDelivery(
    string EventId,
    string EventType,
    string Timestamp,
    string SignatureHeader,
    string BodyJson,
    bool SignatureValid,
    DateTimeOffset ReceivedAtUtc);

/// <summary>
/// Controllable ASP.NET Core Kestrel synthetic data source used to verify <c>D02</c>, <c>D04</c>, <c>D11</c>,
/// and parsing golden outputs against real HTTP traffic without hitting external sites.
/// </summary>
public sealed class SyntheticWorkloadServer : IAsyncDisposable
{
    private readonly WebApplication _app;
    private readonly WorkloadServerOptions _options;
    private readonly ConcurrentDictionary<string, byte> _issuedSessions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> _issuedGrants = new(StringComparer.Ordinal);
    private long _tokenCounter;

    private SyntheticWorkloadServer(WebApplication app, WorkloadServerOptions options, WorkloadServerStats stats)
    {
        _app = app;
        _options = options;
        Stats = stats;
    }

    /// <summary>
    /// Gets live thread-safe request and concurrency metrics recorded by this server.
    /// </summary>
    public WorkloadServerStats Stats { get; }

    /// <summary>
    /// Gets the bound base <see cref="Uri"/> (e.g., <c>http://127.0.0.1:54321</c>).
    /// </summary>
    public Uri BaseUri { get; private set; } = null!;

    /// <summary>
    /// Gets the <c>host:port</c> authority string suitable for <c>EndpointSecurityPolicy.AllowedLoopbackAuthorities</c>.
    /// </summary>
    public string Authority => $"{BaseUri.Host}:{BaseUri.Port}";

    /// <summary>
    /// Starts a new <see cref="SyntheticWorkloadServer"/> listening on <c>127.0.0.1</c>.
    /// </summary>
    public static async Task<SyntheticWorkloadServer> StartAsync(
        WorkloadServerOptions? options = null,
        CancellationToken ct = default)
    {
        WorkloadServerOptions opts = options ?? new WorkloadServerOptions();
        WorkloadServerStats stats = new();

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, opts.Port);
        });

        WebApplication app = builder.Build();
        SyntheticWorkloadServer server = new(app, opts, stats);
        server.MapEndpoints();

        await app.StartAsync(ct).ConfigureAwait(false);

        IServerAddressesFeature? addresses = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>();
        string rawAddress = addresses?.Addresses.FirstOrDefault()
            ?? throw new InvalidOperationException("Kestrel failed to bind an address.");
        server.BaseUri = new Uri(rawAddress, UriKind.Absolute);
        return server;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync().ConfigureAwait(false);
        await _app.DisposeAsync().ConfigureAwait(false);
    }

    private void MapEndpoints()
    {
        _app.Use(async (context, next) =>
        {
            Stats.RecordStart(context.Request);
            try
            {
                await next(context).ConfigureAwait(false);
            }
            finally
            {
                Stats.RecordEnd();
            }
        });

        _app.MapGet("/healthz", () => Results.Ok(new { product = MaguireFrameworkVersion.ProductName, status = "ready" }));

        _app.MapGet("/api/session", HandleSessionAsync);
        _app.MapPost("/api/detail", HandleDetailAsync);
        _app.MapPost("/api/download", HandleDownloadAsync);
        _app.MapGet("/api/flaky/{key}", HandleFlakyAsync);
        _app.MapGet("/api/slow-stream", HandleSlowStreamAsync);
        _app.MapGet("/api/range-file", HandleRangeFileAsync);
        _app.MapGet("/api/conditional-product/{sku}", HandleConditionalProductAsync);
        _app.MapPost("/api/webhook-receiver", HandleWebhookReceiverAsync);
        _app.MapGet("/api/redirect/same-origin", () => Results.Redirect("/api/redirect/target"));
        _app.MapGet("/api/redirect/cross-origin", (HttpContext ctx) =>
        {
            string? to = ctx.Request.Query["to"];
            return string.IsNullOrWhiteSpace(to) ? Results.BadRequest() : Results.Redirect(to);
        });
        _app.MapGet("/api/redirect/target", HandleRedirectTarget);

        _app.MapGet("/fixtures/html", () => Results.Content(
            """
            <!doctype html>
            <html>
              <head><title>Maguire Golden Page</title></head>
              <body>
                <h1 class="title">Product &amp; Catalog</h1>
                <table><tr><td>Row1<td>Row2</table>
                <a class="next" href="/catalog/page/2?sort=asc">Next Page</a>
              </body>
            </html>
            """,
            "text/html; charset=utf-8"));

        _app.MapGet("/fixtures/xml", () => Results.Content(
            """
            <?xml version="1.0" encoding="utf-8"?>
            <catalog><item id="1"><name>Widget</name><price>12.50</price></item></catalog>
            """,
            "application/xml; charset=utf-8"));

        _app.MapGet("/fixtures/csv", () => Results.Content(
            "Sku,Title,Price\nSKU-1,\"Widget, Deluxe\nMultiline\",19.95\nSKU-2,Gadget,5.00\n",
            "text/csv; charset=utf-8"));

        _app.MapGet("/fixtures/ndjson", () => Results.Content(
            "{\"sku\":\"SKU-1\",\"price\":10.5}\n{\"sku\":\"SKU-2\",\"price\":20.0}\n",
            "application/x-ndjson; charset=utf-8"));
    }

    private Task HandleSessionAsync(HttpContext ctx)
    {
        if (!ValidateV1Signature(ctx.Request))
        {
            Stats.RecordSignatureRejection();
            ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
            return ctx.Response.WriteAsJsonAsync(new { error = "invalid_or_expired_v1_signature" });
        }

        long seq = Interlocked.Increment(ref _tokenCounter);
        string sessionId = $"sess-{seq}-{Guid.NewGuid():N}";
        _issuedSessions[sessionId] = 1;

        ctx.Response.Headers.Append("Set-Cookie", $"maguire_sid={sessionId}; HttpOnly; Path=/");
        return ctx.Response.WriteAsJsonAsync(new { sessionId, resourceId = $"res-{seq}" });
    }

    private async Task HandleDetailAsync(HttpContext ctx)
    {
        if (!ctx.Request.Cookies.TryGetValue("maguire_sid", out string? sessionId) ||
            string.IsNullOrWhiteSpace(sessionId) ||
            !_issuedSessions.ContainsKey(sessionId))
        {
            Stats.RecordSignatureRejection();
            ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
            await ctx.Response.WriteAsJsonAsync(new { error = "missing_or_unknown_session_cookie" }).ConfigureAwait(false);
            return;
        }

        using MemoryStream bodyBuffer = new();
        await ctx.Request.Body.CopyToAsync(bodyBuffer, ctx.RequestAborted).ConfigureAwait(false);
        byte[] bodyBytes = bodyBuffer.ToArray();
        string bodyHashHex = Convert.ToHexStringLower(SHA256.HashData(bodyBytes));

        string? nonce = ctx.Request.Headers["X-Nonce"].FirstOrDefault();
        string? signV2 = ctx.Request.Headers["X-Sign-V2"].FirstOrDefault();

        if (string.IsNullOrWhiteSpace(nonce) || string.IsNullOrWhiteSpace(signV2))
        {
            Stats.RecordSignatureRejection();
            ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
            await ctx.Response.WriteAsJsonAsync(new { error = "missing_v2_signature" }).ConfigureAwait(false);
            return;
        }

        string expected = Convert.ToHexStringLower(
            SHA256.HashData(Encoding.UTF8.GetBytes($"{sessionId}|{bodyHashHex}|{nonce}")));
        if (!CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(expected), Encoding.UTF8.GetBytes(signV2)))
        {
            Stats.RecordSignatureRejection();
            ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
            await ctx.Response.WriteAsJsonAsync(new { error = "invalid_v2_signature" }).ConfigureAwait(false);
            return;
        }

        string sku = "SKU-100";
        if (bodyBytes.Length > 0)
        {
            using JsonDocument doc = JsonDocument.Parse(bodyBytes);
            if (doc.RootElement.TryGetProperty("sku", out JsonElement skuProp) && skuProp.ValueKind == JsonValueKind.String)
            {
                sku = skuProp.GetString() ?? sku;
            }
        }

        long seq = Interlocked.Increment(ref _tokenCounter);
        string fileId = $"file-{sku}";
        string grant = $"grant-{seq}";
        _issuedGrants[grant] = fileId;

        await ctx.Response.WriteAsJsonAsync(new
        {
            sku,
            title = $"Maguire Item {sku}",
            price = 199.50m,
            fileId,
            downloadGrant = grant,
        }).ConfigureAwait(false);
    }

    private async Task HandleDownloadAsync(HttpContext ctx)
    {
        string? fileId = ctx.Request.Headers["X-File-Id"].FirstOrDefault();
        string? grant = ctx.Request.Headers["X-Download-Grant"].FirstOrDefault();
        string? tsRaw = ctx.Request.Headers["X-Timestamp-Ms"].FirstOrDefault();
        string? signV3 = ctx.Request.Headers["X-Sign-V3"].FirstOrDefault();

        if (string.IsNullOrWhiteSpace(fileId) ||
            string.IsNullOrWhiteSpace(grant) ||
            string.IsNullOrWhiteSpace(tsRaw) ||
            string.IsNullOrWhiteSpace(signV3) ||
            !_issuedGrants.TryGetValue(grant, out string? grantedFile) ||
            !string.Equals(grantedFile, fileId, StringComparison.Ordinal) ||
            !ValidateTimestampWindow(tsRaw))
        {
            Stats.RecordSignatureRejection();
            ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
            await ctx.Response.WriteAsJsonAsync(new { error = "invalid_or_expired_v3_grant" }).ConfigureAwait(false);
            return;
        }

        string expected = ComputeHmacHex(_options.V3Secret, $"{grant}|{fileId}|{tsRaw}");
        if (!CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(expected), Encoding.UTF8.GetBytes(signV3)))
        {
            Stats.RecordSignatureRejection();
            ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
            await ctx.Response.WriteAsJsonAsync(new { error = "invalid_v3_signature" }).ConfigureAwait(false);
            return;
        }

        byte[] payload = CreateDeterministicPayload(fileId, _options.DownloadPayloadBytes);
        string sha256Hex = Convert.ToHexStringLower(SHA256.HashData(payload));

        ctx.Response.ContentType = "application/octet-stream";
        ctx.Response.ContentLength = payload.Length;
        ctx.Response.Headers["X-Content-Sha256"] = sha256Hex;

        const int chunkSize = 16 * 1024;
        for (int offset = 0; offset < payload.Length; offset += chunkSize)
        {
            int count = Math.Min(chunkSize, payload.Length - offset);
            await ctx.Response.Body.WriteAsync(payload.AsMemory(offset, count), ctx.RequestAborted).ConfigureAwait(false);
            await ctx.Response.Body.FlushAsync(ctx.RequestAborted).ConfigureAwait(false);
        }
    }

    private Task HandleFlakyAsync(HttpContext ctx, string key)
    {
        bool requireSign = string.Equals(ctx.Request.Query["requireSign"], "true", StringComparison.OrdinalIgnoreCase);
        if (requireSign && !ValidateV1Signature(ctx.Request))
        {
            Stats.RecordSignatureRejection();
            ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
            return ctx.Response.WriteAsJsonAsync(new { error = "expired_or_invalid_flaky_signature" });
        }

        int defaultFailures = int.TryParse(ctx.Request.Query["failures"], NumberStyles.Integer, CultureInfo.InvariantCulture, out int f)
            ? Math.Max(0, f)
            : 2;

        int remaining = Stats.DecrementFlakyOrInitialize(key, defaultFailures);
        if (remaining > 0)
        {
            bool use429 = string.Equals(ctx.Request.Query["mode"], "429", StringComparison.OrdinalIgnoreCase);
            if (use429)
            {
                ctx.Response.StatusCode = StatusCodes.Status429TooManyRequests;
                ctx.Response.Headers["Retry-After"] = "0";
            }
            else
            {
                ctx.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            }

            return ctx.Response.WriteAsJsonAsync(new { key, status = "transient_error", remaining });
        }

        return ctx.Response.WriteAsJsonAsync(new { key, status = "ok" });
    }

    private async Task HandleSlowStreamAsync(HttpContext ctx)
    {
        int chunks = int.TryParse(ctx.Request.Query["chunks"], NumberStyles.Integer, CultureInfo.InvariantCulture, out int c)
            ? Math.Clamp(c, 1, 200)
            : 20;
        int chunkSize = int.TryParse(ctx.Request.Query["chunkSize"], NumberStyles.Integer, CultureInfo.InvariantCulture, out int s)
            ? Math.Clamp(s, 64, 65536)
            : 1024;
        int delayMs = int.TryParse(ctx.Request.Query["delayMs"], NumberStyles.Integer, CultureInfo.InvariantCulture, out int d)
            ? Math.Clamp(d, 0, 2000)
            : 25;
        string? holdId = ctx.Request.Query["holdId"].FirstOrDefault();

        ctx.Response.ContentType = "application/octet-stream";
        byte[] chunk = new byte[chunkSize];
        Array.Fill(chunk, (byte)'M');

        for (int i = 0; i < chunks; i++)
        {
            ctx.RequestAborted.ThrowIfCancellationRequested();
            await ctx.Response.Body.WriteAsync(chunk, ctx.RequestAborted).ConfigureAwait(false);
            await ctx.Response.Body.FlushAsync(ctx.RequestAborted).ConfigureAwait(false);
            if (i == 0 && !string.IsNullOrWhiteSpace(holdId) && Stats.TryGetHoldGate(holdId, out TaskCompletionSource? gate) && gate is not null)
            {
                await gate.Task.WaitAsync(ctx.RequestAborted).ConfigureAwait(false);
            }

            if (delayMs > 0)
            {
                await Task.Delay(delayMs, ctx.RequestAborted).ConfigureAwait(false);
            }
        }
    }

    private async Task HandleRangeFileAsync(HttpContext ctx)
    {
        string key = ctx.Request.Query["key"].FirstOrDefault() ?? "default-range-asset";
        int defaultSize = int.TryParse(ctx.Request.Query["size"], NumberStyles.Integer, CultureInfo.InvariantCulture, out int sz)
            ? Math.Clamp(sz, 1024, 32 * 1024 * 1024)
            : 1024 * 1024;

        WorkloadServerStats.RangeFileState state = Stats.GetOrCreateRangeFile(key, defaultSize);
        (string version, string etag, bool shouldDrop, int dropBytes, bool forceMismatched206) =
            state.BeginAttemptAndAdvance();

        byte[] payload = CreateDeterministicPayload($"{key}|{version}", state.PayloadBytes);
        string sha256Hex = Convert.ToHexStringLower(SHA256.HashData(payload));

        ctx.Response.Headers["ETag"] = etag;
        ctx.Response.Headers["X-Content-Sha256"] = sha256Hex;
        ctx.Response.Headers["Accept-Ranges"] = state.SupportRange ? "bytes" : "none";

        string? rangeHeader = ctx.Request.Headers.Range.FirstOrDefault();
        string? ifRangeHeader = ctx.Request.Headers["If-Range"].FirstOrDefault();

        bool honorRange = state.SupportRange && !string.IsNullOrWhiteSpace(rangeHeader);
        if (honorRange && !string.IsNullOrWhiteSpace(ifRangeHeader) && !forceMismatched206)
        {
            if (!string.Equals(ifRangeHeader.Trim(), etag, StringComparison.Ordinal))
            {
                honorRange = false;
            }
        }

        long startOffset = 0;
        long endOffset = payload.Length - 1;
        bool send206 = false;

        if (honorRange && TryParseByteRange(rangeHeader!, payload.Length, out long parsedStart, out long parsedEnd))
        {
            startOffset = parsedStart;
            endOffset = parsedEnd;
            send206 = true;
        }

        if (send206)
        {
            long rangeLen = endOffset - startOffset + 1;
            ctx.Response.StatusCode = StatusCodes.Status206PartialContent;
            ctx.Response.ContentType = "application/octet-stream";
            ctx.Response.ContentLength = rangeLen;
            ctx.Response.Headers["Content-Range"] = $"bytes {startOffset}-{endOffset}/{payload.Length}";
        }
        else
        {
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/octet-stream";
            ctx.Response.ContentLength = payload.Length;
        }

        long remaining = endOffset - startOffset + 1;
        long cursor = startOffset;
        long sentThisResponse = 0;
        const int chunkSize = 16 * 1024;

        while (remaining > 0)
        {
            ctx.RequestAborted.ThrowIfCancellationRequested();
            int toSend = (int)Math.Min(chunkSize, remaining);
            if (shouldDrop && sentThisResponse + toSend > dropBytes)
            {
                int partial = Math.Max(0, dropBytes - (int)sentThisResponse);
                if (partial > 0)
                {
                    await ctx.Response.Body.WriteAsync(payload.AsMemory((int)cursor, partial), ctx.RequestAborted).ConfigureAwait(false);
                    await ctx.Response.Body.FlushAsync(ctx.RequestAborted).ConfigureAwait(false);
                }

                // Allow flushed bytes to drain out of the kernel loopback receive buffer before TCP RST.
                await Task.Delay(75, ctx.RequestAborted).ConfigureAwait(false);
                ctx.Abort();
                return;
            }

            await ctx.Response.Body.WriteAsync(payload.AsMemory((int)cursor, toSend), ctx.RequestAborted).ConfigureAwait(false);
            await ctx.Response.Body.FlushAsync(ctx.RequestAborted).ConfigureAwait(false);
            cursor += toSend;
            remaining -= toSend;
            sentThisResponse += toSend;
        }
    }

    private static bool TryParseByteRange(string header, long totalLength, out long start, out long end)
    {
        start = 0;
        end = totalLength - 1;
        if (!header.StartsWith("bytes=", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        string spec = header[6..].Trim();
        int dash = spec.IndexOf('-', StringComparison.Ordinal);
        if (dash < 0)
        {
            return false;
        }

        string left = spec[..dash].Trim();
        string right = spec[(dash + 1)..].Trim();

        if (!long.TryParse(left, NumberStyles.Integer, CultureInfo.InvariantCulture, out start) || start < 0 || start >= totalLength)
        {
            return false;
        }

        if (string.IsNullOrEmpty(right))
        {
            end = totalLength - 1;
            return true;
        }

        if (!long.TryParse(right, NumberStyles.Integer, CultureInfo.InvariantCulture, out end) || end < start)
        {
            return false;
        }

        end = Math.Min(end, totalLength - 1);
        return true;
    }

    private Task HandleConditionalProductAsync(HttpContext ctx, string sku)
    {
        WorkloadServerStats.ConditionalProductState state = Stats.GetOrCreateConditionalProduct(sku);
        string etag = state.ETag;
        ctx.Response.Headers["ETag"] = etag;
        ctx.Response.Headers["Last-Modified"] = "Wed, 17 Dec 2026 00:00:00 GMT";

        bool force200 = string.Equals(ctx.Request.Query["always200"], "true", StringComparison.OrdinalIgnoreCase);
        string? ifNoneMatch = ctx.Request.Headers["If-None-Match"].FirstOrDefault();

        if (!force200 && !string.IsNullOrWhiteSpace(ifNoneMatch) && string.Equals(ifNoneMatch.Trim(), etag, StringComparison.Ordinal))
        {
            ctx.Response.StatusCode = StatusCodes.Status304NotModified;
            return Task.CompletedTask;
        }

        return ctx.Response.WriteAsJsonAsync(new
        {
            sku = state.Sku,
            title = $"Product {state.Sku}",
            price = state.Price,
            version = state.Version,
        });
    }

    private async Task HandleWebhookReceiverAsync(HttpContext ctx)
    {
        using MemoryStream ms = new();
        await ctx.Request.Body.CopyToAsync(ms, ctx.RequestAborted).ConfigureAwait(false);
        byte[] bodyBytes = ms.ToArray();
        string bodyJson = Encoding.UTF8.GetString(bodyBytes);

        string eventId = ctx.Request.Headers["X-Maguire-Event-Id"].FirstOrDefault() ?? string.Empty;
        string eventType = ctx.Request.Headers["X-Maguire-Event-Type"].FirstOrDefault() ?? string.Empty;
        string timestamp = ctx.Request.Headers["X-Maguire-Timestamp"].FirstOrDefault() ?? string.Empty;
        string signatureHeader = ctx.Request.Headers["X-Maguire-Signature-256"].FirstOrDefault() ?? string.Empty;

        (string secret, bool shouldFail, bool shouldSimulateConfirmLoss, TimeSpan confirmLossDelay) =
            Stats.BeginWebhookAttempt();

        if (shouldFail)
        {
            ctx.Response.StatusCode = StatusCodes.Status500InternalServerError;
            await ctx.Response.WriteAsJsonAsync(new { error = "simulated_receiver_500" }).ConfigureAwait(false);
            return;
        }

        byte[] keyBytes = Encoding.UTF8.GetBytes(secret);
        byte[] prefix = Encoding.UTF8.GetBytes($"{timestamp}.{eventId}.");
        using IncrementalHash hmac = IncrementalHash.CreateHMAC(HashAlgorithmName.SHA256, keyBytes);
        hmac.AppendData(prefix);
        hmac.AppendData(bodyBytes);
        Span<byte> mac = stackalloc byte[32];
        hmac.GetHashAndReset(mac);
        string expectedSig = $"sha256={Convert.ToHexStringLower(mac)}";

        bool sigValid = !string.IsNullOrWhiteSpace(signatureHeader) &&
            CryptographicOperations.FixedTimeEquals(
                Encoding.UTF8.GetBytes(expectedSig),
                Encoding.UTF8.GetBytes(signatureHeader));

        // Record the delivery when receiver processed it (including simulated confirm-loss after receipt!).
        Stats.RecordWebhookDelivery(new RecordedWebhookDelivery(
            eventId,
            eventType,
            timestamp,
            signatureHeader,
            bodyJson,
            sigValid,
            DateTimeOffset.UtcNow));

        if (!sigValid)
        {
            ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
            await ctx.Response.WriteAsJsonAsync(new { error = "invalid_webhook_signature" }).ConfigureAwait(false);
            return;
        }

        if (shouldSimulateConfirmLoss)
        {
            if (confirmLossDelay > TimeSpan.Zero)
            {
                await Task.Delay(confirmLossDelay, ctx.RequestAborted).ConfigureAwait(false);
            }

            ctx.Response.StatusCode = StatusCodes.Status500InternalServerError;
            await ctx.Response.WriteAsJsonAsync(new { error = "simulated_confirm_loss_after_receipt" }).ConfigureAwait(false);
            return;
        }

        await ctx.Response.WriteAsJsonAsync(new { ok = true, eventId }).ConfigureAwait(false);
    }

    private static Task HandleRedirectTarget(HttpContext ctx)
    {
        Dictionary<string, string> received = new(StringComparer.OrdinalIgnoreCase);
        foreach (var header in ctx.Request.Headers)
        {
            received[header.Key] = header.Value.ToString();
        }

        return ctx.Response.WriteAsJsonAsync(new { receivedHeaders = received });
    }

    private bool ValidateV1Signature(HttpRequest request)
    {
        string? clientId = request.Headers["X-Client-Id"].FirstOrDefault();
        string? tsRaw = request.Headers["X-Timestamp-Ms"].FirstOrDefault();
        string? sign = request.Headers["X-Sign-V1"].FirstOrDefault();

        if (string.IsNullOrWhiteSpace(clientId) ||
            string.IsNullOrWhiteSpace(tsRaw) ||
            string.IsNullOrWhiteSpace(sign) ||
            !ValidateTimestampWindow(tsRaw))
        {
            return false;
        }

        string expected = ComputeHmacHex(_options.V1Secret, $"{clientId}|{tsRaw}");
        return CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(expected), Encoding.UTF8.GetBytes(sign));
    }

    private bool ValidateTimestampWindow(string tsRaw)
    {
        if (!long.TryParse(tsRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out long tsMs))
        {
            return false;
        }

        long nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        return Math.Abs(nowMs - tsMs) <= _options.SignatureWindow.TotalMilliseconds;
    }

    private static string ComputeHmacHex(string secret, string message)
    {
        byte[] keyBytes = Encoding.UTF8.GetBytes(secret);
        byte[] msgBytes = Encoding.UTF8.GetBytes(message);
        byte[] mac = HMACSHA256.HashData(keyBytes, msgBytes);
        return Convert.ToHexStringLower(mac);
    }

    private static byte[] CreateDeterministicPayload(string seed, int size)
    {
        byte[] payload = new byte[size];
        byte[] seedBytes = SHA256.HashData(Encoding.UTF8.GetBytes(seed));
        for (int i = 0; i < payload.Length; i++)
        {
            payload[i] = (byte)(seedBytes[i % seedBytes.Length] ^ (byte)(i * 31));
        }

        return payload;
    }
}
