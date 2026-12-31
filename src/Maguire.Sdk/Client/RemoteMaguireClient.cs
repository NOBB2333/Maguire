using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;

namespace Maguire.Sdk.Client;

/// <summary>
/// Options configuring <see cref="RemoteMaguireClient"/>.
/// </summary>
public sealed class RemoteMaguireClientOptions
{
    /// <summary>
    /// Gets or sets the base HTTP URI of the Maguire Host Open Control API (e.g., <c>http://127.0.0.1:8080</c>).
    /// </summary>
    public required Uri BaseAddress { get; init; }

    /// <summary>
    /// Gets or sets the Bearer token sent in the <c>Authorization</c> header.
    /// </summary>
    public string? BearerToken { get; init; }

    /// <summary>
    /// Gets or sets the API key sent in <c>X-Maguire-Api-Key</c> when <see cref="BearerToken"/> is not used.
    /// </summary>
    public string? ApiKey { get; init; }

    /// <summary>
    /// Gets or sets the HTTP request timeout (defaults to 60 seconds).
    /// </summary>
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(60);
}

/// <summary>
/// Exception thrown when a <c>/v1/*</c> Open Control HTTP request fails with a non-success status code.
/// </summary>
public sealed class MaguireApiException : HttpRequestException
{
    /// <summary>
    /// Initializes a new <see cref="MaguireApiException"/>.
    /// </summary>
    public MaguireApiException(HttpStatusCode statusCode, string message, string? responseBody = null)
        : base(message, null, statusCode)
    {
        ResponseBody = responseBody;
    }

    /// <summary>
    /// Gets the raw RFC 9457 <c>ProblemDetails</c> or error response body, when available.
    /// </summary>
    public string? ResponseBody { get; }
}

/// <summary>
/// Server-Sent Event frame emitted by <c>GET /v1/runs/{id}/events</c>.
/// </summary>
/// <param name="EventSeq">Monotonic event sequence ID from <c>id:</c>.</param>
/// <param name="EventType">Event name from <c>event:</c>.</param>
/// <param name="DataJson">Raw UTF-8 JSON payload from <c>data:</c>.</param>
public sealed record RemoteRunSseEvent(
    long? EventSeq,
    string EventType,
    string DataJson);

/// <summary>
/// Remote Spider operation metadata returned by <c>GET /v1/spiders/{id}/operations</c>.
/// </summary>
public sealed record RemoteSpiderOperation(
    string OperationId,
    string InputType,
    string OutputType,
    bool HasTypedInput,
    bool HasTypedOutput,
    bool IsOpenApi,
    bool IsRetryable,
    string? Description);

/// <summary>
/// Remote Spider capabilities response returned by <c>GET /v1/spiders/{id}/operations</c>.
/// </summary>
public sealed record RemoteSpiderOperationsResponse(
    string SpiderId,
    string ActivePackageId,
    string ActiveVersion,
    string ContentHash,
    IReadOnlyList<RemoteSpiderOperation> Operations,
    IReadOnlyList<string> HandlerIds);

/// <summary>
/// Remote invocation response returned by <c>POST /v1/spiders/{id}/operations/{operation}/invoke</c>
/// and <c>GET /v1/invocations/{id}</c>.
/// </summary>
public sealed record RemoteInvocationResponse(
    string InvocationId,
    string RunId,
    string RootTaskId,
    string SpiderId,
    string OperationId,
    string? BusinessKey,
    string State,
    string StatusUrl,
    JsonElement? Result = null,
    string? ResultRef = null,
    string? ErrorCategory = null,
    string? ErrorMessage = null,
    DateTimeOffset? CreatedAtUtc = null);

/// <summary>
/// Remote Run lifecycle record returned by <c>/v1/runs</c> endpoints.
/// </summary>
public sealed record RemoteRunRecord(
    string RunId,
    string TenantId,
    string SolutionId,
    string SpiderId,
    string PackageId,
    string SpiderVersion,
    string ContentHash,
    string State,
    string? PauseMode,
    long Generation,
    long CommandRevision,
    bool IsInputSealed,
    long DiscoveredCount,
    long DuplicateCount,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    DateTimeOffset? StartedAtUtc = null,
    DateTimeOffset? TerminalAtUtc = null,
    string? SourceKind = null,
    string? PlanId = null,
    RemoteRunRoutingPolicy? RoutingPolicy = null);

/// <summary>
/// Remote paged result slice returned by <c>GET /v1/runs/{id}/results</c>.
/// </summary>
public sealed record RemoteCommittedResultItem(
    string ResultId,
    string RunId,
    string TaskId,
    string? BusinessKey,
    string SchemaId,
    JsonElement Payload,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Remote paged response returned by <c>GET /v1/runs/{id}/results</c>.
/// </summary>
public sealed record RemoteResultsPage(
    IReadOnlyList<RemoteCommittedResultItem> Items,
    string? NextCursor,
    bool HasMore);

/// <summary>
/// Remote Task attempt item returned by <c>GET /v1/tasks/{id}/attempts</c>.
/// </summary>
public sealed record RemoteTaskAttemptItem(
    string TaskId,
    long AttemptEpoch,
    string RunId,
    string WorkerId,
    long WorkerIncarnation,
    string? Outcome,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset ClaimedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    double? QueueWaitMs = null,
    double? QuotaWaitMs = null,
    double? HttpMs = null,
    double? PlaywrightMs = null,
    double? DownloadMs = null,
    double? ParseMs = null,
    double? CommitMs = null,
    int? HttpStatusCode = null,
    long? ResponseBytes = null);

/// <summary>
/// Remote Task replay receipt returned by <c>POST /v1/tasks/{id}/replay</c>.
/// </summary>
public sealed record RemoteTaskReplayResult(
    string TaskId,
    string RunId,
    string PreviousState,
    string CurrentState,
    long CurrentEpoch,
    bool RunReopened);

/// <summary>
/// Pure-BCL HTTP/JSON/SSE remote client implementing <see cref="IRuntimeClient"/> and the full
/// <c>/v1</c> Open Control protocol without any Platform or database dependency
/// (<c>TECHNICAL-SPEC.md</c> §13.1, <c>09-OPERATION-API.md</c>, <c>ADR-0006</c>).
/// </summary>
public sealed class RemoteMaguireClient : IRuntimeClient, IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    private readonly HttpClient _http;
    private readonly bool _ownsHttpClient;
    private readonly RemoteMaguireClientOptions _options;

    /// <summary>
    /// Initializes a new <see cref="RemoteMaguireClient"/> owning an internal <see cref="HttpClient"/>.
    /// </summary>
    public RemoteMaguireClient(RemoteMaguireClientOptions options)
        : this(new HttpClient(), ownsHttpClient: true, options)
    {
    }

    /// <summary>
    /// Initializes a new <see cref="RemoteMaguireClient"/> using an externally supplied <see cref="HttpClient"/>.
    /// </summary>
    public RemoteMaguireClient(HttpClient httpClient, RemoteMaguireClientOptions options)
        : this(httpClient, ownsHttpClient: false, options)
    {
    }

    private RemoteMaguireClient(HttpClient httpClient, bool ownsHttpClient, RemoteMaguireClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.BaseAddress);

        _http = httpClient;
        _ownsHttpClient = ownsHttpClient;
        _options = options;

        if (_http.BaseAddress is null)
        {
            _http.BaseAddress = options.BaseAddress;
        }

        if (_ownsHttpClient)
        {
            _http.Timeout = options.Timeout;
        }
    }

    /// <inheritdoc />
    public async ValueTask<InvocationStatus> InvokeOperationAsync(InvocationRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        using JsonDocument inputDoc = request.InputUtf8Json.IsEmpty
            ? JsonDocument.Parse("{}")
            : JsonDocument.Parse(request.InputUtf8Json);

        RemoteInvocationResponse response = await InvokeAsync(
            request.SpiderId.Value,
            request.OperationId,
            inputDoc.RootElement,
            request.BusinessKey,
            request.WaitTimeout.HasValue ? (int)request.WaitTimeout.Value.TotalMilliseconds : null,
            request.IdempotencyKey,
            request.SolutionId.Value,
            request.TenantId.Value,
            ct).ConfigureAwait(false);

        return ToInvocationStatus(response);
    }

    /// <inheritdoc />
    public async ValueTask<InvocationStatus?> GetInvocationAsync(InvocationId invocationId, CancellationToken ct = default)
    {
        RemoteInvocationResponse? response = await GetInvocationRawAsync(invocationId.ToString(), ct).ConfigureAwait(false);
        return response is null ? null : ToInvocationStatus(response);
    }

    /// <inheritdoc />
    public async ValueTask<RunProgressSnapshot?> GetRunProgressAsync(RunId runId, CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/runs/{runId}/progress");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        JsonElement root = doc.RootElement;

        return new RunProgressSnapshot(
            RunId.Parse(root.GetProperty("runId").GetString()!, CultureInfo.InvariantCulture),
            Enum.Parse<RunState>(root.GetProperty("state").GetString()!, ignoreCase: true),
            root.GetProperty("discovered").GetInt64(),
            root.GetProperty("admitted").GetInt64(),
            root.GetProperty("duplicate").GetInt64(),
            root.GetProperty("ready").GetInt64(),
            root.GetProperty("leased").GetInt64(),
            root.GetProperty("running").GetInt64(),
            root.GetProperty("retryWait").GetInt64(),
            root.GetProperty("succeeded").GetInt64(),
            root.GetProperty("dead").GetInt64(),
            root.GetProperty("cancelled").GetInt64(),
            root.GetProperty("unexpanded").GetInt64(),
            root.GetProperty("transferPending").GetInt64(),
            root.GetProperty("isInputSealed").GetBoolean(),
            root.TryGetProperty("oldestWaitingMs", out JsonElement ow) && ow.ValueKind == JsonValueKind.Number
                ? TimeSpan.FromMilliseconds(ow.GetDouble())
                : null,
            root.TryGetProperty("throughputPerSecond", out JsonElement tps) && tps.ValueKind == JsonValueKind.Number
                ? tps.GetDouble()
                : null);
    }

    /// <summary>
    /// Queries <c>GET /v1/capabilities</c> and returns the parsed JSON document.
    /// </summary>
    public async ValueTask<JsonElement> GetCapabilitiesAsync(CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, "/v1/capabilities");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return doc.RootElement.Clone();
    }

    /// <summary>
    /// Queries <c>GET /v1/spiders</c>.
    /// </summary>
    public async ValueTask<JsonElement> ListSpidersAsync(string? packageId = null, CancellationToken ct = default)
    {
        string path = string.IsNullOrWhiteSpace(packageId)
            ? "/v1/spiders"
            : $"/v1/spiders?packageId={Uri.EscapeDataString(packageId)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return doc.RootElement.Clone();
    }

    /// <summary>
    /// Queries <c>GET /v1/spiders/{id}/operations</c>.
    /// </summary>
    public async ValueTask<RemoteSpiderOperationsResponse> GetSpiderOperationsAsync(
        string spiderId,
        string? version = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spiderId);
        string path = string.IsNullOrWhiteSpace(version)
            ? $"/v1/spiders/{Uri.EscapeDataString(spiderId)}/operations"
            : $"/v1/spiders/{Uri.EscapeDataString(spiderId)}/operations?version={Uri.EscapeDataString(version)}";

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteSpiderOperationsResponse>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Invokes <c>POST /v1/spiders/{id}/operations/{operation}/invoke</c>.
    /// </summary>
    public async ValueTask<RemoteInvocationResponse> InvokeAsync(
        string spiderId,
        string operationId,
        object input,
        string? businessKey = null,
        int? waitTimeoutMs = null,
        string? idempotencyKey = null,
        string? solutionId = null,
        string? tenantId = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spiderId);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        string path = $"/v1/spiders/{Uri.EscapeDataString(spiderId)}/operations/{Uri.EscapeDataString(operationId)}/invoke";
        object payload = new
        {
            input,
            businessKey,
            waitTimeoutMs,
            solutionId,
            tenantId,
            idempotencyKey,
        };

        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, path, payload, idempotencyKey);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteInvocationResponse>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries <c>GET /v1/invocations/{id}</c>.
    /// </summary>
    public async ValueTask<RemoteInvocationResponse?> GetInvocationRawAsync(string invocationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(invocationId);
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/invocations/{Uri.EscapeDataString(invocationId)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemoteInvocationResponse>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Creates a durable Run via <c>POST /v1/runs</c>.
    /// </summary>
    public ValueTask<RemoteRunRecord> CreateRunAsync(
        string spiderId,
        bool sealInput = false,
        string? solutionId = null,
        string? idempotencyKey = null,
        CancellationToken ct = default) =>
        CreateRunAsync(spiderId, sealInput, solutionId, idempotencyKey, sourceKind: null, planId: null, ct);

    /// <summary>
    /// Creates a durable Run via <c>POST /v1/runs</c> with optional <paramref name="sourceKind"/> and <paramref name="planId"/> (<c>F02</c>).
    /// </summary>
    public ValueTask<RemoteRunRecord> CreateRunAsync(
        string spiderId,
        bool sealInput,
        string? solutionId,
        string? idempotencyKey,
        string? sourceKind,
        string? planId,
        CancellationToken ct = default) =>
        CreateRunAsync(spiderId, sealInput, solutionId, idempotencyKey, sourceKind, planId, routingPolicy: null, ct);

    /// <summary>
    /// Creates a durable Run via <c>POST /v1/runs</c> with optional <paramref name="sourceKind"/>, <paramref name="planId"/>, and <paramref name="routingPolicy"/>.
    /// </summary>
    public async ValueTask<RemoteRunRecord> CreateRunAsync(
        string spiderId,
        bool sealInput,
        string? solutionId,
        string? idempotencyKey,
        string? sourceKind,
        string? planId,
        RemoteRunRoutingPolicy? routingPolicy,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spiderId);
        object payload = new
        {
            spiderId,
            solutionId,
            sealInput,
            idempotencyKey,
            sourceKind,
            planId,
            routingPolicy,
        };

        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, "/v1/runs", payload, idempotencyKey);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteRunRecord>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Dynamically updates a Run's distributed worker routing policy via <c>PATCH /v1/runs/{id}/routing</c>.
    /// </summary>
    public async ValueTask<RemoteUpdateRunRoutingResult> UpdateRunRoutingAsync(
        RunId runId,
        RemoteRunRoutingPolicy policy,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        using HttpRequestMessage req = CreateJsonRequest(
            HttpMethod.Patch,
            $"/v1/runs/{runId}/routing",
            policy);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteUpdateRunRoutingResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Submits a batch of tasks to an existing Run via <c>POST /v1/runs/{id}/tasks</c>.
    /// </summary>
    public async ValueTask<JsonElement> SubmitTasksAsync(
        RunId runId,
        IReadOnlyList<object> tasks,
        bool seal = false,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        object payload = new { tasks, seal };
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, $"/v1/runs/{runId}/tasks", payload);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return doc.RootElement.Clone();
    }

    /// <summary>
    /// Pauses a Run via <c>POST /v1/runs/{id}/pause</c>.
    /// </summary>
    public async ValueTask<JsonElement> PauseRunAsync(
        RunId runId,
        PauseMode mode = PauseMode.Drain,
        long? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        object payload = new { mode = mode.ToString(), expectedRevision, idempotencyKey };
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, $"/v1/runs/{runId}/pause", payload, idempotencyKey);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return doc.RootElement.Clone();
    }

    /// <summary>
    /// Resumes a paused Run via <c>POST /v1/runs/{id}/resume</c>.
    /// </summary>
    public async ValueTask<JsonElement> ResumeRunAsync(
        RunId runId,
        long? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        object payload = new { expectedRevision, idempotencyKey };
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, $"/v1/runs/{runId}/resume", payload, idempotencyKey);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return doc.RootElement.Clone();
    }

    /// <summary>
    /// Cancels a Run via <c>POST /v1/runs/{id}/cancel</c>.
    /// </summary>
    public async ValueTask<JsonElement> CancelRunAsync(
        RunId runId,
        long? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        object payload = new { expectedRevision, idempotencyKey };
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, $"/v1/runs/{runId}/cancel", payload, idempotencyKey);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return doc.RootElement.Clone();
    }

    /// <summary>
    /// Queries a Run via <c>GET /v1/runs/{id}</c>.
    /// </summary>
    public async ValueTask<RemoteRunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/runs/{runId}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemoteRunRecord>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Queries keyset-paged results for <paramref name="runId"/> via <c>GET /v1/runs/{id}/results</c>.
    /// </summary>
    public async ValueTask<RemoteResultsPage> QueryRunResultsAsync(
        RunId runId,
        string? businessKey = null,
        string? cursor = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        List<string> query = [$"limit={limit.ToString(CultureInfo.InvariantCulture)}"];
        if (!string.IsNullOrWhiteSpace(businessKey))
        {
            query.Add($"businessKey={Uri.EscapeDataString(businessKey)}");
        }

        if (!string.IsNullOrWhiteSpace(cursor))
        {
            query.Add($"cursor={Uri.EscapeDataString(cursor)}");
        }

        string path = $"/v1/runs/{runId}/results?{string.Join('&', query)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteResultsPage>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries all recorded execution attempts for <paramref name="taskId"/> via <c>GET /v1/tasks/{id}/attempts</c>.
    /// </summary>
    public async ValueTask<IReadOnlyList<RemoteTaskAttemptItem>> GetTaskAttemptsAsync(
        GlobalTaskId taskId,
        CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/tasks/{taskId}/attempts");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteTaskAttemptItem[]>(
            doc.RootElement.GetProperty("items").GetRawText(),
            JsonOptions) ?? [];
    }

    /// <summary>
    /// Replays a failed/cancelled Task via <c>POST /v1/tasks/{id}/replay</c>.
    /// </summary>
    public async ValueTask<RemoteTaskReplayResult> ReplayTaskAsync(
        GlobalTaskId taskId,
        string? reason = null,
        CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, $"/v1/tasks/{taskId}/replay", new { reason });
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteTaskReplayResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Streams Server-Sent Events from <c>GET /v1/runs/{id}/events</c> with optional <c>Last-Event-ID</c> resume (<c>R14</c>).
    /// </summary>
    public async IAsyncEnumerable<RemoteRunSseEvent> StreamRunEventsAsync(
        RunId runId,
        long? lastEventId = null,
        bool once = false,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        string path = once ? $"/v1/runs/{runId}/events?once=true" : $"/v1/runs/{runId}/events";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        req.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("text/event-stream"));
        if (lastEventId.HasValue)
        {
            req.Headers.TryAddWithoutValidation("Last-Event-ID", lastEventId.Value.ToString(CultureInfo.InvariantCulture));
        }

        using HttpResponseMessage resp = await _http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct)
            .ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);

        await using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using StreamReader reader = new(stream, Encoding.UTF8);

        long? currentId = null;
        string currentEvent = "message";
        StringBuilder dataBuilder = new();

        while (!ct.IsCancellationRequested)
        {
            string? line = await reader.ReadLineAsync(ct).ConfigureAwait(false);
            if (line is null)
            {
                if (dataBuilder.Length > 0)
                {
                    yield return new RemoteRunSseEvent(currentId, currentEvent, dataBuilder.ToString());
                }

                yield break;
            }

            if (line.Length == 0)
            {
                if (dataBuilder.Length > 0)
                {
                    yield return new RemoteRunSseEvent(currentId, currentEvent, dataBuilder.ToString());
                    dataBuilder.Clear();
                    currentId = null;
                    currentEvent = "message";
                }

                continue;
            }

            if (line.StartsWith(':'))
            {
                continue;
            }

            if (line.StartsWith("id:", StringComparison.Ordinal))
            {
                string raw = line[3..].Trim();
                currentId = long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out long parsed)
                    ? parsed
                    : null;
            }
            else if (line.StartsWith("event:", StringComparison.Ordinal))
            {
                currentEvent = line[6..].Trim();
            }
            else if (line.StartsWith("data:", StringComparison.Ordinal))
            {
                if (dataBuilder.Length > 0)
                {
                    dataBuilder.Append('\n');
                }

                dataBuilder.Append(line[5..].TrimStart());
            }
        }
    }

    /// <summary>
    /// Encrypts and persists a tenant-scoped secret reference via <c>PUT /v1/secrets/{secretRef}</c> (<c>P0-3</c>).
    /// </summary>
    public async ValueTask PutSecretAsync(
        string tenantId,
        string secretRef,
        string secretValue,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(secretRef);
        ArgumentException.ThrowIfNullOrEmpty(secretValue);

        using HttpRequestMessage req = CreateJsonRequest(
            HttpMethod.Put,
            $"/v1/secrets/{Uri.EscapeDataString(secretRef.Trim())}",
            new { tenantId = tenantId.Trim(), value = secretValue });
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Queries the cursor-paginated global Run catalog via <c>GET /v1/runs</c> (<c>F01</c>).
    /// </summary>
    public async ValueTask<RemoteRunsCatalogPage> QueryRunsAsync(
        string? tenantId = null,
        string? spiderId = null,
        string? spiderVersion = null,
        IReadOnlyList<string>? states = null,
        string? sourceKind = null,
        string? planId = null,
        DateTimeOffset? createdFromUtc = null,
        DateTimeOffset? createdToUtc = null,
        string? cursor = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        List<string> query = [$"limit={limit.ToString(CultureInfo.InvariantCulture)}"];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "spiderId", spiderId);
        AddQueryParam(query, "spiderVersion", spiderVersion);
        if (states is { Count: > 0 })
        {
            AddQueryParam(query, "state", string.Join(',', states));
        }

        AddQueryParam(query, "sourceKind", sourceKind);
        AddQueryParam(query, "planId", planId);
        AddQueryParam(query, "createdFromUtc", createdFromUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        AddQueryParam(query, "createdToUtc", createdToUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        AddQueryParam(query, "cursor", cursor);

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/runs?{string.Join('&', query)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteRunsCatalogPage>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries range-wide Run summary rollups via <c>GET /v1/runs/summary</c> (<c>F01</c>).
    /// </summary>
    public async ValueTask<RemoteRunsSummary> GetRunsSummaryAsync(
        string? tenantId = null,
        string? spiderId = null,
        string? spiderVersion = null,
        IReadOnlyList<string>? states = null,
        string? sourceKind = null,
        string? planId = null,
        DateTimeOffset? createdFromUtc = null,
        DateTimeOffset? createdToUtc = null,
        IReadOnlyList<string>? spiderIds = null,
        CancellationToken ct = default)
    {
        List<string> query = [];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "spiderId", spiderId);
        AddQueryParam(query, "spiderVersion", spiderVersion);
        if (states is { Count: > 0 })
        {
            AddQueryParam(query, "state", string.Join(',', states));
        }

        AddQueryParam(query, "sourceKind", sourceKind);
        AddQueryParam(query, "planId", planId);
        AddQueryParam(query, "createdFromUtc", createdFromUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        AddQueryParam(query, "createdToUtc", createdToUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        if (spiderIds is { Count: > 0 })
        {
            AddQueryParam(query, "spiderIds", string.Join(',', spiderIds));
        }

        string path = query.Count == 0 ? "/v1/runs/summary" : $"/v1/runs/summary?{string.Join('&', query)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteRunsSummary>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries current or historical failures via <c>GET /v1/failures</c> (<c>F01</c>).
    /// </summary>
    public async ValueTask<RemoteFailuresCatalogPage> QueryFailuresAsync(
        string mode = "current",
        string? tenantId = null,
        string? runId = null,
        string? spiderId = null,
        string? businessKey = null,
        string? eventKind = null,
        DateTimeOffset? fromUtc = null,
        DateTimeOffset? toUtc = null,
        string? cursor = null,
        int limit = 50,
        bool includeSummary = true,
        CancellationToken ct = default)
    {
        List<string> query =
        [
            $"mode={Uri.EscapeDataString(mode)}",
            $"limit={limit.ToString(CultureInfo.InvariantCulture)}",
            $"includeSummary={(includeSummary ? "true" : "false")}",
        ];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "runId", runId);
        AddQueryParam(query, "spiderId", spiderId);
        AddQueryParam(query, "businessKey", businessKey);
        AddQueryParam(query, "eventKind", eventKind);
        AddQueryParam(query, "fromUtc", fromUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        AddQueryParam(query, "toUtc", toUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        AddQueryParam(query, "cursor", cursor);

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/failures?{string.Join('&', query)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteFailuresCatalogPage>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries scheduled trigger plans via <c>GET /v1/plans</c> (<c>F02</c>).
    /// </summary>
    public async ValueTask<RemotePlansCatalogPage> QueryPlansAsync(
        string? tenantId = null,
        string? spiderId = null,
        bool? enabled = null,
        string? cursor = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        List<string> query = [$"limit={limit.ToString(CultureInfo.InvariantCulture)}"];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "spiderId", spiderId);
        if (enabled.HasValue)
        {
            query.Add($"enabled={(enabled.Value ? "true" : "false")}");
        }

        AddQueryParam(query, "cursor", cursor);

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/plans?{string.Join('&', query)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemotePlansCatalogPage>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries execution decisions for <paramref name="planId"/> via <c>GET /v1/plans/{id}/executions</c> (<c>F02</c>).
    /// </summary>
    public async ValueTask<RemotePlanExecutionsPage> GetPlanExecutionsAsync(
        string planId,
        DateTimeOffset? fromUtc = null,
        DateTimeOffset? toUtc = null,
        string? cursor = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        List<string> query = [$"limit={limit.ToString(CultureInfo.InvariantCulture)}"];
        AddQueryParam(query, "fromUtc", fromUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        AddQueryParam(query, "toUtc", toUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        AddQueryParam(query, "cursor", cursor);

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/plans/{Uri.EscapeDataString(planId.Trim())}/executions?{string.Join('&', query)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemotePlanExecutionsPage>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries the read-only resource, quota, stage, waiter, and browser session snapshot via <c>GET /v1/resources/snapshot</c> (<c>F03</c>).
    /// </summary>
    public async ValueTask<RemoteResourcesSnapshot> GetResourcesSnapshotAsync(
        string? scope = null,
        string? scopeId = null,
        string? tenantId = null,
        string? workerId = null,
        string? runId = null,
        string? stage = null,
        CancellationToken ct = default)
    {
        List<string> query = [];
        AddQueryParam(query, "scope", scope);
        AddQueryParam(query, "scopeId", scopeId);
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "workerId", workerId);
        AddQueryParam(query, "runId", runId);
        AddQueryParam(query, "stage", stage);

        string path = query.Count == 0 ? "/v1/resources/snapshot" : $"/v1/resources/snapshot?{string.Join('&', query)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteResourcesSnapshot>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries reported worker activity, plugin diagnostics, and resource samples via <c>GET /v1/workers/{id}/activity</c> (<c>F04</c>).
    /// </summary>
    public async ValueTask<RemoteWorkerActivityResponse?> GetWorkerActivityAsync(
        string workerId,
        string? stage = null,
        string? spiderId = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workerId);
        List<string> query = [];
        AddQueryParam(query, "stage", stage);
        AddQueryParam(query, "spiderId", spiderId);
        string suffix = query.Count == 0 ? string.Empty : $"?{string.Join('&', query)}";

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/workers/{Uri.EscapeDataString(workerId.Trim())}/activity{suffix}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemoteWorkerActivityResponse>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Queries workers currently reporting activity for <paramref name="runId"/> via <c>GET /v1/runs/{id}/workers</c> (<c>F04</c>).
    /// </summary>
    public async ValueTask<RemoteRunWorkersResponse> GetRunWorkersAsync(
        RunId runId,
        string? stage = null,
        string? spiderId = null,
        CancellationToken ct = default)
    {
        List<string> query = [];
        AddQueryParam(query, "stage", stage);
        AddQueryParam(query, "spiderId", spiderId);
        string suffix = query.Count == 0 ? string.Empty : $"?{string.Join('&', query)}";

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/runs/{runId}/workers{suffix}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteRunWorkersResponse>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries sanitized committed asset references for <paramref name="runId"/> via <c>GET /v1/runs/{id}/assets</c> (<c>F05</c>).
    /// </summary>
    public async ValueTask<RemoteRunAssetsPage> GetRunAssetsAsync(
        RunId runId,
        string? cursor = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        List<string> query = [$"limit={limit.ToString(CultureInfo.InvariantCulture)}"];
        AddQueryParam(query, "cursor", cursor);

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/runs/{runId}/assets?{string.Join('&', query)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteRunAssetsPage>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Opens a re-authenticated streaming read for a Run asset via <c>GET /v1/runs/{id}/assets/{referenceId}/content</c> (<c>F05</c>).
    /// </summary>
    public async ValueTask<RemoteAssetContentStream?> OpenRunAssetContentAsync(
        RunId runId,
        long referenceId,
        CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(
            HttpMethod.Get,
            $"/v1/runs/{runId}/assets/{referenceId.ToString(CultureInfo.InvariantCulture)}/content");
        HttpResponseMessage resp = await _http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct)
            .ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            resp.Dispose();
            return null;
        }

        try
        {
            await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
            Stream contentStream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
            string contentType = resp.Content.Headers.ContentType?.MediaType ?? "application/octet-stream";
            string? fileName = resp.Content.Headers.ContentDisposition?.FileNameStar
                ?? resp.Content.Headers.ContentDisposition?.FileName?.Trim('"');
            return new RemoteAssetContentStream(
                resp,
                contentStream,
                contentType,
                fileName,
                resp.Content.Headers.ContentLength);
        }
        catch
        {
            resp.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Streams a <c>.spider</c> archive directly to <c>POST /v1/packages/uploads</c> (<c>F06</c>).
    /// Defaults to <paramref name="activate"/> = <see langword="false"/> so activation remains explicit.
    /// </summary>
    public async ValueTask<RemoteSpiderVersionInfo> UploadSpiderPackageAsync(
        Stream packageStream,
        string fileName = "package.spider",
        bool activate = false,
        string? activationMode = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(packageStream);
        string safeFileName = string.IsNullOrWhiteSpace(fileName) ? "package.spider" : Path.GetFileName(fileName);
        List<string> query = [$"activate={(activate ? "true" : "false")}"];
        AddQueryParam(query, "activationMode", activationMode);

        using MultipartFormDataContent form = new();
        StreamContent fileContent = new(packageStream);
        fileContent.Headers.ContentType = new MediaTypeHeaderValue("application/octet-stream");
        form.Add(fileContent, "file", safeFileName);

        using HttpRequestMessage req = CreateRequest(HttpMethod.Post, $"/v1/packages/uploads?{string.Join('&', query)}");
        req.Content = form;
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteSpiderVersionInfo>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries captured HTTP/HTTPS exchange summaries for a Run via <c>GET /v1/runs/{runId}/requests</c> (Schema V13).
    /// </summary>
    public async ValueTask<RemoteRunRequestsPage> GetRunRequestsAsync(
        RunId runId,
        string? statusClass = null,
        int? statusCode = null,
        string? method = null,
        string? workerId = null,
        string? taskId = null,
        string? q = null,
        int? limit = null,
        int? offset = null,
        CancellationToken ct = default)
    {
        List<string> query = [];
        AddQueryParam(query, "statusClass", statusClass);
        if (statusCode.HasValue)
        {
            query.Add($"statusCode={statusCode.Value.ToString(CultureInfo.InvariantCulture)}");
        }

        AddQueryParam(query, "method", method);
        AddQueryParam(query, "workerId", workerId);
        AddQueryParam(query, "taskId", taskId);
        AddQueryParam(query, "q", q);
        if (limit.HasValue)
        {
            query.Add($"limit={limit.Value.ToString(CultureInfo.InvariantCulture)}");
        }

        if (offset.HasValue)
        {
            query.Add($"offset={offset.Value.ToString(CultureInfo.InvariantCulture)}");
        }

        string path = query.Count == 0
            ? $"/v1/runs/{runId}/requests"
            : $"/v1/runs/{runId}/requests?{string.Join('&', query)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteRunRequestsPage>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries all captured HTTP/HTTPS exchanges for a Task via <c>GET /v1/tasks/{taskId}/requests</c> (Schema V13).
    /// </summary>
    public async ValueTask<IReadOnlyList<RemoteHttpExchangeDetail>> GetTaskRequestsAsync(
        GlobalTaskId taskId,
        CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/tasks/{taskId}/requests");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<List<RemoteHttpExchangeDetail>>(resp, ct).ConfigureAwait(false)) ?? [];
    }

    /// <summary>
    /// Retrieves full HTTP/HTTPS exchange detail via <c>GET /v1/requests/{exchangeId}</c> (Schema V13).
    /// </summary>
    public async ValueTask<RemoteHttpExchangeDetail?> GetRequestDetailAsync(
        long exchangeId,
        CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/requests/{exchangeId.ToString(CultureInfo.InvariantCulture)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemoteHttpExchangeDetail>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Lists registered per-schema datasets via <c>GET /v1/datasets</c> (Schema V13).
    /// </summary>
    public async ValueTask<IReadOnlyList<RemoteDatasetRegistryEntry>> ListDatasetsAsync(
        string? tenantId = null,
        CancellationToken ct = default)
    {
        RemoteDatasetsOverviewResponse overview = await GetDatasetsOverviewAsync(tenantId, spiderId: null, packageId: null, ct).ConfigureAwait(false);
        return overview.Items;
    }

    /// <summary>
    /// Queries physical database overview metadata and registered per-schema datasets via <c>GET /v1/datasets</c> (Schema V13).
    /// </summary>
    public async ValueTask<RemoteDatasetsOverviewResponse> GetDatasetsOverviewAsync(
        string? tenantId = null,
        string? spiderId = null,
        string? packageId = null,
        CancellationToken ct = default)
    {
        List<string> query = [];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "spiderId", spiderId);
        AddQueryParam(query, "packageId", packageId);
        string path = query.Count == 0 ? "/v1/datasets" : $"/v1/datasets?{string.Join('&', query)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);

        await using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        if (doc.RootElement.ValueKind == JsonValueKind.Array)
        {
            List<RemoteDatasetRegistryEntry> legacyItems = JsonSerializer.Deserialize<List<RemoteDatasetRegistryEntry>>(doc.RootElement.GetRawText(), JsonOptions) ?? [];
            return new RemoteDatasetsOverviewResponse(legacyItems, Database: null);
        }

        RemoteDatasetsOverviewResponse? overview = JsonSerializer.Deserialize<RemoteDatasetsOverviewResponse>(doc.RootElement.GetRawText(), JsonOptions);
        return overview ?? new RemoteDatasetsOverviewResponse([], Database: null);
    }

    /// <summary>
    /// Exports the real-time physical data dictionary via <c>GET /v1/datasets/dictionary</c> (Schema V13).
    /// </summary>
    public async ValueTask<string> ExportDatasetDictionaryAsync(
        string? spiderId = null,
        string? packageId = null,
        string? schemaId = null,
        string format = "markdown",
        string? tenantId = null,
        CancellationToken ct = default)
    {
        List<string> query = [$"format={Uri.EscapeDataString(string.IsNullOrWhiteSpace(format) ? "markdown" : format.Trim())}"];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "spiderId", spiderId);
        AddQueryParam(query, "packageId", packageId);
        AddQueryParam(query, "schemaId", schemaId);

        string path = $"/v1/datasets/dictionary?{string.Join('&', query)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Queries records from a per-schema physical dataset table via <c>GET /v1/datasets/{schemaId}/records</c> (Schema V13).
    /// </summary>
    public async ValueTask<RemoteDatasetRecordsPage?> GetDatasetRecordsAsync(
        string schemaId,
        string? tenantId = null,
        string? runId = null,
        string? businessKey = null,
        bool latestOnly = true,
        string? q = null,
        int? limit = null,
        int? offset = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaId);
        List<string> query = [$"latestOnly={(latestOnly ? "true" : "false")}"];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "runId", runId);
        AddQueryParam(query, "businessKey", businessKey);
        AddQueryParam(query, "q", q);
        if (limit.HasValue)
        {
            query.Add($"limit={limit.Value.ToString(CultureInfo.InvariantCulture)}");
        }

        if (offset.HasValue)
        {
            query.Add($"offset={offset.Value.ToString(CultureInfo.InvariantCulture)}");
        }

        string path = $"/v1/datasets/{Uri.EscapeDataString(schemaId)}/records?{string.Join('&', query)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemoteDatasetRecordsPage>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Lists embedded documentation files for a specific Spider package version via
    /// <c>GET /v1/spiders/{packageId}/versions/{version}/docs</c>.
    /// </summary>
    public async ValueTask<RemotePackageDocsResponse?> GetPackageDocsAsync(
        string packageId,
        string version,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(packageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);
        string path = $"/v1/spiders/{Uri.EscapeDataString(packageId)}/versions/{Uri.EscapeDataString(version)}/docs";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemotePackageDocsResponse>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Downloads an embedded documentation file for a specific Spider package version via
    /// <c>GET /v1/spiders/{packageId}/versions/{version}/docs/file?path=...</c>.
    /// </summary>
    public async ValueTask<RemotePackageDocFileContent?> GetPackageDocFileAsync(
        string packageId,
        string version,
        string docPath,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(packageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);
        ArgumentException.ThrowIfNullOrWhiteSpace(docPath);
        string path = $"/v1/spiders/{Uri.EscapeDataString(packageId)}/versions/{Uri.EscapeDataString(version)}/docs/file?path={Uri.EscapeDataString(docPath)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        byte[] bytes = await resp.Content.ReadAsByteArrayAsync(ct).ConfigureAwait(false);
        string contentType = resp.Content.Headers.ContentType?.ToString() ?? "application/octet-stream";
        return new RemotePackageDocFileContent(docPath, contentType, bytes);
    }

    /// <summary>
    /// Streams a dataset export in CSV or JSONL format via <c>GET /v1/datasets/{schemaId}/export</c> (Schema V13).
    /// </summary>
    public async ValueTask<string> ExportDatasetAsync(
        string schemaId,
        string format = "csv",
        string? tenantId = null,
        string? runId = null,
        string? businessKey = null,
        bool latestOnly = true,
        string? q = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaId);
        List<string> query =
        [
            $"format={Uri.EscapeDataString(format)}",
            $"latestOnly={(latestOnly ? "true" : "false")}",
        ];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "runId", runId);
        AddQueryParam(query, "businessKey", businessKey);
        AddQueryParam(query, "q", q);

        string path = $"/v1/datasets/{Uri.EscapeDataString(schemaId)}/export?{string.Join('&', query)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Installs a Spider package from a host-accessible artifact path via <c>POST /v1/spiders</c>.
    /// </summary>
    public async ValueTask<RemoteSpiderVersionInfo> InstallSpiderAsync(
        string sourcePath,
        bool activate = false,
        string? activationMode = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePath);
        object payload = new { sourcePath, activate, activationMode };
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, "/v1/spiders", payload);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteSpiderVersionInfo>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Activates a registered Spider package version via <c>POST /v1/spiders/{id}/versions/{version}/activate</c>.
    /// </summary>
    public async ValueTask<RemoteSpiderVersionControlResult> ActivateSpiderVersionAsync(
        string spiderOrPackageId,
        string version,
        string? activationMode = null,
        string? reason = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spiderOrPackageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);
        string path = $"/v1/spiders/{Uri.EscapeDataString(spiderOrPackageId.Trim())}/versions/{Uri.EscapeDataString(version.Trim())}/activate";
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, path, new { activationMode, reason }, idempotencyKey);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteSpiderVersionControlResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Drains an active Spider package version via <c>POST /v1/spiders/{id}/versions/{version}/drain</c>.
    /// </summary>
    public async ValueTask<RemoteSpiderVersionControlResult> DrainSpiderVersionAsync(
        string spiderOrPackageId,
        string version,
        string? reason = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spiderOrPackageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);
        string path = $"/v1/spiders/{Uri.EscapeDataString(spiderOrPackageId.Trim())}/versions/{Uri.EscapeDataString(version.Trim())}/drain";
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, path, new { reason }, idempotencyKey);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteSpiderVersionControlResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Unloads a drained Spider package version via <c>POST /v1/spiders/{id}/versions/{version}/unload</c>.
    /// </summary>
    public async ValueTask<RemoteSpiderVersionControlResult> UnloadSpiderVersionAsync(
        string spiderOrPackageId,
        string version,
        string? reason = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spiderOrPackageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);
        string path = $"/v1/spiders/{Uri.EscapeDataString(spiderOrPackageId.Trim())}/versions/{Uri.EscapeDataString(version.Trim())}/unload";
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, path, new { reason }, idempotencyKey);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteSpiderVersionControlResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries keyset-paged tasks belonging to <paramref name="runId"/> via <c>GET /v1/runs/{id}/tasks</c>.
    /// </summary>
    public async ValueTask<RemoteRunTasksPage> QueryRunTasksAsync(
        RunId runId,
        string? state = null,
        string? businessKey = null,
        string? cursor = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        List<string> query = [$"limit={limit.ToString(CultureInfo.InvariantCulture)}"];
        AddQueryParam(query, "state", state);
        AddQueryParam(query, "businessKey", businessKey);
        AddQueryParam(query, "cursor", cursor);

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/runs/{runId}/tasks?{string.Join('&', query)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteRunTasksPage>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Retrieves a single resource quota policy via <c>GET /v1/resource-policies/{scope}/{id}</c>.
    /// </summary>
    public async ValueTask<RemoteResourcePolicy?> GetResourcePolicyAsync(
        string scope,
        string scopeId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeId);
        string path = $"/v1/resource-policies/{Uri.EscapeDataString(scope.Trim())}/{Uri.EscapeDataString(scopeId.Trim())}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemoteResourcePolicy>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Creates or updates a resource quota policy via <c>PATCH /v1/resource-policies/{scope}/{id}</c>.
    /// </summary>
    public async ValueTask<RemoteResourcePolicy> PatchResourcePolicyAsync(
        string scope,
        string scopeId,
        int maxConcurrency,
        double? maxRequestsPerSecond = null,
        long? maxBufferedBytes = null,
        long? expectedRevision = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeId);
        string path = $"/v1/resource-policies/{Uri.EscapeDataString(scope.Trim())}/{Uri.EscapeDataString(scopeId.Trim())}";
        object payload = new { maxConcurrency, maxRequestsPerSecond, maxBufferedBytes, expectedRevision };
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Patch, path, payload);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteResourcePolicy>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Creates or registers a durable schedule plan via <c>POST /v1/plans</c>.
    /// </summary>
    public async ValueTask<TriggerPlanStateRecord> CreatePlanAsync(
        RemoteCreatePlanRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, "/v1/plans", request);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<TriggerPlanStateRecord>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Retrieves a durable schedule plan via <c>GET /v1/plans/{id}</c>.
    /// </summary>
    public async ValueTask<TriggerPlanStateRecord?> GetPlanAsync(
        string planId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/plans/{Uri.EscapeDataString(planId.Trim())}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<TriggerPlanStateRecord>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Updates a durable schedule plan via <c>PATCH /v1/plans/{id}</c>.
    /// </summary>
    public async ValueTask<TriggerPlanStateRecord> PatchPlanAsync(
        string planId,
        RemotePatchPlanRequest request,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ArgumentNullException.ThrowIfNull(request);
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Patch, $"/v1/plans/{Uri.EscapeDataString(planId.Trim())}", request);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<TriggerPlanStateRecord>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Deletes a durable schedule plan via <c>DELETE /v1/plans/{id}</c>.
    /// </summary>
    public async ValueTask<bool> DeletePlanAsync(
        string planId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        using HttpRequestMessage req = CreateRequest(HttpMethod.Delete, $"/v1/plans/{Uri.EscapeDataString(planId.Trim())}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Manually triggers an immediate Run for <paramref name="planId"/> via <c>POST /v1/plans/{id}/trigger</c>
    /// without advancing the plan's recurring schedule cursor.
    /// </summary>
    public async ValueTask<RemotePlanTriggerResult> TriggerPlanAsync(
        string planId,
        string? reason = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        using HttpRequestMessage req = CreateJsonRequest(
            HttpMethod.Post,
            $"/v1/plans/{Uri.EscapeDataString(planId.Trim())}/trigger",
            new { reason });
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemotePlanTriggerResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Lists registered cluster workers via <c>GET /v1/workers</c>.
    /// </summary>
    public async ValueTask<IReadOnlyList<RemoteWorkerNodeSummary>> ListWorkersAsync(CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, "/v1/workers");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteWorkerNodeSummary[]>(
            doc.RootElement.GetProperty("items").GetRawText(),
            JsonOptions) ?? [];
    }

    /// <summary>
    /// Initiates graceful drain on a worker via <c>POST /v1/workers/{id}/drain</c>.
    /// </summary>
    public async ValueTask<RemoteWorkerDrainResult?> DrainWorkerAsync(
        string workerId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workerId);
        using HttpRequestMessage req = CreateRequest(HttpMethod.Post, $"/v1/workers/{Uri.EscapeDataString(workerId.Trim())}/drain");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemoteWorkerDrainResult>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Lists current cluster partition ownership records via <c>GET /v1/partitions</c>.
    /// </summary>
    public async ValueTask<IReadOnlyList<RemotePartitionOwnership>> ListPartitionsAsync(CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, "/v1/partitions");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemotePartitionOwnership[]>(
            doc.RootElement.GetProperty("items").GetRawText(),
            JsonOptions) ?? [];
    }

    /// <summary>
    /// Triggers an immediate cluster partition rebalance via <c>POST /v1/cluster/rebalance</c>.
    /// </summary>
    public async ValueTask<RemoteClusterRebalanceResult> RebalanceClusterAsync(CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Post, "/v1/cluster/rebalance");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteClusterRebalanceResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Retrieves an asynchronous control plane operation status via <c>GET /v1/operations/{id}</c>.
    /// </summary>
    public async ValueTask<RemoteControlOperation?> GetControlOperationAsync(
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/operations/{Uri.EscapeDataString(operationId.Trim())}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemoteControlOperation>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Lists delivery subscriptions via <c>GET /v1/subscriptions</c>.
    /// </summary>
    public async ValueTask<IReadOnlyList<RemoteSubscription>> ListSubscriptionsAsync(
        string? tenantId = null,
        bool? isActive = null,
        string? kind = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        List<string> query = [$"limit={limit.ToString(CultureInfo.InvariantCulture)}"];
        AddQueryParam(query, "tenantId", tenantId);
        if (isActive.HasValue)
        {
            query.Add($"isActive={(isActive.Value ? "true" : "false")}");
        }

        AddQueryParam(query, "kind", kind);
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/subscriptions?{string.Join('&', query)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteSubscription[]>(
            doc.RootElement.GetProperty("items").GetRawText(),
            JsonOptions) ?? [];
    }

    /// <summary>
    /// Creates or upserts a delivery subscription via <c>POST /v1/subscriptions</c>.
    /// </summary>
    public async ValueTask<RemoteSubscription> CreateSubscriptionAsync(
        RemoteCreateSubscriptionRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, "/v1/subscriptions", request);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteSubscription>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Updates an existing delivery subscription via <c>PATCH /v1/subscriptions/{id}</c>.
    /// </summary>
    public async ValueTask<RemoteSubscription> PatchSubscriptionAsync(
        string subscriptionId,
        RemotePatchSubscriptionRequest request,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);
        ArgumentNullException.ThrowIfNull(request);
        using HttpRequestMessage req = CreateJsonRequest(
            HttpMethod.Patch,
            $"/v1/subscriptions/{Uri.EscapeDataString(subscriptionId.Trim())}",
            request);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteSubscription>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Deletes a delivery subscription via <c>DELETE /v1/subscriptions/{id}</c>.
    /// </summary>
    public async ValueTask<bool> DeleteSubscriptionAsync(
        string subscriptionId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);
        using HttpRequestMessage req = CreateRequest(
            HttpMethod.Delete,
            $"/v1/subscriptions/{Uri.EscapeDataString(subscriptionId.Trim())}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Queries delivery audit attempts for <paramref name="subscriptionId"/> via <c>GET /v1/subscriptions/{id}/deliveries</c>.
    /// </summary>
    public async ValueTask<RemoteSubscriptionDeliveriesResponse> GetSubscriptionDeliveriesAsync(
        string subscriptionId,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);
        string path = $"/v1/subscriptions/{Uri.EscapeDataString(subscriptionId.Trim())}/deliveries?limit={limit.ToString(CultureInfo.InvariantCulture)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteSubscriptionDeliveriesResponse>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries transactional outbox / dead-letter events via <c>GET /v1/outbox</c>.
    /// </summary>
    public async ValueTask<IReadOnlyList<RemoteOutboxEvent>> QueryOutboxAsync(
        string? tenantId = null,
        string? state = null,
        string? subscriptionId = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        List<string> query = [$"limit={limit.ToString(CultureInfo.InvariantCulture)}"];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "state", state);
        AddQueryParam(query, "subscriptionId", subscriptionId);

        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/outbox?{string.Join('&', query)}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteOutboxEvent[]>(
            doc.RootElement.GetProperty("items").GetRawText(),
            JsonOptions) ?? [];
    }

    /// <summary>
    /// Replays a dead-lettered outbox event back to <c>Pending</c> via <c>POST /v1/outbox/{eventId}/replay</c>.
    /// </summary>
    public async ValueTask<RemoteOutboxReplayResult> ReplayOutboxEventAsync(
        EventId eventId,
        CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Post, $"/v1/outbox/{eventId}/replay");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteOutboxReplayResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries the cluster-wide Worker x Package/Version plugin matrix via <c>GET /v1/cluster/plugins/matrix</c>.
    /// </summary>
    public async ValueTask<RemoteClusterPluginsMatrix> GetClusterPluginsMatrixAsync(CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, "/v1/cluster/plugins/matrix");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteClusterPluginsMatrix>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries the wait-age histogram for a single Run via <c>GET /v1/runs/{id}/wait-age-histogram</c>.
    /// </summary>
    public async ValueTask<RemoteWaitAgeHistogram> GetRunWaitAgeHistogramAsync(
        RunId runId,
        CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/runs/{runId}/wait-age-histogram");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteWaitAgeHistogram>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries the cluster-wide (or tenant-filtered) wait-age histogram via <c>GET /v1/cluster/wait-age-histogram</c>.
    /// </summary>
    public async ValueTask<RemoteWaitAgeHistogram> GetClusterWaitAgeHistogramAsync(
        string? tenantId = null,
        CancellationToken ct = default)
    {
        string path = string.IsNullOrWhiteSpace(tenantId)
            ? "/v1/cluster/wait-age-histogram"
            : $"/v1/cluster/wait-age-histogram?tenantId={Uri.EscapeDataString(tenantId.Trim())}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteWaitAgeHistogram>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries unified crawl result &amp; asset storage statistics for a single Run via <c>GET /v1/runs/{id}/outputs/summary</c>.
    /// </summary>
    public async ValueTask<RemoteOutputsSummary> GetRunOutputsSummaryAsync(
        RunId runId,
        CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/runs/{runId}/outputs/summary");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteOutputsSummary>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Queries unified crawl result &amp; asset storage statistics via <c>GET /v1/outputs/summary</c>.
    /// </summary>
    public async ValueTask<RemoteOutputsSummary> GetOutputsSummaryAsync(
        string? tenantId = null,
        string? spiderId = null,
        DateTimeOffset? fromUtc = null,
        DateTimeOffset? toUtc = null,
        CancellationToken ct = default)
    {
        List<string> query = [];
        AddQueryParam(query, "tenantId", tenantId);
        AddQueryParam(query, "spiderId", spiderId);
        AddQueryParam(query, "fromUtc", fromUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
        AddQueryParam(query, "toUtc", toUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));

        string path = query.Count == 0 ? "/v1/outputs/summary" : $"/v1/outputs/summary?{string.Join('&', query)}";
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, path);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteOutputsSummary>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Creates an isolated remote development session via <c>POST /v1/dev/sessions</c>.
    /// </summary>
    public async ValueTask<RemoteDevSession> CreateDevSessionAsync(
        string? sessionId = null,
        string? packageId = null,
        int? ttlSeconds = null,
        int? maxConcurrency = null,
        CancellationToken ct = default)
    {
        object payload = new { sessionId, packageId, ttlSeconds, maxConcurrency };
        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, "/v1/dev/sessions", payload);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteDevSession>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Lists active isolated remote development sessions via <c>GET /v1/dev/sessions</c>.
    /// </summary>
    public async ValueTask<IReadOnlyList<RemoteDevSession>> ListDevSessionsAsync(CancellationToken ct = default)
    {
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, "/v1/dev/sessions");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using JsonDocument doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteDevSession[]>(
            doc.RootElement.GetProperty("items").GetRawText(),
            JsonOptions) ?? [];
    }

    /// <summary>
    /// Retrieves an isolated development session via <c>GET /v1/dev/sessions/{id}</c>.
    /// </summary>
    public async ValueTask<RemoteDevSession?> GetDevSessionAsync(
        string sessionId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        using HttpRequestMessage req = CreateRequest(HttpMethod.Get, $"/v1/dev/sessions/{Uri.EscapeDataString(sessionId.Trim())}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return await ReadJsonAsync<RemoteDevSession>(resp, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Deploys a build output directory or <c>.spider</c> path into a development session via <c>POST /v1/dev/sessions/{id}/packages</c>.
    /// </summary>
    public async ValueTask<RemoteDevDeployResult> DeployDevPackageAsync(
        string sessionId,
        string sourcePath,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePath);
        using HttpRequestMessage req = CreateJsonRequest(
            HttpMethod.Post,
            $"/v1/dev/sessions/{Uri.EscapeDataString(sessionId.Trim())}/packages",
            new { sourcePath });
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteDevDeployResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Streams a raw <c>.spider</c> archive into a development session via <c>POST /v1/dev/sessions/{id}/packages</c>.
    /// </summary>
    public async ValueTask<RemoteDevDeployResult> DeployDevPackageStreamAsync(
        string sessionId,
        Stream archiveStream,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        ArgumentNullException.ThrowIfNull(archiveStream);
        using HttpRequestMessage req = CreateRequest(
            HttpMethod.Post,
            $"/v1/dev/sessions/{Uri.EscapeDataString(sessionId.Trim())}/packages");
        StreamContent content = new(archiveStream);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/octet-stream");
        req.Content = content;
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteDevDeployResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Invokes a single operation in-process inside an isolated development session via <c>POST /v1/dev/sessions/{id}/invoke</c>.
    /// </summary>
    public async ValueTask<RemoteDevInvokeResult> InvokeDevSessionAsync(
        string sessionId,
        string spiderId,
        string operationId,
        object? input = null,
        string? sourceId = null,
        string? authorizationScope = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(spiderId);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        object payload = new { spiderId, operationId, input, sourceId, authorizationScope };
        using HttpRequestMessage req = CreateJsonRequest(
            HttpMethod.Post,
            $"/v1/dev/sessions/{Uri.EscapeDataString(sessionId.Trim())}/invoke",
            payload);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteDevInvokeResult>(resp, ct).ConfigureAwait(false))!;
    }

    /// <summary>
    /// Closes and unloads an isolated development session via <c>DELETE /v1/dev/sessions/{id}</c>.
    /// </summary>
    public async ValueTask<bool> DeleteDevSessionAsync(
        string sessionId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        using HttpRequestMessage req = CreateRequest(
            HttpMethod.Delete,
            $"/v1/dev/sessions/{Uri.EscapeDataString(sessionId.Trim())}");
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        if (resp.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }

        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return true;
    }

    private static void AddQueryParam(List<string> query, string name, string? value)
    {
        if (!string.IsNullOrWhiteSpace(value))
        {
            query.Add($"{name}={Uri.EscapeDataString(value.Trim())}");
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsHttpClient)
        {
            _http.Dispose();
        }
    }

    private HttpRequestMessage CreateRequest(HttpMethod method, string relativePath)
    {
        HttpRequestMessage req = new(method, new Uri(relativePath, UriKind.Relative));
        if (!string.IsNullOrWhiteSpace(_options.BearerToken))
        {
            req.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _options.BearerToken.Trim());
        }
        else if (!string.IsNullOrWhiteSpace(_options.ApiKey))
        {
            req.Headers.TryAddWithoutValidation("X-Maguire-Api-Key", _options.ApiKey.Trim());
        }

        return req;
    }

    private HttpRequestMessage CreateJsonRequest(HttpMethod method, string relativePath, object payload, string? idempotencyKey = null)
    {
        HttpRequestMessage req = CreateRequest(method, relativePath);
        string json = JsonSerializer.Serialize(payload, JsonOptions);
        req.Content = new StringContent(json, Encoding.UTF8, "application/json");
        if (!string.IsNullOrWhiteSpace(idempotencyKey))
        {
            req.Headers.TryAddWithoutValidation("Idempotency-Key", idempotencyKey.Trim());
        }

        return req;
    }

    private static async ValueTask EnsureSuccessAsync(HttpResponseMessage resp, CancellationToken ct)
    {
        if (resp.IsSuccessStatusCode)
        {
            return;
        }

        string body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        string detail = string.IsNullOrWhiteSpace(body) ? string.Empty : $" Body: {body}";
        throw new MaguireApiException(
            resp.StatusCode,
            $"Maguire Open Control API returned HTTP {(int)resp.StatusCode} ({resp.ReasonPhrase}).{detail}",
            body);
    }

    private static async ValueTask<T?> ReadJsonAsync<T>(HttpResponseMessage resp, CancellationToken ct)
    {
        await using Stream stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        return await JsonSerializer.DeserializeAsync<T>(stream, JsonOptions, ct).ConfigureAwait(false);
    }

    private static InvocationStatus ToInvocationStatus(RemoteInvocationResponse response)
    {
        ReadOnlyMemory<byte>? resultBytes = response.Result.HasValue
            ? Encoding.UTF8.GetBytes(response.Result.Value.GetRawText())
            : null;

        return new InvocationStatus(
            InvocationId.Parse(response.InvocationId, CultureInfo.InvariantCulture),
            RunId.Parse(response.RunId, CultureInfo.InvariantCulture),
            GlobalTaskId.Parse(response.RootTaskId, CultureInfo.InvariantCulture),
            Enum.Parse<TaskState>(response.State, ignoreCase: true),
            resultBytes,
            response.ErrorMessage);
    }
}
