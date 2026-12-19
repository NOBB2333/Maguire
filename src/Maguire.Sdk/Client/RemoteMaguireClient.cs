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
    string? PlanId = null);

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
    DateTimeOffset? CompletedAtUtc);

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
    public async ValueTask<RemoteRunRecord> CreateRunAsync(
        string spiderId,
        bool sealInput,
        string? solutionId,
        string? idempotencyKey,
        string? sourceKind,
        string? planId,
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
        };

        using HttpRequestMessage req = CreateJsonRequest(HttpMethod.Post, "/v1/runs", payload, idempotencyKey);
        using HttpResponseMessage resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        await EnsureSuccessAsync(resp, ct).ConfigureAwait(false);
        return (await ReadJsonAsync<RemoteRunRecord>(resp, ct).ConfigureAwait(false))!;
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
