using System.Text.Json;

namespace Maguire.Sdk.Client;

/// <summary>
/// Lightweight HTTP/HTTPS exchange summary returned by <c>GET /v1/runs/{runId}/requests</c> (Schema V13).
/// </summary>
public sealed record RemoteHttpExchangeSummary(
    long ExchangeId,
    string TenantId,
    string RunId,
    string TaskId,
    long AttemptEpoch,
    short HopIndex,
    string WorkerId,
    long WorkerIncarnation,
    string WorkerHost,
    string? WorkerIp,
    int PartitionId,
    string Scheme,
    string Method,
    string Url,
    string OriginHost,
    string? FinalUrl,
    string? RemoteIp,
    string? ProtocolVersion,
    string? RequestContentType,
    long RequestBytes,
    bool HasRequestBody,
    bool RequestBodyTruncated,
    string? RequestBodyPreview,
    int? StatusCode,
    string? ResponseContentType,
    long ResponseBytes,
    bool HasResponseBody,
    bool ResponseBodyTruncated,
    string? ResponseBodyPreview,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset CompletedAtUtc,
    double? AdmissionWaitMs,
    double? ConnectHeadersMs,
    double? BodyReadMs,
    double DurationMs,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset ExpiresAtUtc);

/// <summary>
/// Paginated response returned by <c>GET /v1/runs/{runId}/requests</c> (Schema V13).
/// </summary>
public sealed record RemoteRunRequestsPage(
    string RunId,
    long TotalCount,
    IReadOnlyList<RemoteHttpExchangeSummary> Items);

/// <summary>
/// Full HTTP/HTTPS exchange detail returned by <c>GET /v1/requests/{exchangeId}</c> and
/// <c>GET /v1/tasks/{taskId}/requests</c> (Schema V13).
/// </summary>
public sealed record RemoteHttpExchangeDetail(
    long ExchangeId,
    string TenantId,
    string RunId,
    string TaskId,
    long AttemptEpoch,
    short HopIndex,
    string WorkerId,
    long WorkerIncarnation,
    string WorkerHost,
    string? WorkerIp,
    int PartitionId,
    string Scheme,
    string Method,
    string Url,
    string OriginHost,
    string? FinalUrl,
    string? RemoteIp,
    string? ProtocolVersion,
    IReadOnlyDictionary<string, string[]> RequestHeaders,
    string? RequestContentType,
    long RequestBytes,
    string? RequestBody,
    bool RequestBodyTruncated,
    int? StatusCode,
    IReadOnlyDictionary<string, string[]>? ResponseHeaders,
    string? ResponseContentType,
    long ResponseBytes,
    string? ResponseBody,
    bool ResponseBodyTruncated,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset CompletedAtUtc,
    double? AdmissionWaitMs,
    double? ConnectHeadersMs,
    double? BodyReadMs,
    double DurationMs,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset ExpiresAtUtc);

/// <summary>
/// Dynamic business column descriptor returned inside dataset API responses (Schema V13).
/// </summary>
public sealed record RemoteDatasetColumn(
    string Name,
    string SourceName,
    string DataType,
    string? Label = null,
    string? Description = null,
    IReadOnlyDictionary<string, string>? ValueMap = null);

/// <summary>
/// Physical database overview and aggregate dataset storage metrics returned by <c>GET /v1/datasets</c> (Schema V13).
/// </summary>
public sealed record RemoteDatasetDatabaseInfo(
    string Engine,
    string DatabaseName,
    string SchemaName,
    string? ServerVersion,
    long DatabaseSizeBytes,
    long DatasetsTotalSizeBytes,
    int TableCount,
    long TotalRowCount);

/// <summary>
/// Registered dataset entry returned by <c>GET /v1/datasets</c> (Schema V13).
/// </summary>
public sealed record RemoteDatasetRegistryEntry(
    string TenantId,
    string SchemaId,
    string TableName,
    string? SpiderId,
    string DisplayName,
    IReadOnlyList<RemoteDatasetColumn> Columns,
    long RowCount,
    string? LatestRunId,
    DateTimeOffset? LatestCollectedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    string? PackageId = null,
    long TotalSizeBytes = 0,
    long TableSizeBytes = 0,
    long IndexSizeBytes = 0,
    int ColumnCount = 0,
    string? Description = null);

/// <summary>
/// Envelope returned by <c>GET /v1/datasets</c> containing database overview metadata and registered tables (Schema V13).
/// </summary>
public sealed record RemoteDatasetsOverviewResponse(
    IReadOnlyList<RemoteDatasetRegistryEntry> Items,
    RemoteDatasetDatabaseInfo? Database = null);

/// <summary>
/// Single column descriptor inside a data dictionary export returned by <c>GET /v1/datasets/dictionary</c>.
/// </summary>
public sealed record RemoteDatasetDictionaryColumn(
    string Name,
    string SourceName,
    string DataType,
    string Category,
    bool Nullable,
    string Description,
    string? Label = null,
    IReadOnlyDictionary<string, string>? ValueMap = null);

/// <summary>
/// Single physical table descriptor inside a data dictionary export returned by <c>GET /v1/datasets/dictionary</c>.
/// </summary>
public sealed record RemoteDatasetDictionaryTable(
    string TenantId,
    string SchemaId,
    string TableName,
    string DisplayName,
    string? SpiderId,
    string? PackageId,
    long RowCount,
    long TotalSizeBytes,
    long TableSizeBytes,
    long IndexSizeBytes,
    int ColumnCount,
    string? LatestRunId,
    DateTimeOffset? LatestCollectedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    IReadOnlyList<RemoteDatasetDictionaryColumn> Columns,
    string? Description = null);

/// <summary>
/// Filter scope echoed inside <c>GET /v1/datasets/dictionary?format=json</c>.
/// </summary>
public sealed record RemoteDatasetDictionaryScope(
    string? TenantId,
    string? SpiderId,
    string? PackageId,
    string? SchemaId);

/// <summary>
/// Structured data dictionary returned by <c>GET /v1/datasets/dictionary?format=json</c>.
/// </summary>
public sealed record RemoteDatasetDictionaryResponse(
    RemoteDatasetDatabaseInfo Database,
    RemoteDatasetDictionaryScope Scope,
    DateTimeOffset GeneratedAtUtc,
    IReadOnlyList<RemoteDatasetDictionaryTable> Tables);

/// <summary>
/// Single record row returned inside <c>GET /v1/datasets/{schemaId}/records</c> (Schema V13).
/// </summary>
public sealed record RemoteDatasetRecordItem(
    long ResultId,
    string RunId,
    string TaskId,
    long AttemptEpoch,
    long? ExchangeId,
    string? BusinessKey,
    DateTimeOffset CollectedAtUtc,
    IReadOnlyDictionary<string, JsonElement?> Fields,
    JsonElement RawPayload);

/// <summary>
/// Paginated response returned by <c>GET /v1/datasets/{schemaId}/records</c> (Schema V13).
/// </summary>
public sealed record RemoteDatasetRecordsPage(
    string SchemaId,
    string TableName,
    string? SpiderId,
    IReadOnlyList<RemoteDatasetColumn> Columns,
    long TotalCount,
    IReadOnlyList<RemoteDatasetRecordItem> Items,
    string? DisplayName = null,
    string? Description = null);

/// <summary>
/// Single embedded documentation asset entry returned by <c>GET /v1/spiders/{packageId}/versions/{version}/docs</c>.
/// </summary>
public sealed record RemotePackageDocFile(
    string Path,
    string Title,
    string Kind,
    string ContentType,
    long SizeBytes);

/// <summary>
/// Documentation index returned by <c>GET /v1/spiders/{packageId}/versions/{version}/docs</c>.
/// </summary>
public sealed record RemotePackageDocsResponse(
    string PackageId,
    string Version,
    bool HasDocumentation,
    string Root,
    string? Entry,
    IReadOnlyList<RemotePackageDocFile> Files);

/// <summary>
/// Binary/text payload returned by <c>GET /v1/spiders/{packageId}/versions/{version}/docs/file</c>.
/// </summary>
public sealed record RemotePackageDocFileContent(
    string Path,
    string ContentType,
    byte[] Bytes);
