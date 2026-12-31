namespace Maguire.Abstractions.Ports;

/// <summary>
/// Describes a dynamic business column discovered on a per-schema physical dataset table (Schema V13).
/// </summary>
public sealed record DatasetColumnInfo(
    string Name,
    string SourceName,
    string DataType,
    string? Label = null,
    string? Description = null,
    IReadOnlyDictionary<string, string>? ValueMap = null);

/// <summary>
/// Registry entry stored in <c>runtime.dataset_registry</c> describing a per-schema physical dataset table (Schema V13).
/// </summary>
public sealed record DatasetRegistryEntry(
    string TenantId,
    string SchemaId,
    string TableName,
    string? SpiderId,
    string DisplayName,
    IReadOnlyList<DatasetColumnInfo> Columns,
    long RowCount,
    long? LatestRunId,
    DateTimeOffset? LatestCollectedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    string? PackageId = null,
    long TotalSizeBytes = 0,
    long TableSizeBytes = 0,
    long IndexSizeBytes = 0,
    string? Description = null);

/// <summary>
/// Physical database overview and aggregate dataset storage metrics (Schema V13).
/// </summary>
public sealed record DatasetDatabaseInfo(
    string Engine,
    string DatabaseName,
    string SchemaName,
    string? ServerVersion,
    long DatabaseSizeBytes,
    long DatasetsTotalSizeBytes,
    int TableCount,
    long TotalRowCount);

/// <summary>
/// Query criteria for reading rows directly from a physical dataset table (<c>datasets.tbl_*</c> / <c>dataset_*</c>).
/// </summary>
public sealed record DatasetRecordQuery(
    string TenantId,
    string SchemaId,
    long? RunId = null,
    string? BusinessKey = null,
    bool LatestOnly = true,
    string? Query = null,
    int Limit = 50,
    int Offset = 0);

/// <summary>
/// Single row returned from a per-schema physical dataset table.
/// </summary>
public sealed record DatasetRecordItem(
    long ResultId,
    long RunId,
    long TaskId,
    long AttemptEpoch,
    long? ExchangeId,
    string? BusinessKey,
    DateTimeOffset CollectedAtUtc,
    IReadOnlyDictionary<string, object?> Fields,
    string RawPayloadJson);

/// <summary>
/// Paginated response slice returned from a per-schema physical dataset table.
/// </summary>
public sealed record DatasetRecordPage(
    string SchemaId,
    string TableName,
    string? SpiderId,
    IReadOnlyList<DatasetColumnInfo> Columns,
    long TotalCount,
    IReadOnlyList<DatasetRecordItem> Items,
    string? DisplayName = null,
    string? Description = null);

/// <summary>
/// Port for inspecting, querying, streaming, and backfilling per-schema physical dataset tables (Schema V13).
/// </summary>
public interface IDatasetStore
{
    /// <summary>
    /// Lists registered datasets authorized for the caller's tenant scope.
    /// </summary>
    ValueTask<IReadOnlyList<DatasetRegistryEntry>> ListDatasetsAsync(
        IReadOnlyList<string>? allowedTenantIds = null,
        string? tenantId = null,
        CancellationToken ct = default);

    /// <summary>
    /// Returns physical database overview and aggregate dataset storage metrics authorized for the caller's tenant scope.
    /// </summary>
    ValueTask<DatasetDatabaseInfo> GetDatabaseInfoAsync(
        IReadOnlyList<string>? allowedTenantIds = null,
        string? tenantId = null,
        CancellationToken ct = default);

    /// <summary>
    /// Looks up a single registered dataset by <c>(tenantId, schemaId)</c>.
    /// </summary>
    ValueTask<DatasetRegistryEntry?> GetDatasetAsync(
        string tenantId,
        string schemaId,
        CancellationToken ct = default);

    /// <summary>
    /// Looks up registered datasets matching <paramref name="schemaId"/> across <paramref name="allowedTenantIds"/>
    /// (all tenants when <see langword="null"/>).
    /// </summary>
    ValueTask<IReadOnlyList<DatasetRegistryEntry>> FindDatasetsBySchemaAsync(
        string schemaId,
        IReadOnlyList<string>? allowedTenantIds = null,
        string? tenantId = null,
        CancellationToken ct = default);

    /// <summary>
    /// Queries records directly from the physical dataset table matching <paramref name="query"/>.
    /// </summary>
    ValueTask<DatasetRecordPage?> QueryRecordsAsync(
        DatasetRecordQuery query,
        CancellationToken ct = default);

    /// <summary>
    /// Streams all records matching <paramref name="query"/> (ignoring <c>Limit</c>/<c>Offset</c> when streaming export).
    /// </summary>
    IAsyncEnumerable<DatasetRecordItem> StreamRecordsAsync(
        DatasetRecordQuery query,
        CancellationToken ct = default);

    /// <summary>
    /// Idempotently backfills existing <c>runtime.result</c> rows into their physical per-schema dataset tables
    /// and updates <c>runtime.dataset_registry</c>. Returns the number of rows processed.
    /// </summary>
    ValueTask<long> BackfillFromResultsAsync(CancellationToken ct = default);

    /// <summary>
    /// Applies human-readable table and column comments (e.g., PostgreSQL <c>COMMENT ON TABLE/COLUMN</c>)
    /// so database clients display localized metadata and enum value hints.
    /// Default implementation is a no-op for storage engines without comment DDL.
    /// </summary>
    ValueTask ApplyCommentsAsync(
        string tableName,
        string? tableComment,
        IReadOnlyDictionary<string, string>? columnComments,
        CancellationToken ct = default) => ValueTask.CompletedTask;
}
