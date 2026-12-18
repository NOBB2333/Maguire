using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Scoped Layer 2 HTTP conditional validator key isolating cached validators by tenant, source,
/// authorization scope, representation, Vary signature, and parser schema version (<c>TECHNICAL-SPEC.md</c> §11.1).
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SourceId">Target data source identifier.</param>
/// <param name="AuthorizationScope">Authorization/credential isolation scope.</param>
/// <param name="RepresentationKey">Canonical request/resource representation key.</param>
/// <param name="VarySignature">Normalized <c>Vary</c> header signature.</param>
/// <param name="ParserSchemaVersion">Monotonic parser schema version; upgrades invalidate 304 shortcuts.</param>
public sealed record HttpValidatorCacheKey(
    TenantId TenantId,
    string SourceId,
    string AuthorizationScope,
    string RepresentationKey,
    string VarySignature,
    int ParserSchemaVersion);

/// <summary>
/// Persisted Layer 2 HTTP conditional validator entry and confirmed digest/payload snapshot.
/// </summary>
/// <param name="Key">Scoped validator cache key.</param>
/// <param name="ETag">Stored HTTP <c>ETag</c> header value, if any.</param>
/// <param name="LastModifiedUtc">Stored HTTP <c>Last-Modified</c> timestamp in UTC, if any.</param>
/// <param name="ContentSha256">Confirmed SHA-256 hex digest of the cached content bytes.</param>
/// <param name="CachedPayloadUtf8Json">Optional confirmed normalized UTF-8 payload reused on HTTP <c>304 Not Modified</c>.</param>
/// <param name="BusinessHash">Optional confirmed Layer 4 business hash.</param>
/// <param name="UpdatedAtUtc">UTC timestamp when this validator entry was last confirmed.</param>
public sealed record HttpValidatorEntry(
    HttpValidatorCacheKey Key,
    string? ETag,
    DateTimeOffset? LastModifiedUtc,
    string ContentSha256,
    ReadOnlyMemory<byte>? CachedPayloadUtf8Json,
    string? BusinessHash,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Authoritative Layer 4 conditional entity upsert request (<c>TECHNICAL-SPEC.md</c> §11.1, <c>P16</c>).
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SourceId">Source identifier.</param>
/// <param name="EntityType">Logical business entity type.</param>
/// <param name="EntityKey">Unique business entity key within <c>(TenantId, SourceId, EntityType)</c>.</param>
/// <param name="BusinessHash">Deterministic SHA-256 hex digest from canonical business field encoding.</param>
/// <param name="ParserSchemaVersion">Parser schema version used to produce the payload.</param>
/// <param name="CanonicalPayloadUtf8Json">Normalized UTF-8 JSON representation of the business entity.</param>
/// <param name="RunId">Executing Run identifier.</param>
/// <param name="TaskId">Executing Task identifier.</param>
/// <param name="EventId">Idempotent domain event identifier used ONLY when business state changes.</param>
/// <param name="CheckedAtUtc">UTC check timestamp.</param>
public sealed record EntityUpsertRequest(
    TenantId TenantId,
    string SourceId,
    string EntityType,
    string EntityKey,
    string BusinessHash,
    int ParserSchemaVersion,
    ReadOnlyMemory<byte> CanonicalPayloadUtf8Json,
    RunId RunId,
    GlobalTaskId TaskId,
    EventId EventId,
    DateTimeOffset CheckedAtUtc);

/// <summary>
/// Outcome of an authoritative Layer 4 conditional entity upsert.
/// </summary>
/// <param name="Changed"><see langword="true"/> if new entity or <c>BusinessHash</c> changed; <see langword="false"/> if unchanged.</param>
/// <param name="EntityVersion">Authoritative entity version after the upsert.</param>
/// <param name="BusinessHash">Authoritative business hash after the upsert.</param>
/// <param name="EmittedEvent"><see langword="true"/> if an <c>entity.changed</c> outbox event was atomically emitted.</param>
/// <param name="LastCheckedAtUtc">Updated check timestamp.</param>
/// <param name="LastChangedAtUtc">Last timestamp when business state actually changed.</param>
public sealed record EntityUpsertOutcome(
    bool Changed,
    long EntityVersion,
    string BusinessHash,
    bool EmittedEvent,
    DateTimeOffset LastCheckedAtUtc,
    DateTimeOffset LastChangedAtUtc);

/// <summary>
/// Current authoritative Layer 4 business entity snapshot.
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SourceId">Source identifier.</param>
/// <param name="EntityType">Logical business entity type.</param>
/// <param name="EntityKey">Unique business entity key.</param>
/// <param name="EntityVersion">Monotonic business version.</param>
/// <param name="BusinessHash">Current canonical business hash.</param>
/// <param name="ParserSchemaVersion">Parser schema version.</param>
/// <param name="PayloadUtf8Json">Current UTF-8 JSON business payload.</param>
/// <param name="LastCheckedAtUtc">Last check timestamp.</param>
/// <param name="LastChangedAtUtc">Last business change timestamp.</param>
public sealed record EntityStateRecord(
    TenantId TenantId,
    string SourceId,
    string EntityType,
    string EntityKey,
    long EntityVersion,
    string BusinessHash,
    int ParserSchemaVersion,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    DateTimeOffset LastCheckedAtUtc,
    DateTimeOffset LastChangedAtUtc);

/// <summary>
/// Immutable Layer 4 entity version history row appended only on genuine business changes.
/// </summary>
/// <param name="HistoryId">Monotonic history record identifier.</param>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SourceId">Source identifier.</param>
/// <param name="EntityType">Logical business entity type.</param>
/// <param name="EntityKey">Unique business entity key.</param>
/// <param name="EntityVersion">Entity version created by this change.</param>
/// <param name="BusinessHash">Canonical business hash for this version.</param>
/// <param name="ParserSchemaVersion">Parser schema version.</param>
/// <param name="PayloadUtf8Json">UTF-8 JSON snapshot at this version.</param>
/// <param name="RunId">Run that observed the change.</param>
/// <param name="TaskId">Task that observed the change.</param>
/// <param name="ChangedAtUtc">UTC timestamp when the change was committed.</param>
public sealed record EntityHistoryRecord(
    long HistoryId,
    TenantId TenantId,
    string SourceId,
    string EntityType,
    string EntityKey,
    long EntityVersion,
    string BusinessHash,
    int ParserSchemaVersion,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    RunId RunId,
    GlobalTaskId TaskId,
    DateTimeOffset ChangedAtUtc);

/// <summary>
/// Authoritative persistence port for Layer 2 HTTP conditional validator state and Layer 4 incremental entity state
/// (<c>TECHNICAL-SPEC.md</c> §11.1, <c>P16</c>).
/// </summary>
public interface IIncrementalStateStore
{
    /// <summary>
    /// Retrieves a scoped Layer 2 HTTP validator entry if present.
    /// </summary>
    ValueTask<HttpValidatorEntry?> GetHttpValidatorAsync(
        HttpValidatorCacheKey key,
        CancellationToken ct = default);

    /// <summary>
    /// Inserts or updates a scoped Layer 2 HTTP validator entry.
    /// </summary>
    ValueTask UpsertHttpValidatorAsync(
        HttpValidatorEntry entry,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically evaluates <see cref="EntityUpsertRequest.BusinessHash"/> against <c>runtime.entity_state</c>:
    /// when unchanged, updates <c>last_checked_at</c> only (0 history rows, 0 outbox events);
    /// when changed, increments <c>entity_version</c>, appends <c>runtime.entity_history</c>,
    /// and inserts <c>entity.changed</c> into <c>events.outbox</c> in the same transaction.
    /// </summary>
    ValueTask<EntityUpsertOutcome> UpsertEntityStateAsync(
        EntityUpsertRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves the current authoritative entity state, if present.
    /// </summary>
    ValueTask<EntityStateRecord?> GetEntityStateAsync(
        TenantId tenantId,
        string sourceId,
        string entityType,
        string entityKey,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves all recorded business change history rows for an entity ordered by <c>entity_version</c>.
    /// </summary>
    ValueTask<IReadOnlyList<EntityHistoryRecord>> GetEntityHistoryAsync(
        TenantId tenantId,
        string sourceId,
        string entityType,
        string entityKey,
        CancellationToken ct = default);
}
