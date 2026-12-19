using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Storage representation layout for tasks inside an L3 segment (<c>TECHNICAL-SPEC.md</c> §7.4).
/// </summary>
public enum L3TaskLayoutKind
{
    /// <summary>
    /// Explicit per-task full specification records.
    /// </summary>
    ExplicitTask = 0,

    /// <summary>
    /// Shared immutable request/operation template paired with compact parameter records.
    /// </summary>
    TemplateBlock = 1,

    /// <summary>
    /// Bounded deterministic <c>(Start, EndInclusive, Step)</c> generator with zero per-item storage.
    /// </summary>
    RangeBlock = 2,

    /// <summary>
    /// Variable-length URI/body byte arena with 32-bit page-local offset table and optional per-page Brotli compression.
    /// </summary>
    PackedSpecBlock = 3,
}

/// <summary>
/// Mutating override recorded in L2 for an individual ordinal inside an L3 block (<c>R18</c>).
/// </summary>
public enum BlockOverrideKind
{
    /// <summary>
    /// Cancels the ordinal so it is skipped during expansion or cancelled if already materialized.
    /// </summary>
    Cancel = 0,

    /// <summary>
    /// Overrides the scheduling priority of the ordinal.
    /// </summary>
    PriorityOverride = 1,
}

/// <summary>
/// Lifecycle status of a registered L3 segment manifest.
/// </summary>
public enum SegmentLifecycleStatus
{
    /// <summary>
    /// Active authoritative segment manifest.
    /// </summary>
    Active = 0,

    /// <summary>
    /// Segment scheduled for retirement after active readers drain.
    /// </summary>
    Retiring = 1,

    /// <summary>
    /// Segment drained and retired.
    /// </summary>
    Retired = 2,
}

/// <summary>
/// Authoritative L2 manifest record describing a sealed L3 segment (<c>TECHNICAL-SPEC.md</c> §7.1–7.4).
/// </summary>
/// <param name="SegmentId">Segment identifier.</param>
/// <param name="PartitionId">Logical partition identifier.</param>
/// <param name="StoreId">Logical store identifier.</param>
/// <param name="ObjectKey">Segment key or file name in the backing store.</param>
/// <param name="ManifestGeneration">Monotonic CAS generation for atomic manifest switching (<c>R16</c>).</param>
/// <param name="FormatVersion">Binary segment format version.</param>
/// <param name="LayoutKind">Task encoding layout stored in this segment.</param>
/// <param name="RecordCount">Total record count inside the segment.</param>
/// <param name="ByteLength">Verified total byte length of the segment.</param>
/// <param name="Checksum">Full-segment SHA-256 digest.</param>
/// <param name="Status">Current lifecycle status.</param>
/// <param name="SealedAtUtc">UTC timestamp when sealed.</param>
/// <param name="RetiringAtUtc">Optional UTC timestamp when retirement started.</param>
public sealed record SegmentManifestRecord(
    SegmentId SegmentId,
    int PartitionId,
    string StoreId,
    string ObjectKey,
    long ManifestGeneration,
    int FormatVersion,
    L3TaskLayoutKind LayoutKind,
    long RecordCount,
    long ByteLength,
    AssetId Checksum,
    SegmentLifecycleStatus Status,
    DateTimeOffset SealedAtUtc,
    DateTimeOffset? RetiringAtUtc = null);

/// <summary>
/// Authoritative L2 block metadata representing an unexpanded or partially expanded L3 task block (<c>TECHNICAL-SPEC.md</c> §7.2).
/// </summary>
/// <param name="BlockId">Unique L3 block identifier.</param>
/// <param name="RunId">Owning run identifier.</param>
/// <param name="PartitionId">Logical partition identifier.</param>
/// <param name="SegmentId">Backing sealed L3 segment identifier.</param>
/// <param name="ManifestGeneration">Expected segment manifest generation.</param>
/// <param name="LayoutKind">Task block encoding layout.</param>
/// <param name="StartOrdinal">Inclusive starting local ordinal.</param>
/// <param name="EndOrdinalExclusive">Exclusive ending local ordinal.</param>
/// <param name="CursorOrdinal">Next unexpanded local ordinal.</param>
/// <param name="TotalCount">Total logical task ordinals in the block.</param>
/// <param name="ExpandedCount">Number of ordinals processed by expansion so far.</param>
/// <param name="CancelledCount">Number of ordinals skipped due to <see cref="BlockOverrideKind.Cancel"/>.</param>
/// <param name="Priority">Default block priority.</param>
/// <param name="DueAtUtc">Optional block due timestamp.</param>
/// <param name="BlockDigest">SHA-256 integrity digest of the backing segment.</param>
/// <param name="CreatedAtUtc">UTC creation timestamp.</param>
/// <param name="UpdatedAtUtc">UTC last update timestamp.</param>
public sealed record FrontierBlockRecord(
    BlockId BlockId,
    RunId RunId,
    int PartitionId,
    SegmentId SegmentId,
    long ManifestGeneration,
    L3TaskLayoutKind LayoutKind,
    long StartOrdinal,
    long EndOrdinalExclusive,
    long CursorOrdinal,
    long TotalCount,
    long ExpandedCount,
    long CancelledCount,
    int Priority,
    DateTimeOffset? DueAtUtc,
    AssetId BlockDigest,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Registration payload committing a sealed L3 segment manifest and its associated block in L2 (<c>R11</c>).
/// </summary>
/// <param name="BlockId">Allocated block identifier.</param>
/// <param name="RunId">Owning run identifier.</param>
/// <param name="PartitionId">Logical partition identifier.</param>
/// <param name="SegmentId">Sealed segment identifier.</param>
/// <param name="LayoutKind">Task encoding layout.</param>
/// <param name="StartOrdinal">Inclusive start ordinal (typically <c>0</c>).</param>
/// <param name="EndOrdinalExclusive">Exclusive end ordinal (<c>RecordCount</c>).</param>
/// <param name="Priority">Default block priority.</param>
/// <param name="DueAtUtc">Optional earliest execution timestamp.</param>
/// <param name="BlockDigest">Full-segment SHA-256 checksum.</param>
/// <param name="StoreId">Logical store identifier.</param>
/// <param name="ObjectKey">Segment key or path within the store.</param>
/// <param name="FormatVersion">Segment binary format version.</param>
/// <param name="SegmentByteLength">Segment byte length.</param>
/// <param name="SealedAtUtc">UTC timestamp when sealed.</param>
public sealed record RegisterBlockRequest(
    BlockId BlockId,
    RunId RunId,
    int PartitionId,
    SegmentId SegmentId,
    L3TaskLayoutKind LayoutKind,
    long StartOrdinal,
    long EndOrdinalExclusive,
    int Priority,
    DateTimeOffset? DueAtUtc,
    AssetId BlockDigest,
    string StoreId,
    string ObjectKey,
    int FormatVersion,
    long SegmentByteLength,
    DateTimeOffset SealedAtUtc);

/// <summary>
/// Result of an atomic low-watermark block expansion batch (<c>R11</c>, <c>R18</c>).
/// </summary>
/// <param name="BlockId">Expanded block identifier.</param>
/// <param name="PreviousCursorOrdinal">Cursor ordinal before this batch.</param>
/// <param name="NewCursorOrdinal">Committed cursor ordinal after this batch.</param>
/// <param name="MaterializedCount">Number of new tasks inserted into <c>runtime.task</c>.</param>
/// <param name="SkippedCancelledCount">Number of ordinals skipped due to cancel overrides.</param>
/// <param name="DeduplicatedCount">Number of ordinals deduplicated against existing exact keys.</param>
/// <param name="MaterializedTaskIds">Task identifiers inserted by this batch.</param>
public sealed record BlockExpansionBatchResult(
    BlockId BlockId,
    long PreviousCursorOrdinal,
    long NewCursorOrdinal,
    int MaterializedCount,
    int SkippedCancelledCount,
    int DeduplicatedCount,
    IReadOnlyList<GlobalTaskId> MaterializedTaskIds);

/// <summary>
/// Single materialized L3 task paired with its stable local ordinal and optional precomputed <see cref="DedupKey"/>.
/// </summary>
/// <param name="LocalOrdinal">Stable segment-local ordinal.</param>
/// <param name="Spec">Materialized durable <see cref="TaskSpec"/>.</param>
/// <param name="PrecomputedDedupKey">Optional precomputed semantic deduplication key.</param>
public sealed record L3MaterializedTask(
    long LocalOrdinal,
    TaskSpec Spec,
    DedupKey? PrecomputedDedupKey = null);

/// <summary>
/// Port allowing <see cref="IL3BlockStore.ExpandNextBatchAsync"/> to read and verify L3 segment pages
/// without introducing a cross-project dependency from persistence adapters onto <c>Maguire.Frontier</c>.
/// </summary>
public interface IL3BlockTaskSource
{
    /// <summary>
    /// Reads and verifies up to <paramref name="maxCount"/> tasks starting at <paramref name="startOrdinal"/>
    /// from the segment described by <paramref name="manifest"/> for <paramref name="runId"/>.
    /// </summary>
    ValueTask<IReadOnlyList<L3MaterializedTask>> ReadRangeAsync(
        RunId runId,
        SegmentManifestRecord manifest,
        long startOrdinal,
        int maxCount,
        CancellationToken ct = default);
}

/// <summary>
/// Atomic compare-and-swap manifest switch request after segment copy/migration verification (<c>R16</c>).
/// </summary>
/// <param name="SegmentId">Target segment identifier.</param>
/// <param name="ExpectedManifestGeneration">Expected current generation for CAS verification.</param>
/// <param name="NewStoreId">Destination store identifier.</param>
/// <param name="NewObjectKey">Destination object key.</param>
/// <param name="NewByteLength">Verified destination segment byte length.</param>
/// <param name="NewChecksum">Verified destination segment SHA-256 checksum.</param>
/// <param name="NewRecordCount">Verified destination record count.</param>
/// <param name="SealedAtUtc">UTC timestamp of the verified migrated segment.</param>
public sealed record SwitchSegmentManifestRequest(
    SegmentId SegmentId,
    long ExpectedManifestGeneration,
    string NewStoreId,
    string NewObjectKey,
    long NewByteLength,
    AssetId NewChecksum,
    long NewRecordCount,
    DateTimeOffset SealedAtUtc);

/// <summary>
/// Active reader lease pinning a specific segment manifest generation until reading drains (<c>R16</c>).
/// </summary>
/// <param name="LeaseId">Monotonic lease identifier.</param>
/// <param name="SegmentId">Segment identifier.</param>
/// <param name="ManifestGeneration">Pinned manifest generation.</param>
/// <param name="StoreId">Store holding the pinned generation.</param>
/// <param name="ObjectKey">Object key holding the pinned generation.</param>
/// <param name="ByteLength">Verified byte length.</param>
/// <param name="Checksum">Verified SHA-256 checksum.</param>
/// <param name="LeaseUntilUtc">Optional UTC expiration deadline preventing crashed readers from permanently pinning retired segments.</param>
public sealed record SegmentReadLeaseRecord(
    long LeaseId,
    SegmentId SegmentId,
    long ManifestGeneration,
    string StoreId,
    string ObjectKey,
    long ByteLength,
    AssetId Checksum,
    DateTimeOffset? LeaseUntilUtc = null);

/// <summary>
/// Authoritative L2 control store for L3 segment manifests, block expansion, ordinal overrides,
/// and reader-drained atomic manifest switches (<c>TECHNICAL-SPEC.md</c> §7.2–7.4, <c>R11</c>, <c>R16</c>, <c>R18</c>).
/// </summary>
public interface IL3BlockStore
{
    /// <summary>
    /// Atomically commits a sealed L3 segment manifest and its associated block metadata in L2.
    /// </summary>
    ValueTask<(SegmentManifestRecord Manifest, FrontierBlockRecord Block)> RegisterSegmentAndBlockAsync(
        RegisterBlockRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves a registered L3 block by identifier.
    /// </summary>
    ValueTask<FrontierBlockRecord?> GetBlockAsync(
        BlockId blockId,
        CancellationToken ct = default);

    /// <summary>
    /// Lists unexpanded L3 blocks belonging to <c>Running</c> Runs whose optional <c>due_at</c> has arrived.
    /// </summary>
    ValueTask<IReadOnlyList<FrontierBlockRecord>> ListUnexpandedBlocksAsync(
        int maxBlocks = 64,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves a registered L3 segment manifest by identifier.
    /// </summary>
    ValueTask<SegmentManifestRecord?> GetSegmentManifestAsync(
        SegmentId segmentId,
        CancellationToken ct = default);

    /// <summary>
    /// Records a per-ordinal cancellation or priority override in L2 and applies it to already-materialized
    /// tasks if the ordinal was already expanded (<c>R18</c>).
    /// </summary>
    ValueTask RecordOrdinalOverrideAsync(
        BlockId blockId,
        long localOrdinal,
        BlockOverrideKind kind,
        int? newPriority = null,
        CancellationToken ct = default);

    /// <summary>
    /// Expands up to <paramref name="batchSize"/> unexpanded ordinals from <paramref name="blockId"/> in a single
    /// authoritative transaction, honoring <c>frontier.block_override</c>, <c>UNIQUE(block_id, block_ordinal)</c>,
    /// and exact <c>frontier.key_index</c> deduplication (<c>R11</c>, <c>R18</c>).
    /// </summary>
    ValueTask<BlockExpansionBatchResult> ExpandNextBatchAsync(
        RunId runId,
        BlockId blockId,
        int batchSize,
        IL3BlockTaskSource taskSource,
        CancellationToken ct = default);

    /// <summary>
    /// Acquires a reader lease pinning the current active manifest generation of <paramref name="segmentId"/> (<c>R16</c>).
    /// </summary>
    ValueTask<SegmentReadLeaseRecord?> AcquireSegmentReadLeaseAsync(
        SegmentId segmentId,
        CancellationToken ct = default);

    /// <summary>
    /// Acquires a reader lease with an explicit TTL pinning the current active manifest generation of <paramref name="segmentId"/> (<c>R16</c>).
    /// Expired leases do not permanently block <see cref="SweepRetiredSegmentsAsync"/> after reader crashes.
    /// </summary>
    ValueTask<SegmentReadLeaseRecord?> AcquireSegmentReadLeaseAsync(
        SegmentId segmentId,
        TimeSpan leaseDuration,
        CancellationToken ct = default) =>
        AcquireSegmentReadLeaseAsync(segmentId, ct);

    /// <summary>
    /// Renews an active (unexpired) segment reader lease by <paramref name="leaseDuration"/>.
    /// Returns <see langword="false"/> if the lease was already released or has already expired.
    /// </summary>
    ValueTask<bool> RenewSegmentReadLeaseAsync(
        long leaseId,
        TimeSpan leaseDuration,
        CancellationToken ct = default) =>
        ValueTask.FromResult(false);

    /// <summary>
    /// Releases a previously acquired <see cref="SegmentReadLeaseRecord"/>.
    /// </summary>
    ValueTask ReleaseSegmentReadLeaseAsync(
        long leaseId,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically updates the segment manifest via compare-and-swap on <c>manifest_generation</c> and queues the
    /// superseded generation for deferred deletion once active readers drain (<c>R16</c>).
    /// </summary>
    ValueTask<SegmentManifestRecord?> SwitchSegmentManifestAtomicallyAsync(
        SwitchSegmentManifestRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Sweeps retired segment generations whose active reader leases have drained to zero and invokes
    /// <paramref name="deleteOldObjectAsync"/> for each safe deletion target.
    /// </summary>
    ValueTask<int> SweepRetiredSegmentsAsync(
        Func<string, string, CancellationToken, ValueTask<bool>> deleteOldObjectAsync,
        CancellationToken ct = default);
}
