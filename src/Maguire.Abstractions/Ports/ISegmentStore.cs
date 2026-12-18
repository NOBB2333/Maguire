using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Immutable manifest describing a sealed L3 cold segment (<c>TECHNICAL-SPEC.md</c> §6.2.4, §12.5.2).
/// </summary>
/// <param name="SegmentId">Segment identifier.</param>
/// <param name="Version">Monotonic manifest format version.</param>
/// <param name="RecordCount">Number of records stored in the segment.</param>
/// <param name="ByteLength">Total byte length of the sealed segment.</param>
/// <param name="Checksum">SHA-256 checksum of the segment file.</param>
/// <param name="SealedAtUtc">UTC timestamp when sealed.</param>
public sealed record SegmentManifest(
    SegmentId SegmentId,
    int Version,
    long RecordCount,
    long ByteLength,
    AssetId Checksum,
    DateTimeOffset SealedAtUtc);

/// <summary>
/// Port for immutable L3 segment storage, sealing, manifest publication, and recovery.
/// </summary>
public interface ISegmentStore
{
    /// <summary>
    /// Appends payload bytes to an open staging segment and returns the starting byte offset.
    /// </summary>
    ValueTask<long> AppendAsync(
        SegmentId segmentId,
        ReadOnlyMemory<byte> payload,
        CancellationToken ct = default);

    /// <summary>
    /// Seals a staging segment, computes its checksum, and returns its <see cref="SegmentManifest"/>.
    /// </summary>
    ValueTask<SegmentManifest> SealAsync(
        SegmentId segmentId,
        long recordCount,
        CancellationToken ct = default);

    /// <summary>
    /// Reads a byte range from a sealed segment.
    /// </summary>
    ValueTask<int> ReadRangeAsync(
        SegmentId segmentId,
        long offset,
        Memory<byte> destination,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically publishes or switches a segment manifest.
    /// </summary>
    ValueTask PublishManifestAsync(
        SegmentManifest manifest,
        CancellationToken ct = default);

    /// <summary>
    /// Recovers the committed manifest for a segment if available.
    /// </summary>
    ValueTask<SegmentManifest?> RecoverManifestAsync(
        SegmentId segmentId,
        CancellationToken ct = default);
}
