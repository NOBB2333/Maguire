using System.Runtime.InteropServices;
using Maguire.Abstractions.Identifiers;

namespace Maguire.Frontier;

/// <summary>
/// Bit-flags stored on an L1 <see cref="TaskDescriptor"/> without expanding struct size.
/// </summary>
[Flags]
public enum TaskDescriptorFlags : ushort
{
    /// <summary>
    /// No flags set.
    /// </summary>
    None = 0,

    /// <summary>
    /// Task belongs to a retry attempt.
    /// </summary>
    IsRetry = 1 << 0,

    /// <summary>
    /// Task has an explicit session affinity requirement.
    /// </summary>
    HasSessionAffinity = 1 << 1,

    /// <summary>
    /// Task represents a streaming or large asset download.
    /// </summary>
    IsAssetDownload = 1 << 2,
}

/// <summary>
/// Compact 40-byte L1 hot-queue task descriptor (<c>TECHNICAL-SPEC.md</c> §7.1, <c>P05</c>).
/// Contains strictly value fields with zero heap object references so L1 queues remain bounded and GC-light.
/// </summary>
/// <param name="TaskId">Authoritative 64-bit task identifier (8 bytes).</param>
/// <param name="LeaseEpoch">Active attempt fencing epoch (8 bytes).</param>
/// <param name="PayloadRef">Compact payload/spec reference or L3 ordinal (8 bytes).</param>
/// <param name="DueUnixMs">Due timestamp in UTC Unix milliseconds (8 bytes).</param>
/// <param name="RouteKey">Deterministic 32-bit partition/source routing key (4 bytes).</param>
/// <param name="PriorityBucket">Normalized scheduling priority bucket (2 bytes).</param>
/// <param name="Flags">Compact descriptor flags (2 bytes).</param>
[StructLayout(LayoutKind.Sequential)]
public readonly record struct TaskDescriptor(
    GlobalTaskId TaskId,
    AttemptEpoch LeaseEpoch,
    long PayloadRef,
    long DueUnixMs,
    uint RouteKey,
    short PriorityBucket,
    ushort Flags);
