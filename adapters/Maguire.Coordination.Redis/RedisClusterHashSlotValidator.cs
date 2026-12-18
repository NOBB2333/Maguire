using System.Text;

namespace Maguire.Coordination.Redis;

/// <summary>
/// Validates Redis Cluster CRC16 hash-slot co-location for multi-key atomic Lua scripts
/// (<c>TECHNICAL-SPEC.md</c> §12.3.4, <c>08-CONCURRENCY-OPTIONS.md</c>).
/// </summary>
public static class RedisClusterHashSlotValidator
{
    private const int SlotCount = 16384;

    /// <summary>
    /// Computes the exact Redis Cluster hash slot (<c>0 .. 16383</c>) using hash-tag extraction and CRC16-CCITT.
    /// </summary>
    public static int ComputeHashSlot(string key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        int openBrace = key.IndexOf('{', StringComparison.Ordinal);
        string hashTarget = key;
        if (openBrace >= 0)
        {
            int closeBrace = key.IndexOf('}', openBrace + 1);
            if (closeBrace > openBrace + 1)
            {
                hashTarget = key.Substring(openBrace + 1, closeBrace - openBrace - 1);
            }
        }

        byte[] bytes = Encoding.UTF8.GetBytes(hashTarget);
        ushort crc = ComputeCrc16Ccitt(bytes);
        return crc % SlotCount;
    }

    /// <summary>
    /// Verifies that all keys in <paramref name="keys"/> map to the exact same Redis Cluster hash slot.
    /// Throws <see cref="InvalidOperationException"/> on cross-slot mismatch.
    /// </summary>
    public static int EnsureSingleHashSlot(IReadOnlyList<string> keys)
    {
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Count == 0)
        {
            throw new ArgumentException("At least one Redis key is required.", nameof(keys));
        }

        int expectedSlot = ComputeHashSlot(keys[0]);
        for (int i = 1; i < keys.Count; i++)
        {
            int slot = ComputeHashSlot(keys[i]);
            if (slot != expectedSlot)
            {
                throw new InvalidOperationException(
                    $"Redis Cluster cross-slot Lua script rejected: key '{keys[i]}' maps to slot {slot}, expected slot {expectedSlot} (from '{keys[0]}').");
            }
        }

        return expectedSlot;
    }

    private static ushort ComputeCrc16Ccitt(ReadOnlySpan<byte> data)
    {
        ushort crc = 0;
        for (int i = 0; i < data.Length; i++)
        {
            crc ^= (ushort)(data[i] << 8);
            for (int bit = 0; bit < 8; bit++)
            {
                crc = (crc & 0x8000) != 0
                    ? (ushort)((crc << 1) ^ 0x1021)
                    : (ushort)(crc << 1);
            }
        }

        return crc;
    }
}
