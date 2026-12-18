using System.Buffers;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace Maguire.Runtime.Incremental;

/// <summary>
/// Deterministic UTF-8 binary canonical field encoder for Layer 4 business change detection
/// (<c>TECHNICAL-SPEC.md</c> §6.2.5, §11.1 #4).
/// Encodes fields directly into a reusable <see cref="ArrayBufferWriter{T}"/> with fixed version header,
/// normalized decimal scale, UTC tick normalization, and zero per-field <see cref="string"/> concatenation.
/// </summary>
public sealed class CanonicalBusinessFieldEncoder
{
    private const uint MagicHeader = 0x0142474D; // "MGB\x01" little-endian
    private const byte TagNull = 0x00;
    private const byte TagBool = 0x01;
    private const byte TagInt64 = 0x02;
    private const byte TagDecimal = 0x03;
    private const byte TagString = 0x04;
    private const byte TagUtcTimestamp = 0x05;

    private readonly ArrayBufferWriter<byte> _buffer;

    /// <summary>
    /// Initializes a new <see cref="CanonicalBusinessFieldEncoder"/> with the specified schema version.
    /// </summary>
    public CanonicalBusinessFieldEncoder(int schemaVersion = 1, int initialCapacity = 256)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCapacity);
        _buffer = new ArrayBufferWriter<byte>(initialCapacity);
        WriteHeader(schemaVersion);
    }

    /// <summary>
    /// Gets the currently encoded canonical bytes.
    /// </summary>
    public ReadOnlySpan<byte> WrittenSpan => _buffer.WrittenSpan;

    /// <summary>
    /// Resets the encoder for reuse with a new business record.
    /// </summary>
    public void Reset(int schemaVersion = 1)
    {
        _buffer.Clear();
        WriteHeader(schemaVersion);
    }

    /// <summary>
    /// Writes a canonical null marker.
    /// </summary>
    public CanonicalBusinessFieldEncoder WriteNull()
    {
        Span<byte> span = _buffer.GetSpan(1);
        span[0] = TagNull;
        _buffer.Advance(1);
        return this;
    }

    /// <summary>
    /// Writes a canonical boolean field.
    /// </summary>
    public CanonicalBusinessFieldEncoder WriteBoolean(bool value)
    {
        Span<byte> span = _buffer.GetSpan(2);
        span[0] = TagBool;
        span[1] = value ? (byte)1 : (byte)0;
        _buffer.Advance(2);
        return this;
    }

    /// <summary>
    /// Writes a canonical 64-bit signed integer field in little-endian order.
    /// </summary>
    public CanonicalBusinessFieldEncoder WriteInt64(long value)
    {
        Span<byte> span = _buffer.GetSpan(9);
        span[0] = TagInt64;
        BinaryPrimitives.WriteInt64LittleEndian(span[1..], value);
        _buffer.Advance(9);
        return this;
    }

    /// <summary>
    /// Writes a canonical <see cref="decimal"/> field with trailing fractional zeros and negative zero normalized
    /// so <c>199.50m</c> and <c>199.5m</c> produce identical hashes.
    /// </summary>
    public CanonicalBusinessFieldEncoder WriteDecimal(decimal value)
    {
        Span<int> bits = stackalloc int[4];
        decimal.GetBits(value, bits);

        uint lo = unchecked((uint)bits[0]);
        uint mid = unchecked((uint)bits[1]);
        uint hi = unchecked((uint)bits[2]);
        int flags = bits[3];
        bool isNegative = (flags & unchecked((int)0x80000000)) != 0;
        int scale = (flags >> 16) & 0x7F;

        if (lo == 0 && mid == 0 && hi == 0)
        {
            isNegative = false;
            scale = 0;
        }
        else
        {
            while (scale > 0)
            {
                if (!TryDivide96By10(lo, mid, hi, out uint nLo, out uint nMid, out uint nHi))
                {
                    break;
                }

                lo = nLo;
                mid = nMid;
                hi = nHi;
                scale--;
            }
        }

        Span<byte> span = _buffer.GetSpan(15);
        span[0] = TagDecimal;
        span[1] = isNegative ? (byte)1 : (byte)0;
        span[2] = (byte)scale;
        BinaryPrimitives.WriteUInt32LittleEndian(span[3..], lo);
        BinaryPrimitives.WriteUInt32LittleEndian(span[7..], mid);
        BinaryPrimitives.WriteUInt32LittleEndian(span[11..], hi);
        _buffer.Advance(15);
        return this;
    }

    /// <summary>
    /// Writes a canonical UTF-8 string field (or null marker when <paramref name="value"/> is <see langword="null"/>).
    /// </summary>
    public CanonicalBusinessFieldEncoder WriteString(string? value)
    {
        if (value is null)
        {
            return WriteNull();
        }

        int maxBytes = Encoding.UTF8.GetMaxByteCount(value.Length);
        Span<byte> span = _buffer.GetSpan(5 + maxBytes);
        span[0] = TagString;
        int written = Encoding.UTF8.GetBytes(value.AsSpan(), span[5..]);
        BinaryPrimitives.WriteInt32LittleEndian(span[1..], written);
        _buffer.Advance(5 + written);
        return this;
    }

    /// <summary>
    /// Writes a canonical UTC timestamp normalized to UTC ticks.
    /// </summary>
    public CanonicalBusinessFieldEncoder WriteUtcTimestamp(DateTimeOffset value)
    {
        Span<byte> span = _buffer.GetSpan(9);
        span[0] = TagUtcTimestamp;
        BinaryPrimitives.WriteInt64LittleEndian(span[1..], value.ToUniversalTime().UtcTicks);
        _buffer.Advance(9);
        return this;
    }

    /// <summary>
    /// Computes the lowercase 64-character SHA-256 hex <c>BusinessHash</c> over all written canonical fields.
    /// </summary>
    public string ComputeBusinessHashHex()
    {
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(_buffer.WrittenSpan, hash);
        return Convert.ToHexStringLower(hash);
    }

    private void WriteHeader(int schemaVersion)
    {
        Span<byte> span = _buffer.GetSpan(8);
        BinaryPrimitives.WriteUInt32LittleEndian(span, MagicHeader);
        BinaryPrimitives.WriteInt32LittleEndian(span[4..], schemaVersion);
        _buffer.Advance(8);
    }

    private static bool TryDivide96By10(
        uint lo,
        uint mid,
        uint hi,
        out uint qLo,
        out uint qMid,
        out uint qHi)
    {
        ulong rem = hi % 10;
        qHi = hi / 10;

        ulong midVal = (rem << 32) | mid;
        qMid = (uint)(midVal / 10);
        rem = midVal % 10;

        ulong loVal = (rem << 32) | lo;
        qLo = (uint)(loVal / 10);
        return loVal % 10 == 0;
    }
}
