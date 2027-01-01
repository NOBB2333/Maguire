using System.Buffers.Binary;
using System.Text;
using System.Text.Json;

namespace Maguire.JsSandbox.Node;

/// <summary>
/// 4-byte big-endian length-prefixed UTF-8 JSON framing codec over anonymous stdin/stdout pipes (<c>ADR-0018</c>).
/// </summary>
public static class JsFrameCodec
{
    /// <summary>
    /// Default maximum single frame payload size (256 KiB).
    /// </summary>
    public const int DefaultMaxFrameBytes = 256 * 1024;

    /// <summary>
    /// Writes a length-prefixed UTF-8 JSON frame to <paramref name="stream"/> and flushes it.
    /// </summary>
    public static async ValueTask WriteJsonFrameAsync<TPayload>(
        Stream stream,
        TPayload payload,
        int maxFrameBytes,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxFrameBytes);

        using BoundedMemoryStream bounded = new(maxFrameBytes);
        JsonSerializer.Serialize(bounded, payload);
        if (bounded.Length == 0 || bounded.Length > maxFrameBytes)
        {
            throw new InvalidOperationException(
                $"JS sandbox frame payload length {bounded.Length} exceeds allowed limit (1..{maxFrameBytes} bytes).");
        }

        byte[] header = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, (int)bounded.Length);
        await stream.WriteAsync(header, ct).ConfigureAwait(false);
        await stream.WriteAsync(bounded.ToWrittenMemory(), ct).ConfigureAwait(false);
        await stream.FlushAsync(ct).ConfigureAwait(false);
    }

    private sealed class BoundedMemoryStream(int maxBytes) : MemoryStream(Math.Min(maxBytes, 4096))
    {
        public override void Write(byte[] buffer, int offset, int count)
        {
            EnsureCapacity(count);
            base.Write(buffer, offset, count);
        }

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            EnsureCapacity(buffer.Length);
            base.Write(buffer);
        }

        public override void WriteByte(byte value)
        {
            EnsureCapacity(1);
            base.WriteByte(value);
        }

        public ReadOnlyMemory<byte> ToWrittenMemory() =>
            TryGetBuffer(out ArraySegment<byte> seg) ? seg.AsMemory() : ToArray();

        private void EnsureCapacity(int additional)
        {
            if (Length + additional > maxBytes)
            {
                throw new InvalidOperationException(
                    $"JS sandbox frame payload exceeded allowed limit of {maxBytes} bytes during serialization.");
            }
        }
    }

    /// <summary>
    /// Reads a single length-prefixed UTF-8 JSON frame from <paramref name="stream"/>.
    /// Returns <see langword="null"/> only on clean EOF before reading a length header.
    /// </summary>
    public static async ValueTask<JsonDocument?> ReadJsonFrameAsync(
        Stream stream,
        int maxFrameBytes,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxFrameBytes);

        byte[] header = new byte[4];
        int headerRead = await ReadExactOrEofAsync(stream, header, allowEofAtStart: true, ct).ConfigureAwait(false);
        if (headerRead == 0)
        {
            return null;
        }

        int payloadLength = BinaryPrimitives.ReadInt32BigEndian(header);
        if (payloadLength <= 0 || payloadLength > maxFrameBytes)
        {
            throw new InvalidDataException(
                $"Invalid JS sandbox response frame length: {payloadLength} (limit: {maxFrameBytes}).");
        }

        byte[] payload = new byte[payloadLength];
        await ReadExactOrEofAsync(stream, payload, allowEofAtStart: false, ct).ConfigureAwait(false);

        try
        {
            return JsonDocument.Parse(payload);
        }
        catch (JsonException ex)
        {
            string preview = Encoding.UTF8.GetString(payload, 0, Math.Min(payload.Length, 128));
            throw new InvalidDataException($"Corrupt JS sandbox JSON frame ({preview}): {ex.Message}", ex);
        }
    }

    private static async ValueTask<int> ReadExactOrEofAsync(
        Stream stream,
        byte[] buffer,
        bool allowEofAtStart,
        CancellationToken ct)
    {
        int offset = 0;
        while (offset < buffer.Length)
        {
            int read = await stream.ReadAsync(buffer.AsMemory(offset, buffer.Length - offset), ct).ConfigureAwait(false);
            if (read == 0)
            {
                if (allowEofAtStart && offset == 0)
                {
                    return 0;
                }

                throw new EndOfStreamException(
                    $"Unexpected EOF while reading JS sandbox frame ({offset}/{buffer.Length} bytes read).");
            }

            offset += read;
        }

        return offset;
    }
}
