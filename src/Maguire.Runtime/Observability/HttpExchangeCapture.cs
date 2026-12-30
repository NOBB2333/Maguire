using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Runtime.Observability;

/// <summary>
/// Generates collision-free, monotonically sortable positive 64-bit identifiers for <c>runtime.http_exchange</c>
/// without per-request database round-trips.
/// </summary>
internal static class ExchangeIdGenerator
{
    private const long EpochMs = 1_700_000_000_000L;
    private const int SeqBits = 12;
    private const long SeqMask = (1L << SeqBits) - 1;
    private const int WorkerBits = 10;
    private const long WorkerMask = (1L << WorkerBits) - 1;

    private static readonly long WorkerSalt = ComputeWorkerSalt();
    private static readonly Lock Gate = new();
    private static long _lastMs;
    private static long _sequence;

    public static long NextId()
    {
        long nowMs = Math.Max(1L, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - EpochMs);
        using (Gate.EnterScope())
        {
            if (nowMs < _lastMs)
            {
                nowMs = _lastMs;
            }

            if (nowMs == _lastMs)
            {
                _sequence = (_sequence + 1) & SeqMask;
                if (_sequence == 0)
                {
                    nowMs = _lastMs + 1;
                }
            }
            else
            {
                _sequence = 0;
            }

            _lastMs = nowMs;
            return (nowMs << (WorkerBits + SeqBits)) | (WorkerSalt << SeqBits) | _sequence;
        }
    }

    private static long ComputeWorkerSalt()
    {
        int hash = HashCode.Combine(Environment.MachineName, Environment.ProcessId, Guid.NewGuid().GetHashCode());
        return ((uint)hash) & WorkerMask;
    }
}

/// <summary>
/// Cached host metadata attached to every captured <see cref="HttpExchangeRecord"/>.
/// </summary>
internal static class WorkerHostMetadata
{
    private static readonly Lazy<string?> CachedIp = new(ResolveBestEffortWorkerIp);

    public static string HostName { get; } = string.IsNullOrWhiteSpace(Environment.MachineName)
        ? "unknown-host"
        : Environment.MachineName;

    public static string? WorkerIp => CachedIp.Value;

    private static string? ResolveBestEffortWorkerIp()
    {
        try
        {
            IPAddress[] addresses = Dns.GetHostAddresses(Dns.GetHostName());
            IPAddress? ipv6Fallback = null;
            foreach (IPAddress addr in addresses)
            {
                if (IPAddress.IsLoopback(addr))
                {
                    continue;
                }

                if (addr.AddressFamily == AddressFamily.InterNetwork)
                {
                    return addr.ToString();
                }

                if (addr.AddressFamily == AddressFamily.InterNetworkV6 && !addr.IsIPv6LinkLocal && ipv6Fallback is null)
                {
                    ipv6Fallback = addr;
                }
            }

            return ipv6Fallback?.ToString();
        }
        catch
        {
            return null;
        }
    }
}

/// <summary>
/// Redacts sensitive headers and formats bounded text/binary bodies for <c>runtime.http_exchange</c>.
/// </summary>
public static class HttpExchangeSanitizer
{
    private const string RedactedValue = "[REDACTED]";
    private static readonly UTF8Encoding LenientUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: false);

    /// <summary>
    /// Serializes HTTP headers to JSON while replacing sensitive credential header values with <c>[REDACTED]</c>.
    /// </summary>
    public static string RedactHeadersToJson(IReadOnlyDictionary<string, IReadOnlyList<string>>? headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return "{}";
        }

        Dictionary<string, string[]> redacted = new(headers.Count, StringComparer.OrdinalIgnoreCase);
        foreach ((string name, IReadOnlyList<string> values) in headers)
        {
            if (IsSensitiveHeader(name))
            {
                redacted[name] = [RedactedValue];
            }
            else
            {
                string[] copy = new string[values.Count];
                for (int i = 0; i < values.Count; i++)
                {
                    copy[i] = values[i];
                }

                redacted[name] = copy;
            }
        }

        return JsonSerializer.Serialize(redacted);
    }

    /// <summary>
    /// Returns whether the header name holds sensitive credential material requiring redaction.
    /// </summary>
    public static bool IsSensitiveHeader(string? name) => LogRedactor.IsSensitiveKey(name);

    /// <summary>
    /// Captures and bounds a request body according to <paramref name="maxCapturedBytes"/>.
    /// </summary>
    public static (string? ContentType, long Bytes, string? Body, bool Truncated) CaptureRequestBody(
        RequestBodySpec? spec,
        IReadOnlyDictionary<string, IReadOnlyList<string>>? headers,
        int maxCapturedBytes,
        bool includeBody)
    {
        string? contentType = spec?.ContentType;
        if (string.IsNullOrWhiteSpace(contentType) && headers is not null)
        {
            foreach ((string key, IReadOnlyList<string> values) in headers)
            {
                if (string.Equals(key, "Content-Type", StringComparison.OrdinalIgnoreCase) && values.Count > 0)
                {
                    contentType = values[0];
                    break;
                }
            }
        }

        if (spec is null || spec.Kind == RequestBodyKind.Empty)
        {
            return (contentType, 0, null, false);
        }

        if (spec.Kind == RequestBodyKind.FormUrlEncoded)
        {
            string? effectiveCt = string.IsNullOrWhiteSpace(contentType) ? "application/x-www-form-urlencoded" : contentType;
            StringBuilder sb = new();
            if (spec.FormFields is not null)
            {
                for (int i = 0; i < spec.FormFields.Count; i++)
                {
                    if (i > 0)
                    {
                        sb.Append('&');
                    }

                    KeyValuePair<string, string> kv = spec.FormFields[i];
                    sb.Append(Uri.EscapeDataString(kv.Key));
                    sb.Append('=');
                    sb.Append(Uri.EscapeDataString(LogRedactor.IsSensitiveKey(kv.Key) ? RedactedValue : kv.Value));
                }
            }

            byte[] encoded = Encoding.UTF8.GetBytes(sb.ToString());
            if (!includeBody)
            {
                return (effectiveCt, encoded.LongLength, null, false);
            }

            return CapturePayloadBytes(encoded, effectiveCt, maxCapturedBytes);
        }

        if (spec.Kind == RequestBodyKind.StoredRef)
        {
            long bytes = spec.StoredRef?.LengthBytes ?? 0;
            return (contentType, bytes, includeBody ? $"[stored-ref {bytes} bytes]" : null, false);
        }

        ReadOnlyMemory<byte> payload = spec.PayloadBytes;
        if (string.IsNullOrWhiteSpace(contentType) && spec.Kind == RequestBodyKind.Utf8Json)
        {
            contentType = "application/json";
        }

        if (!includeBody)
        {
            return (contentType, payload.Length, null, false);
        }

        return CapturePayloadBytes(payload.Span, contentType, maxCapturedBytes);
    }

    /// <summary>
    /// Captures and bounds a response payload as UTF-8 text or a binary placeholder marker.
    /// </summary>
    public static (string? Body, bool Truncated) CaptureResponseBody(
        ReadOnlySpan<byte> payload,
        long totalBytes,
        string? contentType,
        int maxCapturedBytes,
        bool includeBody)
    {
        if (!includeBody || totalBytes <= 0)
        {
            return (null, false);
        }

        if (!IsTextLikeContentType(contentType) && !LooksLikeUtf8Text(payload))
        {
            string ctLabel = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType.Trim();
            return ($"[binary {ctLabel} {totalBytes} bytes]", false);
        }

        int cap = Math.Max(0, maxCapturedBytes);
        bool truncated = payload.Length > cap || totalBytes > cap;
        ReadOnlySpan<byte> slice = payload.Length > cap ? payload[..cap] : payload;
        return (LenientUtf8.GetString(slice), truncated);
    }

    private static (string? ContentType, long Bytes, string? Body, bool Truncated) CapturePayloadBytes(
        ReadOnlySpan<byte> payload,
        string? contentType,
        int maxCapturedBytes)
    {
        long totalBytes = payload.Length;
        if (totalBytes == 0)
        {
            return (contentType, 0, null, false);
        }

        (string? body, bool truncated) = CaptureResponseBody(payload, totalBytes, contentType, maxCapturedBytes, includeBody: true);
        return (contentType, totalBytes, body, truncated);
    }

    /// <summary>
    /// Returns whether <paramref name="contentType"/> represents a text-like media type suitable for UTF-8 capture.
    /// </summary>
    public static bool IsTextLikeContentType(string? contentType)
    {
        if (string.IsNullOrWhiteSpace(contentType))
        {
            return false;
        }

        string lower = contentType.Trim().ToLowerInvariant();
        int semi = lower.IndexOf(';');
        if (semi >= 0)
        {
            lower = lower[..semi].Trim();
        }

        return lower.StartsWith("text/", StringComparison.Ordinal) ||
               lower.Contains("json", StringComparison.Ordinal) ||
               lower.Contains("xml", StringComparison.Ordinal) ||
               lower.Contains("html", StringComparison.Ordinal) ||
               lower.Contains("javascript", StringComparison.Ordinal) ||
               lower.Contains("x-www-form-urlencoded", StringComparison.Ordinal) ||
               lower.Contains("csv", StringComparison.Ordinal) ||
               lower.Contains("yaml", StringComparison.Ordinal) ||
               lower.Contains("svg", StringComparison.Ordinal);
    }

    private static bool LooksLikeUtf8Text(ReadOnlySpan<byte> data)
    {
        int checkLen = Math.Min(data.Length, 256);
        if (checkLen == 0)
        {
            return true;
        }

        for (int i = 0; i < checkLen; i++)
        {
            byte b = data[i];
            if (b == 0)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Returns whether an exchange with the given status and error category should be persisted at <paramref name="level"/>.
    /// </summary>
    public static bool ShouldPersist(HttpTraceCaptureLevel level, int? statusCode, string? errorCategory) => level switch
    {
        HttpTraceCaptureLevel.Off => false,
        HttpTraceCaptureLevel.ErrorsOnly => errorCategory is not null || (statusCode.HasValue && statusCode.Value >= 400),
        HttpTraceCaptureLevel.MetadataOnly => true,
        HttpTraceCaptureLevel.Full => true,
        _ => true,
    };

    /// <summary>
    /// Returns whether request/response bodies should be persisted at <paramref name="level"/>.
    /// </summary>
    public static bool ShouldCaptureBodies(HttpTraceCaptureLevel level) =>
        level is HttpTraceCaptureLevel.Full or HttpTraceCaptureLevel.ErrorsOnly;
}

/// <summary>
/// Async-flow-scoped collector gathering all <see cref="HttpExchangeRecord"/> instances produced during
/// a single <see cref="Execution.ExecutionEngine"/> Task attempt so they can be flushed deterministically
/// before committing the attempt (eliminating read-after-complete races).
/// </summary>
public sealed class AttemptHttpExchangeScope : IDisposable
{
    private static readonly AsyncLocal<AttemptHttpExchangeScope?> ActiveScope = new();

    private readonly AttemptHttpExchangeScope? _previous;
    private readonly Lock _gate = new();
    private readonly List<HttpExchangeRecord> _records = [];
    private readonly List<Action> _finalizers = [];
    private long? _lastExchangeId;
    private int _hopCounter;
    private bool _disposed;

    private AttemptHttpExchangeScope(int partitionId)
    {
        PartitionId = partitionId;
        _previous = ActiveScope.Value;
        ActiveScope.Value = this;
    }

    /// <summary>
    /// Gets the partition identifier of the owning task attempt.
    /// </summary>
    public int PartitionId { get; }

    /// <summary>
    /// Gets the currently active <see cref="AttemptHttpExchangeScope"/> on this async flow, if any.
    /// </summary>
    public static AttemptHttpExchangeScope? Current => ActiveScope.Value;

    /// <summary>
    /// Begins a new attempt-scoped exchange collector.
    /// </summary>
    public static AttemptHttpExchangeScope Begin(int partitionId = 0) => new(partitionId);

    /// <summary>
    /// Gets the last recorded <c>exchange_id</c> for this attempt, when any HTTP exchange was captured.
    /// </summary>
    public long? LastExchangeId
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _lastExchangeId;
            }
        }
    }

    /// <summary>
    /// Allocates the next monotonic <c>hop_index</c> within this attempt.
    /// </summary>
    public short NextHopIndex()
    {
        int next = Interlocked.Increment(ref _hopCounter) - 1;
        return (short)Math.Clamp(next, 0, short.MaxValue);
    }

    /// <summary>
    /// Records an exchange completed within this attempt.
    /// </summary>
    public void Record(HttpExchangeRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        using (_gate.EnterScope())
        {
            _records.Add(record);
            _lastExchangeId = record.ExchangeId;
        }
    }

    /// <summary>
    /// Reserves an <c>exchange_id</c> as the latest exchange and registers a finalizer invoked before flush
    /// (used for streaming responses whose body finishes reading during handler execution).
    /// </summary>
    public void RegisterPending(long exchangeId, Action finalize)
    {
        ArgumentNullException.ThrowIfNull(finalize);
        using (_gate.EnterScope())
        {
            _lastExchangeId = exchangeId;
            _finalizers.Add(finalize);
        }
    }

    /// <summary>
    /// Finalizes any pending streaming captures and returns a snapshot of all recorded exchanges, clearing the buffer.
    /// </summary>
    public IReadOnlyList<HttpExchangeRecord> Drain()
    {
        Action[] pending;
        using (_gate.EnterScope())
        {
            pending = _finalizers.Count == 0 ? [] : _finalizers.ToArray();
            _finalizers.Clear();
        }

        for (int i = 0; i < pending.Length; i++)
        {
            pending[i]();
        }

        using (_gate.EnterScope())
        {
            if (_records.Count == 0)
            {
                return Array.Empty<HttpExchangeRecord>();
            }

            HttpExchangeRecord[] snapshot = _records.ToArray();
            _records.Clear();
            return snapshot;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (!_disposed)
        {
            _disposed = true;
            ActiveScope.Value = _previous;
        }
    }
}

/// <summary>
/// Non-intrusive tee stream that captures up to <c>maxCapturedBytes</c> of a streaming HTTP response
/// as the consumer reads it, invoking <c>onCompleted</c> once when finished or disposed.
/// </summary>
internal sealed class CapturingReadStream : Stream
{
    private readonly Stream _inner;
    private readonly int _maxCapturedBytes;
    private readonly bool _captureBody;
    private readonly Action<byte[], long, string?> _onCompleted;
    private readonly MemoryStream? _captureBuffer;
    private long _totalBytesRead;
    private int _completed;

    public CapturingReadStream(
        Stream inner,
        int maxCapturedBytes,
        bool captureBody,
        Action<byte[], long, string?> onCompleted)
    {
        _inner = inner;
        _maxCapturedBytes = Math.Max(0, maxCapturedBytes);
        _captureBody = captureBody && _maxCapturedBytes > 0;
        _onCompleted = onCompleted;
        _captureBuffer = _captureBody ? new MemoryStream(Math.Min(_maxCapturedBytes, 8192)) : null;
    }

    public override bool CanRead => _inner.CanRead;
    public override bool CanSeek => _inner.CanSeek;
    public override bool CanWrite => _inner.CanWrite;
    public override long Length => _inner.Length;
    public override long Position
    {
        get => _inner.Position;
        set => _inner.Position = value;
    }

    public override void Flush() => _inner.Flush();
    public override long Seek(long offset, SeekOrigin origin) => _inner.Seek(offset, origin);
    public override void SetLength(long value) => _inner.SetLength(value);
    public override void Write(byte[] buffer, int offset, int count) => _inner.Write(buffer, offset, count);

    public override int Read(byte[] buffer, int offset, int count)
    {
        try
        {
            int read = _inner.Read(buffer, offset, count);
            RecordSlice(buffer.AsSpan(offset, read));
            return read;
        }
        catch (Exception ex)
        {
            CompleteOnce(ex.GetType().Name);
            throw;
        }
    }

    public override int Read(Span<byte> buffer)
    {
        try
        {
            int read = _inner.Read(buffer);
            RecordSlice(buffer[..read]);
            return read;
        }
        catch (Exception ex)
        {
            CompleteOnce(ex.GetType().Name);
            throw;
        }
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        try
        {
            int read = await _inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            RecordSlice(buffer.Span[..read]);
            return read;
        }
        catch (Exception ex)
        {
            CompleteOnce(ex.GetType().Name);
            throw;
        }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public void ForceComplete() => CompleteOnce(errorCategory: null);

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            CompleteOnce(errorCategory: null);
            _inner.Dispose();
            _captureBuffer?.Dispose();
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        CompleteOnce(errorCategory: null);
        await _inner.DisposeAsync().ConfigureAwait(false);
        if (_captureBuffer is not null)
        {
            await _captureBuffer.DisposeAsync().ConfigureAwait(false);
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }

    private void RecordSlice(ReadOnlySpan<byte> slice)
    {
        if (slice.IsEmpty)
        {
            CompleteOnce(errorCategory: null);
            return;
        }

        _totalBytesRead += slice.Length;
        if (_captureBuffer is not null)
        {
            long remaining = (_maxCapturedBytes + 1L) - _captureBuffer.Length;
            if (remaining > 0)
            {
                int toCopy = (int)Math.Min(remaining, slice.Length);
                _captureBuffer.Write(slice[..toCopy]);
            }
        }
    }

    private void CompleteOnce(string? errorCategory)
    {
        if (Interlocked.Exchange(ref _completed, 1) == 0)
        {
            byte[] captured = _captureBuffer is null ? [] : _captureBuffer.ToArray();
            _onCompleted(captured, _totalBytesRead, errorCategory);
        }
    }
}
