using System.Buffers;
using System.Globalization;
using System.IO.Compression;

namespace Maguire.Transport.Http.Internal;

/// <summary>
/// Forward-only wrapper stream enforcing per-read idle timeout using a single reusable
/// <see cref="CancellationTokenSource"/> across reads (eliminating per-chunk CTS/timer allocations)
/// while preserving caller cancellation semantics.
/// </summary>
internal sealed class IdleTimeoutStream : Stream
{
    private static readonly Action<object?> CancelCtsSafely = static state =>
    {
        try
        {
            ((CancellationTokenSource)state!).Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    };

    private readonly Stream _inner;
    private readonly TimeSpan _readIdleTimeout;
    private readonly string _sanitizedUri;
    private CancellationTokenSource _idleCts = new();
    private int _disposed;

    public IdleTimeoutStream(
        Stream inner,
        TimeSpan readIdleTimeout,
        string sanitizedUri)
    {
        _inner = inner;
        _readIdleTimeout = readIdleTimeout;
        _sanitizedUri = sanitizedUri;
    }

    public override bool CanRead => Volatile.Read(ref _disposed) == 0 && _inner.CanRead;
    public override bool CanSeek => false;
    public override bool CanWrite => false;
    public override long Length => throw new NotSupportedException();
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ApplySyncReadTimeout();
        return _inner.Read(buffer, offset, count);
    }

    public override int Read(Span<byte> buffer)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ApplySyncReadTimeout();
        return _inner.Read(buffer);
    }

    private void ApplySyncReadTimeout()
    {
        if (!_inner.CanTimeout)
        {
            return;
        }

        if (_readIdleTimeout <= TimeSpan.Zero || _readIdleTimeout == Timeout.InfiniteTimeSpan)
        {
            _inner.ReadTimeout = Timeout.Infinite;
            return;
        }

        int timeoutMs = (int)Math.Clamp(Math.Ceiling(_readIdleTimeout.TotalMilliseconds), 1, int.MaxValue);
        if (_inner.ReadTimeout != timeoutMs)
        {
            _inner.ReadTimeout = timeoutMs;
        }
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (_readIdleTimeout <= TimeSpan.Zero || _readIdleTimeout == Timeout.InfiniteTimeSpan)
        {
            return await _inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        }

        CancellationTokenSource cts = _idleCts;
        if (!cts.TryReset())
        {
            cts.Dispose();
            cts = new CancellationTokenSource();
            _idleCts = cts;
        }

        using CancellationTokenRegistration regCaller = cancellationToken.CanBeCanceled
            ? cancellationToken.UnsafeRegister(CancelCtsSafely, cts)
            : default;

        cts.CancelAfter(_readIdleTimeout);

        try
        {
            return await _inner.ReadAsync(buffer, cts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"HTTP response body read timed out after {_readIdleTimeout.TotalMilliseconds:F0} ms for '{_sanitizedUri}'."),
                ex);
        }
        finally
        {
            try
            {
                if (!cts.IsCancellationRequested)
                {
                    cts.CancelAfter(Timeout.InfiniteTimeSpan);
                }
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            try
            {
                _inner.Dispose();
            }
            finally
            {
                _idleCts.Dispose();
            }
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            try
            {
                await _inner.DisposeAsync().ConfigureAwait(false);
            }
            finally
            {
                _idleCts.Dispose();
            }
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }
}

/// <summary>
/// Transparently counts raw compressed wire bytes read from the transport stream before decompression.
/// </summary>
internal sealed class CountingReadStream(Stream inner) : Stream
{
    private long _bytesRead;
    private int _disposed;

    public long BytesRead => Volatile.Read(ref _bytesRead);

    public override bool CanRead => Volatile.Read(ref _disposed) == 0 && inner.CanRead;
    public override bool CanSeek => false;
    public override bool CanWrite => false;
    public override long Length => throw new NotSupportedException();
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        int read = inner.Read(buffer, offset, count);
        if (read > 0)
        {
            Interlocked.Add(ref _bytesRead, read);
        }

        return read;
    }

    public override int Read(Span<byte> buffer)
    {
        int read = inner.Read(buffer);
        if (read > 0)
        {
            Interlocked.Add(ref _bytesRead, read);
        }

        return read;
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        int read = await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        if (read > 0)
        {
            Interlocked.Add(ref _bytesRead, read);
        }

        return read;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            inner.Dispose();
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            await inner.DisposeAsync().ConfigureAwait(false);
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }
}

/// <summary>
/// RFC 9110 §8.4 compliant HTTP <c>deflate</c> decoder supporting both RFC 1950 zlib streams and raw RFC 1951 deflate streams.
/// </summary>
internal sealed class AutoDeflateStream(Stream underlying) : Stream
{
    private Stream? _decoder;
    private bool _eofBeforeInit;
    private int _disposed;

    public override bool CanRead => Volatile.Read(ref _disposed) == 0;
    public override bool CanSeek => false;
    public override bool CanWrite => false;
    public override long Length => throw new NotSupportedException();
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

    public override int Read(Span<byte> buffer)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (_eofBeforeInit)
        {
            return 0;
        }

        _decoder ??= InitializeDecoderSync();
        return _decoder is null ? 0 : _decoder.Read(buffer);
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (_eofBeforeInit)
        {
            return 0;
        }

        _decoder ??= await InitializeDecoderAsync(cancellationToken).ConfigureAwait(false);
        return _decoder is null ? 0 : await _decoder.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            if (_decoder is not null)
            {
                _decoder.Dispose();
            }
            else
            {
                underlying.Dispose();
            }
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            if (_decoder is not null)
            {
                await _decoder.DisposeAsync().ConfigureAwait(false);
            }
            else
            {
                await underlying.DisposeAsync().ConfigureAwait(false);
            }
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }

    private Stream? InitializeDecoderSync()
    {
        byte[] header = new byte[2];
        int total = 0;
        while (total < 2)
        {
            int read = underlying.Read(header, total, 2 - total);
            if (read == 0)
            {
                break;
            }

            total += read;
        }

        if (total == 0)
        {
            _eofBeforeInit = true;
            return null;
        }

        return CreateDecoder(header, total);
    }

    private async ValueTask<Stream?> InitializeDecoderAsync(CancellationToken ct)
    {
        byte[] header = new byte[2];
        int total = 0;
        while (total < 2)
        {
            int read = await underlying.ReadAsync(header.AsMemory(total, 2 - total), ct).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            total += read;
        }

        if (total == 0)
        {
            _eofBeforeInit = true;
            return null;
        }

        return CreateDecoder(header, total);
    }

    private Stream CreateDecoder(byte[] header, int headerLen)
    {
        PrependedSmallBufferStream prepended = new(header, headerLen, underlying);
        bool isZlib = headerLen == 2 &&
                      (header[0] & 0x0F) == 8 &&
                      (header[0] >> 4) <= 7 &&
                      (((header[0] << 8) | header[1]) % 31) == 0;

        return isZlib
            ? new ZLibStream(prepended, CompressionMode.Decompress, leaveOpen: false)
            : new DeflateStream(prepended, CompressionMode.Decompress, leaveOpen: false);
    }

    private sealed class PrependedSmallBufferStream(byte[] prefix, int prefixLength, Stream tail) : Stream
    {
        private int _offset;
        private int _disposed;

        public override bool CanRead => Volatile.Read(ref _disposed) == 0;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            int rem = prefixLength - _offset;
            if (rem > 0)
            {
                int copy = Math.Min(rem, buffer.Length);
                prefix.AsSpan(_offset, copy).CopyTo(buffer);
                _offset += copy;
                return copy;
            }

            return tail.Read(buffer);
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int rem = prefixLength - _offset;
            if (rem > 0)
            {
                int copy = Math.Min(rem, buffer.Length);
                prefix.AsSpan(_offset, copy).CopyTo(buffer.Span);
                _offset += copy;
                return ValueTask.FromResult(copy);
            }

            return tail.ReadAsync(buffer, cancellationToken);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                tail.Dispose();
            }

            base.Dispose(disposing);
        }

        public override async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                await tail.DisposeAsync().ConfigureAwait(false);
            }

            await base.DisposeAsync().ConfigureAwait(false);
        }
    }
}

/// <summary>
/// Bounded decompression wrapper enforcing both <see cref="HttpTransportOptions.MaxDecompressedBytes"/> and
/// <see cref="HttpTransportOptions.MaxDecompressionRatio"/> against zip/gzip/deflate/brotli bombs (§9.1, §13.3).
/// </summary>
internal sealed class BoundedDecompressionStream : Stream
{
    private readonly Stream _decompressor;
    private readonly CountingReadStream _wireCounter;
    private readonly long _maxDecompressedBytes;
    private readonly double _maxDecompressionRatio;
    private readonly long _minRatioCheckBytes;
    private readonly string _sanitizedUri;
    private long _decompressedBytes;
    private int _disposed;

    private BoundedDecompressionStream(
        Stream decompressor,
        CountingReadStream wireCounter,
        long maxDecompressedBytes,
        double maxDecompressionRatio,
        long minRatioCheckBytes,
        string sanitizedUri)
    {
        _decompressor = decompressor;
        _wireCounter = wireCounter;
        _maxDecompressedBytes = maxDecompressedBytes;
        _maxDecompressionRatio = maxDecompressionRatio;
        _minRatioCheckBytes = minRatioCheckBytes;
        _sanitizedUri = sanitizedUri;
    }

    public static Stream WrapIfCompressed(
        Stream rawWireStream,
        IReadOnlyList<string> contentEncodings,
        HttpTransportOptions options,
        string sanitizedUri)
    {
        if (contentEncodings.Count == 0)
        {
            return rawWireStream;
        }

        List<string>? activeEncodings = null;
        for (int i = 0; i < contentEncodings.Count; i++)
        {
            string encoding = contentEncodings[i].Trim();
            if (encoding.Length == 0 || string.Equals(encoding, "identity", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            activeEncodings ??= [];
            activeEncodings.Add(encoding);
        }

        if (activeEncodings is null || activeEncodings.Count == 0)
        {
            return rawWireStream;
        }

        if (activeEncodings.Count > 2)
        {
            rawWireStream.Dispose();
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Excessive Content-Encoding chain depth ({activeEncodings.Count}) rejected for '{sanitizedUri}'."));
        }

        CountingReadStream wireCounter = new(rawWireStream);
        Stream current = wireCounter;

        try
        {
            // RFC 9110 §8.4: decode in reverse order of application, wrapping EVERY layer with
            // BoundedDecompressionStream against cumulative wire bytes so stacked Content-Encoding chains
            // (e.g. "gzip, br") can NEVER inflate an unbounded intermediate layer or compound past MaxDecompressionRatio.
            for (int i = activeEncodings.Count - 1; i >= 0; i--)
            {
                string enc = activeEncodings[i];
                Stream decompressor;
                if (string.Equals(enc, "gzip", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(enc, "x-gzip", StringComparison.OrdinalIgnoreCase))
                {
                    decompressor = new GZipStream(current, CompressionMode.Decompress, leaveOpen: false);
                }
                else if (string.Equals(enc, "deflate", StringComparison.OrdinalIgnoreCase))
                {
                    decompressor = new AutoDeflateStream(current);
                }
                else if (string.Equals(enc, "br", StringComparison.OrdinalIgnoreCase))
                {
                    decompressor = new BrotliStream(current, CompressionMode.Decompress, leaveOpen: false);
                }
                else
                {
                    throw new NotSupportedException(
                        $"Unsupported Content-Encoding '{enc}' returned by '{sanitizedUri}'.");
                }

                current = new BoundedDecompressionStream(
                    decompressor,
                    wireCounter,
                    options.MaxDecompressedBytes,
                    options.MaxDecompressionRatio,
                    options.MinDecompressionRatioCheckBytes,
                    sanitizedUri);
            }

            return current;
        }
        catch
        {
            current.Dispose();
            throw;
        }
    }

    public override bool CanRead => Volatile.Read(ref _disposed) == 0 && _decompressor.CanRead;
    public override bool CanSeek => false;
    public override bool CanWrite => false;
    public override long Length => throw new NotSupportedException();
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        int read = _decompressor.Read(buffer, offset, count);
        ValidateExpansion(read);
        return read;
    }

    public override int Read(Span<byte> buffer)
    {
        int read = _decompressor.Read(buffer);
        ValidateExpansion(read);
        return read;
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        int read = await _decompressor.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        ValidateExpansion(read);
        return read;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _decompressor.Dispose();
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            await _decompressor.DisposeAsync().ConfigureAwait(false);
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }

    private void ValidateExpansion(int newlyRead)
    {
        if (newlyRead <= 0)
        {
            return;
        }

        long totalDecompressed = Interlocked.Add(ref _decompressedBytes, newlyRead);
        if (totalDecompressed > _maxDecompressedBytes)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Decompressed response size ({totalDecompressed} bytes) exceeded MaxDecompressedBytes limit ({_maxDecompressedBytes} bytes) for '{_sanitizedUri}'."));
        }

        if (totalDecompressed >= _minRatioCheckBytes)
        {
            long rawCompressed = Math.Max(1L, _wireCounter.BytesRead);
            double ratio = (double)totalDecompressed / rawCompressed;
            if (ratio > _maxDecompressionRatio)
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Decompression ratio ({ratio:F1}x; {totalDecompressed}B / {rawCompressed}B) exceeded safety limit ({_maxDecompressionRatio:F1}x) for '{_sanitizedUri}'."));
            }
        }
    }
}
