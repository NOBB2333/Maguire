using System.Buffers;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ownership;

/// <summary>
/// Physical representation mode of a <see cref="ResponseBody"/>.
/// </summary>
public enum ResponseBodyKind
{
    /// <summary>
    /// No response payload.
    /// </summary>
    Empty = 0,

    /// <summary>
    /// Bounded in-memory buffer (<see cref="ReadOnlyMemory{T}"/> or <see cref="IMemoryOwner{T}"/>).
    /// </summary>
    Buffered = 1,

    /// <summary>
    /// Single-owner readable stream.
    /// </summary>
    Streaming = 2,

    /// <summary>
    /// Committed immutable object reference in external storage.
    /// </summary>
    Stored = 3,
}

/// <summary>
/// Single-owner representation of a response payload supporting <see cref="ResponseBodyKind.Empty"/>,
/// <see cref="ResponseBodyKind.Buffered"/>, <see cref="ResponseBodyKind.Streaming"/>, and <see cref="ResponseBodyKind.Stored"/>,
/// with one-time ownership consumption/transfer, idempotent disposal, and guaranteed single byte-credit release.
/// </summary>
public sealed class ResponseBody : IAsyncDisposable, IDisposable
{
    private IMemoryOwner<byte>? _memoryOwner;
    private ReadOnlyMemory<byte> _bufferedSlice;
    private Stream? _stream;
    private readonly StoredObjectRef? _storedRef;
    private readonly Action<long>? _onBytesReleased;
    private readonly long _reservedBytes;
    private readonly bool _clearOnDispose;
    private int _consumed;
    private int _disposed;
    private int _releaseInvoked;

    private ResponseBody(
        ResponseBodyKind kind,
        IMemoryOwner<byte>? memoryOwner,
        ReadOnlyMemory<byte> bufferedSlice,
        Stream? stream,
        long? knownLength,
        StoredObjectRef? storedRef,
        Action<long>? onBytesReleased,
        long reservedBytes,
        bool clearOnDispose = false)
    {
        Kind = kind;
        _memoryOwner = memoryOwner;
        _bufferedSlice = bufferedSlice;
        _stream = stream;
        KnownLength = knownLength;
        _storedRef = storedRef;
        _onBytesReleased = onBytesReleased;
        _reservedBytes = reservedBytes;
        _clearOnDispose = clearOnDispose;
    }

    /// <summary>
    /// Gets the physical representation kind of this response body.
    /// </summary>
    public ResponseBodyKind Kind { get; }

    /// <summary>
    /// Gets the known payload length in bytes when available.
    /// </summary>
    public long? KnownLength { get; }

    /// <summary>
    /// Gets the reserved byte-budget amount tracked for release on disposal.
    /// </summary>
    public long ReservedBytes => _reservedBytes;

    /// <summary>
    /// Gets a value indicating whether the underlying owned memory buffer is zeroed before disposal.
    /// </summary>
    public bool ClearOnDispose => _clearOnDispose;

    /// <summary>
    /// Gets a value indicating whether ownership of the body payload has already been consumed or transferred.
    /// </summary>
    public bool IsConsumed => Volatile.Read(ref _consumed) != 0;

    /// <summary>
    /// Gets a value indicating whether this instance has been disposed.
    /// </summary>
    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    /// <summary>
    /// Creates an empty <see cref="ResponseBody"/>.
    /// </summary>
    /// <param name="onBytesReleased">Optional byte-credit release callback invoked once on disposal.</param>
    /// <param name="reservedBytes">Reserved byte count to pass to <paramref name="onBytesReleased"/>.</param>
    /// <returns>An empty <see cref="ResponseBody"/>.</returns>
    public static ResponseBody Empty(Action<long>? onBytesReleased = null, long reservedBytes = 0)
    {
        if (reservedBytes < 0)
        {
            onBytesReleased?.Invoke(0);
            throw new ArgumentOutOfRangeException(nameof(reservedBytes));
        }

        return new ResponseBody(
            ResponseBodyKind.Empty,
            memoryOwner: null,
            bufferedSlice: ReadOnlyMemory<byte>.Empty,
            stream: null,
            knownLength: 0,
            storedRef: null,
            onBytesReleased: onBytesReleased,
            reservedBytes: reservedBytes);
    }

    /// <summary>
    /// Creates a buffered <see cref="ResponseBody"/> backed by <see cref="ReadOnlyMemory{T}"/>.
    /// </summary>
    /// <param name="buffer">Payload bytes.</param>
    /// <param name="onBytesReleased">Optional byte-credit release callback invoked once on disposal.</param>
    /// <param name="reservedBytes">Optional reserved byte count (defaults to <paramref name="buffer"/> length).</param>
    /// <returns>A buffered <see cref="ResponseBody"/>.</returns>
    public static ResponseBody FromMemory(
        ReadOnlyMemory<byte> buffer,
        Action<long>? onBytesReleased = null,
        long? reservedBytes = null)
    {
        long bytesToRelease = reservedBytes ?? buffer.Length;
        if (bytesToRelease < 0)
        {
            onBytesReleased?.Invoke(0);
            throw new ArgumentOutOfRangeException(nameof(reservedBytes));
        }

        return new ResponseBody(
            ResponseBodyKind.Buffered,
            memoryOwner: null,
            bufferedSlice: buffer,
            stream: null,
            knownLength: buffer.Length,
            storedRef: null,
            onBytesReleased: onBytesReleased,
            reservedBytes: bytesToRelease);
    }

    /// <summary>
    /// Creates a buffered <see cref="ResponseBody"/> taking ownership of an <see cref="IMemoryOwner{T}"/>.
    /// </summary>
    /// <param name="owner">Pooled or owned memory buffer.</param>
    /// <param name="length">Actual valid payload length within <paramref name="owner"/>.</param>
    /// <param name="onBytesReleased">Optional byte-credit release callback invoked once on disposal.</param>
    /// <param name="reservedBytes">Optional reserved byte count (defaults to rented capacity; must be at least <paramref name="owner"/> capacity).</param>
    /// <returns>A buffered <see cref="ResponseBody"/>.</returns>
    public static ResponseBody FromMemoryOwner(
        IMemoryOwner<byte> owner,
        int length,
        Action<long>? onBytesReleased = null,
        long? reservedBytes = null) =>
        FromMemoryOwner(owner, length, onBytesReleased, reservedBytes, clearOnDispose: false);

    /// <summary>
    /// Creates a buffered <see cref="ResponseBody"/> taking ownership of an <see cref="IMemoryOwner{T}"/>,
    /// optionally zeroing the underlying buffer before disposing <paramref name="owner"/>.
    /// </summary>
    /// <param name="owner">Pooled or owned memory buffer.</param>
    /// <param name="length">Actual valid payload length within <paramref name="owner"/>.</param>
    /// <param name="onBytesReleased">Optional byte-credit release callback invoked once on disposal.</param>
    /// <param name="reservedBytes">Optional reserved byte count (defaults to rented capacity; must be at least <paramref name="owner"/> capacity).</param>
    /// <param name="clearOnDispose">Whether to zero the underlying buffer before disposing <paramref name="owner"/>.</param>
    /// <returns>A buffered <see cref="ResponseBody"/>.</returns>
    public static ResponseBody FromMemoryOwner(
        IMemoryOwner<byte> owner,
        int length,
        Action<long>? onBytesReleased,
        long? reservedBytes,
        bool clearOnDispose)
    {
        ArgumentNullException.ThrowIfNull(owner);
        int ownerCapacity = owner.Memory.Length;
        long bytesToRelease = reservedBytes ?? ownerCapacity;
        if (length < 0 || length > ownerCapacity)
        {
            try
            {
                if (clearOnDispose)
                {
                    owner.Memory.Span.Clear();
                }

                owner.Dispose();
            }
            finally
            {
                onBytesReleased?.Invoke(Math.Max(0, bytesToRelease));
            }

            throw new ArgumentOutOfRangeException(nameof(length), "Payload length must be within owner memory capacity.");
        }

        if (bytesToRelease < ownerCapacity)
        {
            try
            {
                if (clearOnDispose)
                {
                    owner.Memory.Span.Clear();
                }

                owner.Dispose();
            }
            finally
            {
                onBytesReleased?.Invoke(Math.Max(0, bytesToRelease));
            }

            throw new ArgumentOutOfRangeException(
                nameof(reservedBytes),
                reservedBytes,
                $"ReservedBytes ({bytesToRelease}) must be at least owner memory capacity ({ownerCapacity}).");
        }

        return new ResponseBody(
            ResponseBodyKind.Buffered,
            memoryOwner: owner,
            bufferedSlice: owner.Memory[..length],
            stream: null,
            knownLength: length,
            storedRef: null,
            onBytesReleased: onBytesReleased,
            reservedBytes: bytesToRelease,
            clearOnDispose: clearOnDispose);
    }

    /// <summary>
    /// Creates a streaming <see cref="ResponseBody"/> taking single-owner responsibility for <paramref name="stream"/>.
    /// </summary>
    /// <param name="stream">Readable response stream.</param>
    /// <param name="knownLength">Optional known payload byte length.</param>
    /// <param name="onBytesReleased">Optional byte-credit release callback invoked once on disposal.</param>
    /// <param name="reservedBytes">Reserved byte credit count.</param>
    /// <returns>A streaming <see cref="ResponseBody"/>.</returns>
    public static ResponseBody FromStream(
        Stream stream,
        long? knownLength = null,
        Action<long>? onBytesReleased = null,
        long reservedBytes = 0)
    {
        ArgumentNullException.ThrowIfNull(stream);
        if (!stream.CanRead || knownLength < 0 || reservedBytes < 0)
        {
            try
            {
                stream.Dispose();
            }
            finally
            {
                onBytesReleased?.Invoke(Math.Max(0, reservedBytes));
            }

            if (!stream.CanRead)
            {
                throw new ArgumentException("Stream must be readable.", nameof(stream));
            }

            throw new ArgumentOutOfRangeException(knownLength < 0 ? nameof(knownLength) : nameof(reservedBytes));
        }

        return new ResponseBody(
            ResponseBodyKind.Streaming,
            memoryOwner: null,
            bufferedSlice: ReadOnlyMemory<byte>.Empty,
            stream: stream,
            knownLength: knownLength,
            storedRef: null,
            onBytesReleased: onBytesReleased,
            reservedBytes: reservedBytes);
    }

    /// <summary>
    /// Creates a stored <see cref="ResponseBody"/> backed by an immutable object reference.
    /// </summary>
    /// <param name="storedRef">Committed stored object reference.</param>
    /// <param name="onBytesReleased">Optional byte-credit release callback invoked once on disposal.</param>
    /// <param name="reservedBytes">Reserved byte count.</param>
    /// <returns>A stored <see cref="ResponseBody"/>.</returns>
    public static ResponseBody FromStored(
        StoredObjectRef storedRef,
        Action<long>? onBytesReleased = null,
        long reservedBytes = 0)
    {
        ArgumentNullException.ThrowIfNull(storedRef);
        ArgumentOutOfRangeException.ThrowIfNegative(reservedBytes);

        return new ResponseBody(
            ResponseBodyKind.Stored,
            memoryOwner: null,
            bufferedSlice: ReadOnlyMemory<byte>.Empty,
            stream: null,
            knownLength: storedRef.LengthBytes,
            storedRef: storedRef,
            onBytesReleased: onBytesReleased,
            reservedBytes: reservedBytes);
    }

    /// <summary>
    /// Consumes the buffered payload once while retaining disposal responsibility inside this instance.
    /// </summary>
    /// <returns>The buffered payload slice.</returns>
    public ReadOnlyMemory<byte> ConsumeBuffered()
    {
        EnsureConsumable(ResponseBodyKind.Buffered);
        return _bufferedSlice;
    }

    /// <summary>
    /// Consumes and transfers ownership of the underlying buffered memory out of this instance so disposal
    /// will not double-dispose the transferred <see cref="IMemoryOwner{T}"/>.
    /// </summary>
    /// <param name="owner">The transferred <see cref="IMemoryOwner{T}"/> if backed by one; otherwise <see langword="null"/>.</param>
    /// <returns>The buffered payload slice.</returns>
    public ReadOnlyMemory<byte> TransferBuffered(out IMemoryOwner<byte>? owner)
    {
        EnsureConsumable(ResponseBodyKind.Buffered);
        owner = _memoryOwner;
        ReadOnlyMemory<byte> slice = _bufferedSlice;
        _memoryOwner = null;
        _bufferedSlice = ReadOnlyMemory<byte>.Empty;
        return slice;
    }

    /// <summary>
    /// Consumes the single-owner stream once while retaining stream disposal inside this instance.
    /// </summary>
    /// <returns>The owned readable <see cref="Stream"/>.</returns>
    public Stream OpenStream()
    {
        EnsureConsumable(ResponseBodyKind.Streaming);
        return _stream ?? throw new InvalidOperationException("Streaming ResponseBody has no stream.");
    }

    /// <summary>
    /// Consumes and transfers ownership of the <see cref="Stream"/> out of this instance so disposal
    /// will not double-dispose the transferred stream.
    /// </summary>
    /// <returns>The transferred <see cref="Stream"/>.</returns>
    public Stream TransferStream()
    {
        EnsureConsumable(ResponseBodyKind.Streaming);
        Stream stream = _stream ?? throw new InvalidOperationException("Streaming ResponseBody has no stream.");
        _stream = null;
        return stream;
    }

    /// <summary>
    /// Returns the immutable <see cref="StoredObjectRef"/> for a <see cref="ResponseBodyKind.Stored"/> body.
    /// </summary>
    /// <returns>The stored object reference.</returns>
    public StoredObjectRef GetStoredRef()
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        if (Kind != ResponseBodyKind.Stored || _storedRef is null)
        {
            throw new InvalidOperationException($"ResponseBody kind is {Kind}, expected {ResponseBodyKind.Stored}.");
        }

        return _storedRef;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            DisposeMemoryOwner();
            _bufferedSlice = ReadOnlyMemory<byte>.Empty;

            _stream?.Dispose();
            _stream = null;
        }
        finally
        {
            InvokeReleaseOnce();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            DisposeMemoryOwner();
            _bufferedSlice = ReadOnlyMemory<byte>.Empty;

            if (_stream is not null)
            {
                Stream stream = _stream;
                _stream = null;
                await stream.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            InvokeReleaseOnce();
        }
    }

    private void EnsureConsumable(ResponseBodyKind expectedKind)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        if (Kind != expectedKind)
        {
            throw new InvalidOperationException($"ResponseBody kind is {Kind}, expected {expectedKind}.");
        }

        if (Interlocked.CompareExchange(ref _consumed, 1, 0) != 0)
        {
            throw new InvalidOperationException("ResponseBody ownership has already been consumed or transferred.");
        }
    }

    private void DisposeMemoryOwner()
    {
        IMemoryOwner<byte>? owner = _memoryOwner;
        _memoryOwner = null;
        if (owner is null)
        {
            return;
        }

        try
        {
            if (_clearOnDispose)
            {
                owner.Memory.Span.Clear();
            }
        }
        finally
        {
            owner.Dispose();
        }
    }

    private void InvokeReleaseOnce()
    {
        if (Interlocked.Exchange(ref _releaseInvoked, 1) == 0)
        {
            _onBytesReleased?.Invoke(_reservedBytes);
        }
    }
}
