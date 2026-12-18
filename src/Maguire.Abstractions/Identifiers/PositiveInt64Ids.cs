using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text.Json.Serialization;

namespace Maguire.Abstractions.Identifiers;

internal static class PositiveIdHelper
{
    internal static long Validate(long value, string paramName)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value, paramName);
        return value;
    }

    internal static T Parse<T>(string s, IFormatProvider? provider)
        where T : struct, IPositiveInt64Id<T>
    {
        ArgumentNullException.ThrowIfNull(s);
        if (!TryParse(s, provider, out T result))
        {
            throw new FormatException($"'{s}' is not a valid positive 64-bit {typeof(T).Name}.");
        }

        return result;
    }

    internal static bool TryParse<T>([NotNullWhen(true)] string? s, IFormatProvider? provider, out T result)
        where T : struct, IPositiveInt64Id<T>
    {
        if (!string.IsNullOrWhiteSpace(s) &&
            long.TryParse(s, NumberStyles.None, provider ?? CultureInfo.InvariantCulture, out long parsed) &&
            parsed > 0)
        {
            result = T.FromInt64(parsed);
            return true;
        }

        result = default;
        return false;
    }
}

/// <summary>
/// Cross-process stable, strictly positive 64-bit logical task identifier.
/// </summary>
[JsonConverter(typeof(PositiveInt64IdJsonConverter<GlobalTaskId>))]
public readonly record struct GlobalTaskId : IPositiveInt64Id<GlobalTaskId>, IComparable<GlobalTaskId>, IParsable<GlobalTaskId>
{
    /// <summary>
    /// Initializes a new <see cref="GlobalTaskId"/>.
    /// </summary>
    /// <param name="value">The strictly positive 64-bit task identifier.</param>
    public GlobalTaskId(long value) => Value = PositiveIdHelper.Validate(value, nameof(value));

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Gets a value indicating whether this instance holds a valid positive identifier.
    /// </summary>
    public bool IsValid => Value > 0;

    /// <inheritdoc />
    public static GlobalTaskId FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(GlobalTaskId other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <inheritdoc />
    public static GlobalTaskId Parse(string s, IFormatProvider? provider) => PositiveIdHelper.Parse<GlobalTaskId>(s, provider);

    /// <inheritdoc />
    public static bool TryParse([NotNullWhen(true)] string? s, IFormatProvider? provider, out GlobalTaskId result) =>
        PositiveIdHelper.TryParse(s, provider, out result);
}

/// <summary>
/// Strictly positive 64-bit execution run identifier.
/// </summary>
[JsonConverter(typeof(PositiveInt64IdJsonConverter<RunId>))]
public readonly record struct RunId : IPositiveInt64Id<RunId>, IComparable<RunId>, IParsable<RunId>
{
    /// <summary>
    /// Initializes a new <see cref="RunId"/>.
    /// </summary>
    /// <param name="value">The strictly positive 64-bit run identifier.</param>
    public RunId(long value) => Value = PositiveIdHelper.Validate(value, nameof(value));

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Gets a value indicating whether this instance holds a valid positive identifier.
    /// </summary>
    public bool IsValid => Value > 0;

    /// <inheritdoc />
    public static RunId FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(RunId other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <inheritdoc />
    public static RunId Parse(string s, IFormatProvider? provider) => PositiveIdHelper.Parse<RunId>(s, provider);

    /// <inheritdoc />
    public static bool TryParse([NotNullWhen(true)] string? s, IFormatProvider? provider, out RunId result) =>
        PositiveIdHelper.TryParse(s, provider, out result);
}

/// <summary>
/// Strictly positive 64-bit operation invocation correlation identifier.
/// </summary>
[JsonConverter(typeof(PositiveInt64IdJsonConverter<InvocationId>))]
public readonly record struct InvocationId : IPositiveInt64Id<InvocationId>, IComparable<InvocationId>, IParsable<InvocationId>
{
    /// <summary>
    /// Initializes a new <see cref="InvocationId"/>.
    /// </summary>
    /// <param name="value">The strictly positive 64-bit invocation identifier.</param>
    public InvocationId(long value) => Value = PositiveIdHelper.Validate(value, nameof(value));

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Gets a value indicating whether this instance holds a valid positive identifier.
    /// </summary>
    public bool IsValid => Value > 0;

    /// <inheritdoc />
    public static InvocationId FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(InvocationId other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <inheritdoc />
    public static InvocationId Parse(string s, IFormatProvider? provider) => PositiveIdHelper.Parse<InvocationId>(s, provider);

    /// <inheritdoc />
    public static bool TryParse([NotNullWhen(true)] string? s, IFormatProvider? provider, out InvocationId result) =>
        PositiveIdHelper.TryParse(s, provider, out result);
}

/// <summary>
/// Strictly positive 64-bit domain event idempotency identifier.
/// </summary>
[JsonConverter(typeof(PositiveInt64IdJsonConverter<EventId>))]
public readonly record struct EventId : IPositiveInt64Id<EventId>, IComparable<EventId>, IParsable<EventId>
{
    /// <summary>
    /// Initializes a new <see cref="EventId"/>.
    /// </summary>
    /// <param name="value">The strictly positive 64-bit event identifier.</param>
    public EventId(long value) => Value = PositiveIdHelper.Validate(value, nameof(value));

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Gets a value indicating whether this instance holds a valid positive identifier.
    /// </summary>
    public bool IsValid => Value > 0;

    /// <inheritdoc />
    public static EventId FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(EventId other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <inheritdoc />
    public static EventId Parse(string s, IFormatProvider? provider) => PositiveIdHelper.Parse<EventId>(s, provider);

    /// <inheritdoc />
    public static bool TryParse([NotNullWhen(true)] string? s, IFormatProvider? provider, out EventId result) =>
        PositiveIdHelper.TryParse(s, provider, out result);
}

/// <summary>
/// Strictly positive 64-bit L3 frontier block identifier.
/// </summary>
[JsonConverter(typeof(PositiveInt64IdJsonConverter<BlockId>))]
public readonly record struct BlockId : IPositiveInt64Id<BlockId>, IComparable<BlockId>, IParsable<BlockId>
{
    /// <summary>
    /// Initializes a new <see cref="BlockId"/>.
    /// </summary>
    /// <param name="value">The strictly positive 64-bit block identifier.</param>
    public BlockId(long value) => Value = PositiveIdHelper.Validate(value, nameof(value));

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Gets a value indicating whether this instance holds a valid positive identifier.
    /// </summary>
    public bool IsValid => Value > 0;

    /// <inheritdoc />
    public static BlockId FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(BlockId other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <inheritdoc />
    public static BlockId Parse(string s, IFormatProvider? provider) => PositiveIdHelper.Parse<BlockId>(s, provider);

    /// <inheritdoc />
    public static bool TryParse([NotNullWhen(true)] string? s, IFormatProvider? provider, out BlockId result) =>
        PositiveIdHelper.TryParse(s, provider, out result);
}

/// <summary>
/// Strictly positive 64-bit immutable L3 segment identifier.
/// </summary>
[JsonConverter(typeof(PositiveInt64IdJsonConverter<SegmentId>))]
public readonly record struct SegmentId : IPositiveInt64Id<SegmentId>, IComparable<SegmentId>, IParsable<SegmentId>
{
    /// <summary>
    /// Initializes a new <see cref="SegmentId"/>.
    /// </summary>
    /// <param name="value">The strictly positive 64-bit segment identifier.</param>
    public SegmentId(long value) => Value = PositiveIdHelper.Validate(value, nameof(value));

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Gets a value indicating whether this instance holds a valid positive identifier.
    /// </summary>
    public bool IsValid => Value > 0;

    /// <inheritdoc />
    public static SegmentId FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(SegmentId other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <inheritdoc />
    public static SegmentId Parse(string s, IFormatProvider? provider) => PositiveIdHelper.Parse<SegmentId>(s, provider);

    /// <inheritdoc />
    public static bool TryParse([NotNullWhen(true)] string? s, IFormatProvider? provider, out SegmentId result) =>
        PositiveIdHelper.TryParse(s, provider, out result);
}
