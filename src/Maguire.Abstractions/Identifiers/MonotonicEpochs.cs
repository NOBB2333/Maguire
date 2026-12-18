using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Maguire.Abstractions.Identifiers;

/// <summary>
/// Contract for monotonic 64-bit fencing epochs and revisions.
/// </summary>
/// <typeparam name="TSelf">The concrete epoch struct type.</typeparam>
public interface IMonotonicInt64<TSelf>
    where TSelf : struct, IMonotonicInt64<TSelf>
{
    /// <summary>
    /// Gets the numeric epoch or revision value.
    /// </summary>
    long Value { get; }

    /// <summary>
    /// Creates an instance from a validated 64-bit value.
    /// </summary>
    /// <param name="value">The numeric value.</param>
    /// <returns>The constructed epoch or revision.</returns>
    static abstract TSelf FromInt64(long value);
}

/// <summary>
/// Serializes monotonic 64-bit epoch/revision structs as JSON integers and validates range on read.
/// </summary>
/// <typeparam name="TEpoch">The epoch type.</typeparam>
public sealed class MonotonicInt64JsonConverter<TEpoch> : JsonConverter<TEpoch>
    where TEpoch : struct, IMonotonicInt64<TEpoch>
{
    /// <inheritdoc />
    public override TEpoch Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out long number))
        {
            try
            {
                return TEpoch.FromInt64(number);
            }
            catch (ArgumentOutOfRangeException ex)
            {
                throw new JsonException($"Invalid {typeof(TEpoch).Name} value {number}.", ex);
            }
        }

        throw new JsonException($"Expected integer token for {typeof(TEpoch).Name}.");
    }

    /// <inheritdoc />
    public override void Write(Utf8JsonWriter writer, TEpoch value, JsonSerializerOptions options) =>
        writer.WriteNumberValue(value.Value);
}

/// <summary>
/// Monotonic task claim attempt fencing epoch (<c>&gt;= 0</c>).
/// </summary>
[JsonConverter(typeof(MonotonicInt64JsonConverter<AttemptEpoch>))]
public readonly record struct AttemptEpoch : IMonotonicInt64<AttemptEpoch>, IComparable<AttemptEpoch>
{
    /// <summary>
    /// Gets the initial zero epoch prior to first claim.
    /// </summary>
    public static AttemptEpoch Zero => new(0);

    /// <summary>
    /// Initializes a new <see cref="AttemptEpoch"/>.
    /// </summary>
    /// <param name="value">Non-negative attempt epoch.</param>
    public AttemptEpoch(long value)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        Value = value;
    }

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Returns the next monotonically incremented epoch.
    /// </summary>
    /// <returns>The next <see cref="AttemptEpoch"/>.</returns>
    public AttemptEpoch Next() => new(checked(Value + 1));

    /// <summary>
    /// Validates whether this authoritative epoch matches the expected fencing epoch.
    /// </summary>
    /// <param name="expected">The expected epoch presented by a worker.</param>
    /// <returns><see langword="true"/> if the fence matches; otherwise <see langword="false"/>.</returns>
    public bool ValidateFence(AttemptEpoch expected) => Value == expected.Value;

    /// <inheritdoc />
    public static AttemptEpoch FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(AttemptEpoch other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);
}

/// <summary>
/// Monotonic partition ownership fencing epoch (<c>&gt;= 0</c>).
/// </summary>
[JsonConverter(typeof(MonotonicInt64JsonConverter<OwnerEpoch>))]
public readonly record struct OwnerEpoch : IMonotonicInt64<OwnerEpoch>, IComparable<OwnerEpoch>
{
    /// <summary>
    /// Gets the initial zero owner epoch.
    /// </summary>
    public static OwnerEpoch Zero => new(0);

    /// <summary>
    /// Initializes a new <see cref="OwnerEpoch"/>.
    /// </summary>
    /// <param name="value">Non-negative owner epoch.</param>
    public OwnerEpoch(long value)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        Value = value;
    }

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Returns the next monotonically incremented owner epoch.
    /// </summary>
    /// <returns>The next <see cref="OwnerEpoch"/>.</returns>
    public OwnerEpoch Next() => new(checked(Value + 1));

    /// <inheritdoc />
    public static OwnerEpoch FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(OwnerEpoch other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);
}

/// <summary>
/// Monotonic resource policy revision (<c>&gt;= 0</c>).
/// </summary>
[JsonConverter(typeof(MonotonicInt64JsonConverter<PolicyRevision>))]
public readonly record struct PolicyRevision : IMonotonicInt64<PolicyRevision>, IComparable<PolicyRevision>
{
    /// <summary>
    /// Gets the initial zero policy revision.
    /// </summary>
    public static PolicyRevision Zero => new(0);

    /// <summary>
    /// Initializes a new <see cref="PolicyRevision"/>.
    /// </summary>
    /// <param name="value">Non-negative policy revision.</param>
    public PolicyRevision(long value)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        Value = value;
    }

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Returns the next monotonically incremented policy revision.
    /// </summary>
    /// <returns>The next <see cref="PolicyRevision"/>.</returns>
    public PolicyRevision Next() => new(checked(Value + 1));

    /// <inheritdoc />
    public static PolicyRevision FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(PolicyRevision other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);
}

/// <summary>
/// Monotonic run control command revision (<c>&gt;= 0</c>).
/// </summary>
[JsonConverter(typeof(MonotonicInt64JsonConverter<CommandRevision>))]
public readonly record struct CommandRevision : IMonotonicInt64<CommandRevision>, IComparable<CommandRevision>
{
    /// <summary>
    /// Gets the initial zero command revision.
    /// </summary>
    public static CommandRevision Zero => new(0);

    /// <summary>
    /// Initializes a new <see cref="CommandRevision"/>.
    /// </summary>
    /// <param name="value">Non-negative command revision.</param>
    public CommandRevision(long value)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        Value = value;
    }

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Returns the next monotonically incremented command revision.
    /// </summary>
    /// <returns>The next <see cref="CommandRevision"/>.</returns>
    public CommandRevision Next() => new(checked(Value + 1));

    /// <inheritdoc />
    public static CommandRevision FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(CommandRevision other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);
}

/// <summary>
/// Monotonic run generation (<c>&gt;= 1</c>), incremented whenever a paused run resumes.
/// </summary>
[JsonConverter(typeof(MonotonicInt64JsonConverter<RunGeneration>))]
public readonly record struct RunGeneration : IMonotonicInt64<RunGeneration>, IComparable<RunGeneration>
{
    /// <summary>
    /// Gets the initial generation (<c>1</c>) of a newly created run.
    /// </summary>
    public static RunGeneration Initial => new(1);

    /// <summary>
    /// Initializes a new <see cref="RunGeneration"/>.
    /// </summary>
    /// <param name="value">Positive run generation (<c>&gt;= 1</c>).</param>
    public RunGeneration(long value)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
        Value = value;
    }

    /// <inheritdoc />
    public long Value { get; }

    /// <summary>
    /// Gets a value indicating whether this instance holds a valid positive generation.
    /// </summary>
    public bool IsValid => Value >= 1;

    /// <summary>
    /// Returns the next monotonically incremented generation.
    /// </summary>
    /// <returns>The next <see cref="RunGeneration"/>.</returns>
    public RunGeneration Next() => new(checked(Value + 1));

    /// <inheritdoc />
    public static RunGeneration FromInt64(long value) => new(value);

    /// <inheritdoc />
    public int CompareTo(RunGeneration other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);
}

/// <summary>
/// Dense zero-based ordinal within an immutable L3 segment or block (<c>&gt;= 0</c>).
/// </summary>
public readonly record struct LocalOrdinal : IComparable<LocalOrdinal>
{
    /// <summary>
    /// Initializes a new <see cref="LocalOrdinal"/>.
    /// </summary>
    /// <param name="value">Non-negative dense ordinal.</param>
    public LocalOrdinal(int value)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        Value = value;
    }

    /// <summary>
    /// Gets the zero-based ordinal.
    /// </summary>
    public int Value { get; }

    /// <inheritdoc />
    public int CompareTo(LocalOrdinal other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);
}

/// <summary>
/// Logical virtual partition identifier (<c>&gt;= 0</c>).
/// </summary>
public readonly record struct PartitionId : IComparable<PartitionId>
{
    /// <summary>
    /// Initializes a new <see cref="PartitionId"/>.
    /// </summary>
    /// <param name="value">Non-negative partition identifier.</param>
    public PartitionId(int value)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        Value = value;
    }

    /// <summary>
    /// Gets the numeric partition index.
    /// </summary>
    public int Value { get; }

    /// <inheritdoc />
    public int CompareTo(PartitionId other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);
}
