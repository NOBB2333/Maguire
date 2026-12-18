using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Maguire.Abstractions.Identifiers;

/// <summary>
/// Common contract for strongly typed 64-bit positive integer identifiers.
/// </summary>
/// <typeparam name="TSelf">The concrete identifier struct type.</typeparam>
public interface IPositiveInt64Id<TSelf>
    where TSelf : struct, IPositiveInt64Id<TSelf>
{
    /// <summary>
    /// Gets the underlying positive 64-bit integer value.
    /// </summary>
    long Value { get; }

    /// <summary>
    /// Creates an instance from a strictly positive 64-bit integer.
    /// </summary>
    /// <param name="value">The positive identifier value.</param>
    /// <returns>The constructed strongly typed identifier.</returns>
    static abstract TSelf FromInt64(long value);
}

/// <summary>
/// Serializes 64-bit positive identifiers as decimal strings to prevent JavaScript precision loss above 2^53,
/// and accepts either decimal string or positive integer JSON tokens when reading.
/// </summary>
/// <typeparam name="TId">The strongly typed 64-bit positive identifier type.</typeparam>
public sealed class PositiveInt64IdJsonConverter<TId> : JsonConverter<TId>
    where TId : struct, IPositiveInt64Id<TId>
{
    /// <inheritdoc />
    public override TId Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.String)
        {
            string? text = reader.GetString();
            if (string.IsNullOrWhiteSpace(text) ||
                !long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out long parsed) ||
                parsed <= 0)
            {
                throw new JsonException($"Invalid positive 64-bit identifier string '{text}' for {typeof(TId).Name}.");
            }

            return TId.FromInt64(parsed);
        }

        if (reader.TokenType == JsonTokenType.Number)
        {
            if (!reader.TryGetInt64(out long number) || number <= 0)
            {
                throw new JsonException($"Invalid positive 64-bit identifier number for {typeof(TId).Name}.");
            }

            return TId.FromInt64(number);
        }

        throw new JsonException($"Unexpected token {reader.TokenType} when reading {typeof(TId).Name}.");
    }

    /// <inheritdoc />
    public override void Write(Utf8JsonWriter writer, TId value, JsonSerializerOptions options)
    {
        if (value.Value <= 0)
        {
            throw new JsonException($"Cannot serialize non-positive {typeof(TId).Name} value {value.Value}.");
        }

        Span<char> buffer = stackalloc char[20];
        if (value.Value.TryFormat(buffer, out int charsWritten, provider: CultureInfo.InvariantCulture))
        {
            writer.WriteStringValue(buffer[..charsWritten]);
        }
        else
        {
            writer.WriteStringValue(value.Value.ToString(CultureInfo.InvariantCulture));
        }
    }

    /// <inheritdoc />
    public override TId ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        string? text = reader.GetString();
        if (string.IsNullOrWhiteSpace(text) ||
            !long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out long parsed) ||
            parsed <= 0)
        {
            throw new JsonException($"Invalid positive 64-bit identifier property name '{text}' for {typeof(TId).Name}.");
        }

        return TId.FromInt64(parsed);
    }

    /// <inheritdoc />
    public override void WriteAsPropertyName(Utf8JsonWriter writer, TId value, JsonSerializerOptions options)
    {
        if (value.Value <= 0)
        {
            throw new JsonException($"Cannot serialize non-positive {typeof(TId).Name} value {value.Value}.");
        }

        Span<char> buffer = stackalloc char[20];
        if (value.Value.TryFormat(buffer, out int charsWritten, provider: CultureInfo.InvariantCulture))
        {
            writer.WritePropertyName(buffer[..charsWritten]);
        }
        else
        {
            writer.WritePropertyName(value.Value.ToString(CultureInfo.InvariantCulture));
        }
    }
}
