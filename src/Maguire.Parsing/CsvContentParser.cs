using System.Globalization;
using System.Runtime.CompilerServices;
using CsvHelper;
using Maguire.Abstractions.Ownership;

namespace Maguire.Parsing;

/// <summary>
/// Options controlling <see cref="CsvContentParser"/> behavior.
/// </summary>
public sealed class CsvParserOptions
{
    /// <summary>
    /// Gets the ASCII field delimiter character (defaults to <c>','</c>).
    /// </summary>
    public char Delimiter { get; init; } = ',';

    /// <summary>
    /// Gets a value indicating whether the first row is a header record (defaults to <see langword="true"/>).
    /// </summary>
    public bool HasHeaderRecord { get; init; } = true;

    /// <summary>
    /// Gets the culture used for parsing values (defaults to <see cref="CultureInfo.InvariantCulture"/>).
    /// </summary>
    public CultureInfo Culture { get; init; } = CultureInfo.InvariantCulture;
}

/// <summary>
/// Streaming UTF-8 CSV parser backed by <c>CsvHelper</c> with <see cref="CultureInfo.InvariantCulture"/>,
/// configurable delimiter, and quoted multiline field support (<c>TECHNICAL-SPEC.md</c> §10.2).
/// </summary>
public sealed class CsvContentParser
{
    private readonly CsvParserOptions _options;

    /// <summary>
    /// Initializes a new <see cref="CsvContentParser"/>.
    /// </summary>
    public CsvContentParser(CsvParserOptions? options = null)
    {
        _options = options ?? new CsvParserOptions();
    }

    /// <summary>
    /// Streams typed CSV records of <typeparamref name="T"/> from a single-owner <see cref="ResponseBody"/>.
    /// </summary>
    public async IAsyncEnumerable<T> ParseRecordsAsync<T>(
        ResponseBody body,
        [EnumeratorCancellation] CancellationToken ct = default)
        where T : class, new()
    {
        ArgumentNullException.ThrowIfNull(body);
        ct.ThrowIfCancellationRequested();

        if (body.Kind == ResponseBodyKind.Empty)
        {
            yield break;
        }

        if (body.Kind == ResponseBodyKind.Buffered)
        {
            using CsvReader csv = CsvReader.Create(body.ConsumeBuffered(), CreateReaderOptions());
            await foreach (T record in csv.GetRecordsAsync<T>(ct).ConfigureAwait(false))
            {
                yield return record;
            }

            yield break;
        }

        if (body.Kind == ResponseBodyKind.Streaming)
        {
            await foreach (T record in ParseRecordsAsync<T>(body.OpenStream(), ct).ConfigureAwait(false))
            {
                yield return record;
            }

            yield break;
        }

        throw new InvalidOperationException($"Cannot parse CSV from ResponseBodyKind '{body.Kind}'.");
    }

    /// <summary>
    /// Streams typed CSV records of <typeparamref name="T"/> from a readable UTF-8 <see cref="Stream"/>.
    /// </summary>
    public async IAsyncEnumerable<T> ParseRecordsAsync<T>(
        Stream utf8Stream,
        [EnumeratorCancellation] CancellationToken ct = default)
        where T : class, new()
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);

        using CsvReader csv = CsvReader.Create(utf8Stream, CreateReaderOptions(), leaveOpen: true);
        await foreach (T record in csv.GetRecordsAsync<T>(ct).ConfigureAwait(false))
        {
            yield return record;
        }
    }

    /// <summary>
    /// Streams header-indexed row dictionaries from a single-owner <see cref="ResponseBody"/>.
    /// </summary>
    public async IAsyncEnumerable<IReadOnlyDictionary<string, string>> ParseRowsAsync(
        ResponseBody body,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(body);
        ct.ThrowIfCancellationRequested();

        if (body.Kind == ResponseBodyKind.Empty)
        {
            yield break;
        }

        if (body.Kind == ResponseBodyKind.Buffered)
        {
            using CsvReader csv = CsvReader.Create(body.ConsumeBuffered(), CreateReaderOptions());
            await foreach (IReadOnlyDictionary<string, string> row in ReadRowsCoreAsync(csv, ct).ConfigureAwait(false))
            {
                yield return row;
            }

            yield break;
        }

        if (body.Kind == ResponseBodyKind.Streaming)
        {
            await foreach (IReadOnlyDictionary<string, string> row in ParseRowsAsync(body.OpenStream(), ct).ConfigureAwait(false))
            {
                yield return row;
            }

            yield break;
        }

        throw new InvalidOperationException($"Cannot parse CSV from ResponseBodyKind '{body.Kind}'.");
    }

    /// <summary>
    /// Streams header-indexed row dictionaries from a readable UTF-8 <see cref="Stream"/>.
    /// </summary>
    public async IAsyncEnumerable<IReadOnlyDictionary<string, string>> ParseRowsAsync(
        Stream utf8Stream,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);

        using CsvReader csv = CsvReader.Create(utf8Stream, CreateReaderOptions(), leaveOpen: true);
        await foreach (IReadOnlyDictionary<string, string> row in ReadRowsCoreAsync(csv, ct).ConfigureAwait(false))
        {
            yield return row;
        }
    }

    private async IAsyncEnumerable<IReadOnlyDictionary<string, string>> ReadRowsCoreAsync(
        CsvReader csv,
        [EnumeratorCancellation] CancellationToken ct)
    {
        if (_options.HasHeaderRecord)
        {
            await csv.ReadHeaderAsync(ct).ConfigureAwait(false);
        }

        IReadOnlyList<string> headers = csv.Headers;
        while (await csv.ReadAsync(ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            Dictionary<string, string> row = new(StringComparer.Ordinal);

            if (_options.HasHeaderRecord && headers.Count > 0)
            {
                for (int i = 0; i < headers.Count; i++)
                {
                    row[headers[i]] = i < csv.FieldCount ? csv.GetString(i) : string.Empty;
                }
            }
            else
            {
                for (int i = 0; i < csv.FieldCount; i++)
                {
                    row[$"col{i}"] = csv.GetString(i);
                }
            }

            yield return row;
        }
    }

    private CsvReaderOptions CreateReaderOptions() => new()
    {
        Separator = _options.Delimiter,
        HasHeader = _options.HasHeaderRecord,
        FormatProvider = _options.Culture,
        AllowLineBreaksInQuotes = true,
        MalformedData = CsvMalformedDataHandling.Throw,
    };
}
