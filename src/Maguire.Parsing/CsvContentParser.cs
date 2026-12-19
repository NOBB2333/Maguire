using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using CsvHelper;
using Maguire.Abstractions.Ownership;

namespace Maguire.Parsing;

/// <summary>
/// Options controlling <see cref="CsvContentParser"/> behavior and safety caps.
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

    /// <summary>
    /// Gets the maximum permitted total stream byte count (defaults to 64 MiB).
    /// </summary>
    public long MaxStreamBytes { get; init; } = 64 * 1024 * 1024;

    /// <summary>
    /// Gets the maximum permitted byte size for a single CSV record (defaults to 4 MiB; guards against unclosed quotes).
    /// </summary>
    public int MaxRecordBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>
    /// Gets the maximum permitted columns per row (defaults to 1024).
    /// </summary>
    public int MaxFieldCount { get; init; } = 1024;

    /// <summary>
    /// Gets a value indicating whether whitespace around unquoted fields should be trimmed (defaults to <see langword="false"/>).
    /// </summary>
    public bool TrimFields { get; init; }
}

/// <summary>
/// Streaming UTF-8 CSV parser backed by <c>CsvHelper</c> with <see cref="CultureInfo.InvariantCulture"/>,
/// configurable delimiter, quoted multiline field support, strict stream/record/field caps, and ALC-safe
/// <see cref="ConditionalWeakTable{TKey, TValue}"/> fallback type binding (<c>TECHNICAL-SPEC.md</c> §10.2).
/// </summary>
public sealed class CsvContentParser
{
    // NEVER use static ConcurrentDictionary<Type, ...> so collectible plugin ALCs are never pinned.
    private static readonly ConditionalWeakTable<Type, CachedTypeBinder> TypeBinders = new();

    private readonly CsvParserOptions _options;

    /// <summary>
    /// Initializes a new <see cref="CsvContentParser"/>.
    /// </summary>
    public CsvContentParser(CsvParserOptions? options = null)
    {
        _options = options ?? new CsvParserOptions();
        if (_options.Delimiter > 0x7F || _options.Delimiter is '\r' or '\n' or '\0')
        {
            throw new ArgumentOutOfRangeException(nameof(options), "CSV delimiter must be a valid non-newline ASCII character.");
        }

        ArgumentNullException.ThrowIfNull(_options.Culture);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxStreamBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxRecordBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxFieldCount);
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
            ReadOnlyMemory<byte> slice = body.ConsumeBuffered();
            EnforceStreamByteLimit(slice.Length);

            if (CsvRecordMapper.TryGetMembers<T>(out _))
            {
                using CsvReader csv = CsvReader.Create(slice, CreateReaderOptions());
                await foreach (T record in ReadMappedRecordsCoreAsync<T>(csv, ct).ConfigureAwait(false))
                {
                    yield return record;
                }

                yield break;
            }

            CachedTypeBinder binder = TypeBinders.GetValue(typeof(T), static type => CachedTypeBinder.Create(type));
            using CsvReader dictCsv = CsvReader.Create(slice, CreateReaderOptions());
            await foreach (IReadOnlyDictionary<string, string> row in ReadRowsCoreAsync(dictCsv, ct).ConfigureAwait(false))
            {
                yield return (T)binder.Bind(row, _options.Culture);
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
        ct.ThrowIfCancellationRequested();

        if (CsvRecordMapper.TryGetMembers<T>(out _))
        {
            using BoundedCsvReadStream bounded = new(utf8Stream, _options.MaxStreamBytes);
            using CsvReader csv = CsvReader.Create(bounded, CreateReaderOptions(), leaveOpen: true);
            await foreach (T record in ReadMappedRecordsCoreAsync<T>(csv, ct).ConfigureAwait(false))
            {
                yield return record;
            }

            yield break;
        }

        CachedTypeBinder binder = TypeBinders.GetValue(typeof(T), static type => CachedTypeBinder.Create(type));
        await foreach (IReadOnlyDictionary<string, string> row in ParseRowsAsync(utf8Stream, ct).ConfigureAwait(false))
        {
            yield return (T)binder.Bind(row, _options.Culture);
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
            ReadOnlyMemory<byte> slice = body.ConsumeBuffered();
            EnforceStreamByteLimit(slice.Length);

            using CsvReader csv = CsvReader.Create(slice, CreateReaderOptions());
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
        ct.ThrowIfCancellationRequested();

        using BoundedCsvReadStream bounded = new(utf8Stream, _options.MaxStreamBytes);
        using CsvReader csv = CsvReader.Create(bounded, CreateReaderOptions(), leaveOpen: true);
        await foreach (IReadOnlyDictionary<string, string> row in ReadRowsCoreAsync(csv, ct).ConfigureAwait(false))
        {
            yield return row;
        }
    }

    private async IAsyncEnumerable<T> ReadMappedRecordsCoreAsync<T>(
        CsvReader csv,
        [EnumeratorCancellation] CancellationToken ct)
    {
        if (_options.HasHeaderRecord)
        {
            await csv.ReadHeaderAsync(ct).ConfigureAwait(false);
            EnforceFieldCount(csv.Headers.Count, isHeader: true);
        }

        await foreach (T record in csv.GetRecordsAsync<T>(ct).ConfigureAwait(false))
        {
            EnforceFieldCount(csv.FieldCount, isHeader: false);
            yield return record;
        }
    }

    private async IAsyncEnumerable<IReadOnlyDictionary<string, string>> ReadRowsCoreAsync(
        CsvReader csv,
        [EnumeratorCancellation] CancellationToken ct)
    {
        if (_options.HasHeaderRecord)
        {
            await csv.ReadHeaderAsync(ct).ConfigureAwait(false);
            EnforceFieldCount(csv.Headers.Count, isHeader: true);
        }

        IReadOnlyList<string> headers = csv.Headers;
        while (await csv.ReadAsync(ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            EnforceFieldCount(csv.FieldCount, isHeader: false);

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

    private void EnforceStreamByteLimit(long bytes)
    {
        if (bytes > _options.MaxStreamBytes)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"CSV payload size ({bytes} bytes) exceeds MaxStreamBytes ceiling ({_options.MaxStreamBytes})."));
        }
    }

    private void EnforceFieldCount(int fieldCount, bool isHeader)
    {
        if (fieldCount > _options.MaxFieldCount)
        {
            string kind = isHeader ? "CSV header column count" : "CSV column count";
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"{kind} ({fieldCount}) exceeded MaxFieldCount ceiling ({_options.MaxFieldCount})."));
        }
    }

    private CsvReaderOptions CreateReaderOptions() => new()
    {
        Separator = _options.Delimiter,
        HasHeader = _options.HasHeaderRecord,
        FormatProvider = _options.Culture,
        AllowLineBreaksInQuotes = true,
        TrimWhitespace = _options.TrimFields,
        MaxRecordSize = _options.MaxRecordBytes,
        MalformedData = CsvMalformedDataHandling.Throw,
        IncludeValuesInExceptions = false,
        Encoding = Encoding.UTF8,
    };

    private sealed class BoundedCsvReadStream(Stream inner, long maxBytes) : Stream
    {
        private long _totalRead;

        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => _totalRead; set => throw new NotSupportedException(); }
        public override void Flush() { }

        public override int Read(byte[] buffer, int offset, int count)
        {
            int read = inner.Read(buffer, offset, count);
            Account(read);
            return read;
        }

        public override int Read(Span<byte> buffer)
        {
            int read = inner.Read(buffer);
            Account(read);
            return read;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int read = await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            Account(read);
            return read;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        private void Account(int read)
        {
            if (read <= 0)
            {
                return;
            }

            _totalRead += read;
            if (_totalRead > maxBytes)
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"CSV stream exceeded MaxStreamBytes ceiling ({maxBytes})."));
            }
        }
    }

    private sealed class CachedTypeBinder(ConstructorInfo ctor, PropertyInfo[] writableProperties)
    {
        public static CachedTypeBinder Create(Type type)
        {
            ConstructorInfo ctor = type.GetConstructor(Type.EmptyTypes)
                ?? throw new InvalidOperationException($"Type '{type.Name}' requires a public parameterless constructor for CSV binding.");
            PropertyInfo[] props = type
                .GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Where(static p => p.CanWrite && p.GetIndexParameters().Length == 0)
                .ToArray();
            return new CachedTypeBinder(ctor, props);
        }

        public object Bind(IReadOnlyDictionary<string, string> record, CultureInfo culture)
        {
            object instance = ctor.Invoke(null);
            for (int i = 0; i < writableProperties.Length; i++)
            {
                PropertyInfo prop = writableProperties[i];
                if (TryGetCaseInsensitive(record, prop.Name, out string? raw) && raw is not null)
                {
                    object? converted = ConvertField(raw, prop.PropertyType, prop.Name, culture);
                    prop.SetValue(instance, converted);
                }
            }

            return instance;
        }

        private static bool TryGetCaseInsensitive(IReadOnlyDictionary<string, string> record, string name, out string? value)
        {
            if (record.TryGetValue(name, out value))
            {
                return true;
            }

            foreach ((string key, string val) in record)
            {
                if (string.Equals(key.Trim(), name, StringComparison.OrdinalIgnoreCase))
                {
                    value = val;
                    return true;
                }
            }

            value = null;
            return false;
        }

        private static object? ConvertField(string raw, Type targetType, string fieldName, CultureInfo culture)
        {
            if (targetType == typeof(string))
            {
                return raw;
            }

            Type? underlying = Nullable.GetUnderlyingType(targetType);
            if (underlying is not null && string.IsNullOrWhiteSpace(raw))
            {
                return null;
            }

            Type effectiveType = underlying ?? targetType;
            try
            {
                if (effectiveType.IsEnum)
                {
                    return Enum.Parse(effectiveType, raw, ignoreCase: true);
                }

                if (effectiveType == typeof(Guid))
                {
                    return Guid.Parse(raw, culture);
                }

                if (effectiveType == typeof(DateTimeOffset))
                {
                    return DateTimeOffset.Parse(raw, culture, DateTimeStyles.RoundtripKind);
                }

                if (effectiveType == typeof(DateTime))
                {
                    return DateTime.Parse(raw, culture, DateTimeStyles.RoundtripKind);
                }

                if (effectiveType == typeof(TimeSpan))
                {
                    return TimeSpan.Parse(raw, culture);
                }

                return Convert.ChangeType(raw, effectiveType, culture);
            }
            catch (Exception ex) when (ex is FormatException or InvalidCastException or OverflowException or ArgumentException)
            {
                // Intentionally omit raw field value and inner exception (which can contain the raw input cell text).
                throw new FormatException(
                    $"Failed to convert CSV column '{fieldName}' to '{effectiveType.Name}' ({ex.GetType().Name}).");
            }
        }
    }
}
