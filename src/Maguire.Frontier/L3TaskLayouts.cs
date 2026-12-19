using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Frontier;

/// <summary>
/// Shared immutable task/request template used by <c>TemplateBlock</c> and <c>RangeBlock</c> L3 layouts
/// (<c>TECHNICAL-SPEC.md</c> §7.4). Supports both single-parameter <c>{id}</c> substitution and multi-column
/// named parameter substitution via single-pass rendering so materialized <see cref="TaskSpec"/> instances are
/// byte-identical to <c>ExplicitTask</c>.
/// </summary>
public sealed record L3TaskTemplate
{
    private static readonly IReadOnlyList<string> DefaultParameterNames = Array.AsReadOnly(["id"]);

    /// <summary>
    /// Initializes a new <see cref="L3TaskTemplate"/>.
    /// </summary>
    public L3TaskTemplate(
        TaskSpec prototype,
        string? uriTemplate = null,
        string? businessKeyTemplate = null,
        string? inputJsonTemplate = null,
        IReadOnlyList<string>? parameterNames = null)
    {
        ArgumentNullException.ThrowIfNull(prototype);
        Prototype = prototype;
        UriTemplate = uriTemplate ?? prototype.DeclarativeRequest?.RequestUri.OriginalString;
        BusinessKeyTemplate = businessKeyTemplate ?? prototype.BusinessKey;
        InputJsonTemplate = inputJsonTemplate ??
            (prototype.InputUtf8Json.IsEmpty ? null : Encoding.UTF8.GetString(prototype.InputUtf8Json.Span));
        ParameterNames = ValidateParameterNames(parameterNames);
    }

    /// <summary>Gets the base prototype <see cref="TaskSpec"/>.</summary>
    public TaskSpec Prototype { get; }

    /// <summary>Gets the optional URI template supporting <c>{id}</c> or named <c>{param}</c> substitution.</summary>
    public string? UriTemplate { get; }

    /// <summary>Gets the optional business-key template supporting <c>{id}</c> or named <c>{param}</c> substitution.</summary>
    public string? BusinessKeyTemplate { get; }

    /// <summary>Gets the optional UTF-8 JSON input template supporting <c>{id}</c> or named <c>{param}</c> substitution.</summary>
    public string? InputJsonTemplate { get; }

    /// <summary>Gets the ordered parameter names used by multi-column <c>TemplateBlock</c> substitution (defaults to <c>["id"]</c>).</summary>
    public IReadOnlyList<string> ParameterNames { get; }

    /// <summary>
    /// Materializes a <see cref="TaskSpec"/> for a 64-bit numeric parameter (<c>TemplateBlock</c> or <c>RangeBlock</c>).
    /// </summary>
    public TaskSpec Materialize(long numericId) =>
        Materialize(numericId.ToString(CultureInfo.InvariantCulture));

    /// <summary>
    /// Materializes a <see cref="TaskSpec"/> for a single string parameter (substituting <c>{id}</c> or the single declared parameter name).
    /// </summary>
    public TaskSpec Materialize(string paramValue)
    {
        ArgumentNullException.ThrowIfNull(paramValue);
        if (ParameterNames.Count == 1 && !string.Equals(ParameterNames[0], "id", StringComparison.Ordinal))
        {
            return Materialize([paramValue]);
        }

        string? bk = BusinessKeyTemplate?.Replace("{id}", paramValue, StringComparison.Ordinal);
        ReadOnlyMemory<byte> inputBytes = InputJsonTemplate is null
            ? Prototype.InputUtf8Json
            : Encoding.UTF8.GetBytes(InputJsonTemplate.Replace("{id}", paramValue, StringComparison.Ordinal));

        string? formattedUri = UriTemplate?.Replace("{id}", paramValue, StringComparison.Ordinal);
        return BuildMaterializedSpec(formattedUri, bk, inputBytes);
    }

    /// <summary>
    /// Materializes a <see cref="TaskSpec"/> from ordered parameter values aligned with <see cref="ParameterNames"/>
    /// using single-pass placeholder substitution.
    /// </summary>
    public TaskSpec Materialize(IReadOnlyList<string> orderedValues)
    {
        ArgumentNullException.ThrowIfNull(orderedValues);
        if (orderedValues.Count != ParameterNames.Count)
        {
            throw new ArgumentException(
                $"Parameter value count ({orderedValues.Count}) does not match ParameterNames count ({ParameterNames.Count}).",
                nameof(orderedValues));
        }

        for (int i = 0; i < orderedValues.Count; i++)
        {
            ArgumentNullException.ThrowIfNull(orderedValues[i], nameof(orderedValues));
        }

        string? bk = BusinessKeyTemplate is null
            ? null
            : SubstituteSinglePass(BusinessKeyTemplate, ParameterNames, orderedValues);
        ReadOnlyMemory<byte> inputBytes = InputJsonTemplate is null
            ? Prototype.InputUtf8Json
            : Encoding.UTF8.GetBytes(SubstituteSinglePass(InputJsonTemplate, ParameterNames, orderedValues));
        string? formattedUri = UriTemplate is null
            ? null
            : SubstituteSinglePass(UriTemplate, ParameterNames, orderedValues);

        return BuildMaterializedSpec(formattedUri, bk, inputBytes);
    }

    /// <summary>
    /// Materializes a <see cref="TaskSpec"/> from named parameter values matching <see cref="ParameterNames"/>
    /// using single-pass placeholder substitution.
    /// </summary>
    public TaskSpec Materialize(IReadOnlyDictionary<string, string> namedValues)
    {
        ArgumentNullException.ThrowIfNull(namedValues);
        string[] ordered = new string[ParameterNames.Count];
        for (int i = 0; i < ParameterNames.Count; i++)
        {
            string name = ParameterNames[i];
            if (!namedValues.TryGetValue(name, out string? value) || value is null)
            {
                throw new KeyNotFoundException($"Missing required template parameter '{name}'.");
            }

            ordered[i] = value;
        }

        return Materialize(ordered);
    }

    private TaskSpec BuildMaterializedSpec(string? formattedUri, string? businessKey, ReadOnlyMemory<byte> inputBytes)
    {
        RequestSpec? req = Prototype.DeclarativeRequest;
        if (req is not null && formattedUri is not null)
        {
            req = new RequestSpec(
                req.Method,
                new Uri(formattedUri, UriKind.RelativeOrAbsolute),
                req.Target,
                req.Headers,
                req.Body,
                req.ResponseMode,
                req.Idempotency,
                req.Timeout,
                req.RetryPolicy,
                req.DedupPolicy,
                req.HandlerId,
                req.SessionAffinityKey,
                req.Priority,
                req.DueAtUtc,
                req.DeadlineUtc);
        }

        return new TaskSpec(
            Prototype.Kind,
            Prototype.SpiderId,
            Prototype.SpiderVersion,
            Prototype.TargetName,
            Prototype.SchemaId,
            inputBytes,
            Prototype.LargeInputRef,
            req,
            businessKey,
            Prototype.TenantId,
            Prototype.SolutionId,
            Prototype.SourceId,
            Prototype.AuthorizationScope,
            Prototype.SessionAffinityKey,
            Prototype.Priority,
            Prototype.DueAtUtc,
            Prototype.DeadlineUtc,
            Prototype.DedupPolicy,
            Prototype.RetryPolicy,
            Prototype.ParentTaskId);
    }

    private static IReadOnlyList<string> ValidateParameterNames(IReadOnlyList<string>? parameterNames)
    {
        if (parameterNames is null)
        {
            return DefaultParameterNames;
        }

        if (parameterNames.Count == 0 || parameterNames.Count > 255)
        {
            throw new ArgumentOutOfRangeException(nameof(parameterNames), "ParameterNames must contain between 1 and 255 names.");
        }

        string[] copy = new string[parameterNames.Count];
        HashSet<string> seen = new(StringComparer.Ordinal);
        for (int i = 0; i < parameterNames.Count; i++)
        {
            string name = parameterNames[i];
            ArgumentException.ThrowIfNullOrWhiteSpace(name, nameof(parameterNames));
            string trimmed = name.Trim();
            if (!seen.Add(trimmed))
            {
                throw new ArgumentException($"Duplicate template parameter name '{trimmed}'.", nameof(parameterNames));
            }

            copy[i] = trimmed;
        }

        return Array.AsReadOnly(copy);
    }

    internal static string SubstituteSinglePass(
        string template,
        IReadOnlyList<string> parameterNames,
        IReadOnlyList<string> values)
    {
        StringBuilder sb = new(template.Length + 32);
        int i = 0;
        while (i < template.Length)
        {
            char ch = template[i];
            if (ch == '{')
            {
                int close = template.IndexOf('}', i + 1);
                if (close > i + 1)
                {
                    ReadOnlySpan<char> token = template.AsSpan(i + 1, close - i - 1);
                    int matchedIndex = -1;
                    for (int p = 0; p < parameterNames.Count; p++)
                    {
                        if (token.SequenceEqual(parameterNames[p].AsSpan()))
                        {
                            matchedIndex = p;
                            break;
                        }
                    }

                    if (matchedIndex >= 0)
                    {
                        sb.Append(values[matchedIndex]);
                        i = close + 1;
                        continue;
                    }
                }
            }

            sb.Append(ch);
            i++;
        }

        return sb.ToString();
    }
}

/// <summary>
/// Bounded deterministic <c>(Start, EndInclusive, Step)</c> specification for <c>RangeBlock</c> segments (<c>TECHNICAL-SPEC.md</c> §7.4).
/// </summary>
public readonly record struct L3RangeDefinition
{
    /// <summary>
    /// Initializes a new <see cref="L3RangeDefinition"/>.
    /// </summary>
    public L3RangeDefinition(long start, long endInclusive, long step = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(step);
        if (endInclusive < start)
        {
            throw new ArgumentOutOfRangeException(nameof(endInclusive), "EndInclusive must be >= Start.");
        }

        Start = start;
        EndInclusive = endInclusive;
        Step = step;

        ulong span = unchecked((ulong)endInclusive - (ulong)start);
        ulong steps = span / (ulong)step;
        if (steps >= (ulong)long.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(endInclusive), "RangeBlock ordinal count overflows Int64.");
        }

        Count = (long)(steps + 1UL);
    }

    /// <summary>Gets the inclusive start value.</summary>
    public long Start { get; }

    /// <summary>Gets the inclusive end value.</summary>
    public long EndInclusive { get; }

    /// <summary>Gets the positive step increment.</summary>
    public long Step { get; }

    /// <summary>Gets the exact total number of generated tasks.</summary>
    public long Count { get; }

    /// <summary>Computes the parameter value for 0-based <paramref name="localOrdinal"/>.</summary>
    public long ValueAt(long localOrdinal)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(localOrdinal);
        if (localOrdinal >= Count)
        {
            throw new ArgumentOutOfRangeException(nameof(localOrdinal));
        }

        ulong delta = checked((ulong)localOrdinal * (ulong)Step);
        return unchecked((long)((ulong)Start + delta));
    }
}

internal static class L3BinaryCodec
{
    internal static byte[] SerializeTemplate(L3TaskTemplate template)
    {
        ArrayBufferWriter<byte> w = new(512);
        WriteTaskSpec(w, template.Prototype);
        WriteOptionalString(w, template.UriTemplate);
        WriteOptionalString(w, template.BusinessKeyTemplate);
        WriteOptionalString(w, template.InputJsonTemplate);

        bool isDefaultSingleId = template.ParameterNames.Count == 1 &&
                                 string.Equals(template.ParameterNames[0], "id", StringComparison.Ordinal);
        if (!isDefaultSingleId)
        {
            WriteByte(w, 1); // Extended parameter-names trailer version 1
            WriteByte(w, checked((byte)template.ParameterNames.Count));
            for (int i = 0; i < template.ParameterNames.Count; i++)
            {
                WriteString(w, template.ParameterNames[i]);
            }
        }

        return w.WrittenSpan.ToArray();
    }

    internal static L3TaskTemplate DeserializeTemplate(ReadOnlySpan<byte> data)
    {
        int pos = 0;
        TaskSpec proto = ReadTaskSpec(data, ref pos);
        string? uriTpl = ReadOptionalString(data, ref pos);
        string? bkTpl = ReadOptionalString(data, ref pos);
        string? inputTpl = ReadOptionalString(data, ref pos);

        IReadOnlyList<string>? paramNames = null;
        if (pos < data.Length)
        {
            byte extVersion = ReadByte(data, ref pos);
            if (extVersion != 1)
            {
                throw new InvalidDataException($"Unsupported L3TaskTemplate extension version {extVersion}.");
            }

            int paramCount = ReadByte(data, ref pos);
            if (paramCount <= 0 || (long)paramCount * 4L > data.Length - pos)
            {
                throw new InvalidDataException($"Invalid L3TaskTemplate parameter count {paramCount}.");
            }

            string[] names = new string[paramCount];
            for (int i = 0; i < paramCount; i++)
            {
                names[i] = ReadString(data, ref pos);
            }

            paramNames = names;
        }

        return new L3TaskTemplate(proto, uriTpl, bkTpl, inputTpl, paramNames);
    }

    internal static byte[] SerializeRangePayload(in L3RangeDefinition range)
    {
        byte[] buf = new byte[24];
        BinaryPrimitives.WriteInt64LittleEndian(buf.AsSpan(0, 8), range.Start);
        BinaryPrimitives.WriteInt64LittleEndian(buf.AsSpan(8, 8), range.EndInclusive);
        BinaryPrimitives.WriteInt64LittleEndian(buf.AsSpan(16, 8), range.Step);
        return buf;
    }

    internal static L3RangeDefinition DeserializeRangePayload(ReadOnlySpan<byte> data)
    {
        if (data.Length < 24)
        {
            throw new InvalidDataException("RangeBlock payload is truncated.");
        }

        long start = BinaryPrimitives.ReadInt64LittleEndian(data[0..8]);
        long end = BinaryPrimitives.ReadInt64LittleEndian(data[8..16]);
        long step = BinaryPrimitives.ReadInt64LittleEndian(data[16..24]);
        return new L3RangeDefinition(start, end, step);
    }

    internal static byte[] SerializeExplicitPage(IReadOnlyList<TaskSpec> specs)
    {
        ArrayBufferWriter<byte> recordArena = new(specs.Count * 256);
        int[] offsets = new int[specs.Count + 1];
        for (int i = 0; i < specs.Count; i++)
        {
            offsets[i] = recordArena.WrittenCount;
            WriteTaskSpec(recordArena, specs[i]);
        }

        offsets[specs.Count] = recordArena.WrittenCount;
        return BuildOffsetTablePage(specs.Count, offsets, recordArena.WrittenSpan);
    }

    internal static TaskSpec[] DeserializeExplicitPage(ReadOnlySpan<byte> pageData)
    {
        if (pageData.Length < 4)
        {
            throw new InvalidDataException("ExplicitTask page is truncated.");
        }

        int count = BinaryPrimitives.ReadInt32LittleEndian(pageData[0..4]);
        if (count < 0)
        {
            throw new InvalidDataException($"Invalid ExplicitTask page item count {count}.");
        }

        long tableBytesLong = 4L + (((long)count + 1L) * 4L);
        if (tableBytesLong > pageData.Length)
        {
            throw new InvalidDataException("ExplicitTask page offset table exceeds page bounds.");
        }

        int tableBytes = (int)tableBytesLong;
        ReadOnlySpan<byte> arena = pageData[tableBytes..];

        TaskSpec[] result = new TaskSpec[count];
        for (int i = 0; i < count; i++)
        {
            int start = BinaryPrimitives.ReadInt32LittleEndian(pageData.Slice(4 + (i * 4), 4));
            int end = BinaryPrimitives.ReadInt32LittleEndian(pageData.Slice(4 + ((i + 1) * 4), 4));
            if (start < 0 || end < start || end > arena.Length)
            {
                throw new InvalidDataException($"ExplicitTask page item {i} slice [{start}, {end}) is out of bounds.");
            }

            int pos = 0;
            result[i] = ReadTaskSpec(arena.Slice(start, end - start), ref pos);
        }

        return result;
    }

    internal static byte[] SerializeNumericTemplatePage(IReadOnlyList<long> numericIds)
    {
        byte[] page = new byte[1 + 4 + (numericIds.Count * 8)];
        page[0] = 0; // Numeric64 mode
        BinaryPrimitives.WriteInt32LittleEndian(page.AsSpan(1, 4), numericIds.Count);
        for (int i = 0; i < numericIds.Count; i++)
        {
            BinaryPrimitives.WriteInt64LittleEndian(page.AsSpan(5 + (i * 8), 8), numericIds[i]);
        }

        return page;
    }

    internal static byte[] SerializeStringTemplatePage(IReadOnlyList<string> paramValues)
    {
        ArrayBufferWriter<byte> arena = new(paramValues.Count * 16);
        int[] offsets = new int[paramValues.Count + 1];
        for (int i = 0; i < paramValues.Count; i++)
        {
            offsets[i] = arena.WrittenCount;
            byte[] utf8 = Encoding.UTF8.GetBytes(paramValues[i]);
            Span<byte> dst = arena.GetSpan(utf8.Length);
            utf8.CopyTo(dst);
            arena.Advance(utf8.Length);
        }

        offsets[paramValues.Count] = arena.WrittenCount;
        byte[] body = BuildOffsetTablePage(paramValues.Count, offsets, arena.WrittenSpan);
        byte[] page = new byte[1 + body.Length];
        page[0] = 1; // String mode
        body.CopyTo(page.AsSpan(1));
        return page;
    }

    internal static byte[] SerializeMultiColumnTemplatePage(
        IReadOnlyList<IReadOnlyList<string>> parameterRows,
        int expectedColumnCount)
    {
        if (expectedColumnCount is <= 0 or > 255)
        {
            throw new ArgumentOutOfRangeException(nameof(expectedColumnCount), "ExpectedColumnCount must be in [1, 255].");
        }

        ArrayBufferWriter<byte> arena = new(parameterRows.Count * expectedColumnCount * 16);
        int[] offsets = new int[parameterRows.Count + 1];
        for (int i = 0; i < parameterRows.Count; i++)
        {
            IReadOnlyList<string> row = parameterRows[i];
            if (row.Count != expectedColumnCount)
            {
                throw new ArgumentException(
                    $"Multi-column template row {i} has {row.Count} values; expected {expectedColumnCount}.",
                    nameof(parameterRows));
            }

            offsets[i] = arena.WrittenCount;
            WriteByte(arena, checked((byte)expectedColumnCount));
            for (int c = 0; c < expectedColumnCount; c++)
            {
                ArgumentNullException.ThrowIfNull(row[c], nameof(parameterRows));
                WriteString(arena, row[c]);
            }
        }

        offsets[parameterRows.Count] = arena.WrittenCount;
        byte[] body = BuildOffsetTablePage(parameterRows.Count, offsets, arena.WrittenSpan);
        byte[] page = new byte[1 + body.Length];
        page[0] = 2; // Multi-column named parameter row mode
        body.CopyTo(page.AsSpan(1));
        return page;
    }

    internal static TaskSpec[] DeserializeTemplatePage(ReadOnlySpan<byte> pageData, L3TaskTemplate template)
    {
        if (pageData.Length < 1)
        {
            throw new InvalidDataException("TemplateBlock page is empty.");
        }

        byte mode = pageData[0];
        if (mode == 0)
        {
            if (pageData.Length < 5)
            {
                throw new InvalidDataException("Numeric TemplateBlock page header is truncated.");
            }

            int count = BinaryPrimitives.ReadInt32LittleEndian(pageData[1..5]);
            if (count < 0 || 5L + ((long)count * 8L) > pageData.Length)
            {
                throw new InvalidDataException($"Invalid Numeric TemplateBlock page count {count}.");
            }

            TaskSpec[] result = new TaskSpec[count];
            for (int i = 0; i < count; i++)
            {
                long id = BinaryPrimitives.ReadInt64LittleEndian(pageData.Slice(5 + (i * 8), 8));
                result[i] = template.Materialize(id);
            }

            return result;
        }

        if (mode == 1)
        {
            ReadOnlySpan<byte> body = pageData[1..];
            if (body.Length < 4)
            {
                throw new InvalidDataException("String TemplateBlock page header is truncated.");
            }

            int count = BinaryPrimitives.ReadInt32LittleEndian(body[0..4]);
            if (count < 0)
            {
                throw new InvalidDataException($"Invalid String TemplateBlock page count {count}.");
            }

            long tableBytesLong = 4L + (((long)count + 1L) * 4L);
            if (tableBytesLong > body.Length)
            {
                throw new InvalidDataException("String TemplateBlock page offset table exceeds bounds.");
            }

            int tableBytes = (int)tableBytesLong;
            ReadOnlySpan<byte> arena = body[tableBytes..];

            TaskSpec[] result = new TaskSpec[count];
            for (int i = 0; i < count; i++)
            {
                int start = BinaryPrimitives.ReadInt32LittleEndian(body.Slice(4 + (i * 4), 4));
                int end = BinaryPrimitives.ReadInt32LittleEndian(body.Slice(4 + ((i + 1) * 4), 4));
                if (start < 0 || end < start || end > arena.Length)
                {
                    throw new InvalidDataException($"String TemplateBlock item {i} slice [{start}, {end}) is out of bounds.");
                }

                string param = Encoding.UTF8.GetString(arena.Slice(start, end - start));
                result[i] = template.Materialize(param);
            }

            return result;
        }

        if (mode == 2)
        {
            ReadOnlySpan<byte> body = pageData[1..];
            if (body.Length < 4)
            {
                throw new InvalidDataException("Multi-column TemplateBlock page header is truncated.");
            }

            int count = BinaryPrimitives.ReadInt32LittleEndian(body[0..4]);
            if (count < 0)
            {
                throw new InvalidDataException($"Invalid Multi-column TemplateBlock page count {count}.");
            }

            long tableBytesLong = 4L + (((long)count + 1L) * 4L);
            if (tableBytesLong > body.Length)
            {
                throw new InvalidDataException("Multi-column TemplateBlock page offset table exceeds bounds.");
            }

            int tableBytes = (int)tableBytesLong;
            ReadOnlySpan<byte> arena = body[tableBytes..];

            TaskSpec[] result = new TaskSpec[count];
            int expectedColumns = template.ParameterNames.Count;
            string[] rowValues = new string[expectedColumns];
            for (int i = 0; i < count; i++)
            {
                int start = BinaryPrimitives.ReadInt32LittleEndian(body.Slice(4 + (i * 4), 4));
                int end = BinaryPrimitives.ReadInt32LittleEndian(body.Slice(4 + ((i + 1) * 4), 4));
                if (start < 0 || end < start || end > arena.Length)
                {
                    throw new InvalidDataException($"Multi-column TemplateBlock row {i} slice [{start}, {end}) is out of bounds.");
                }

                ReadOnlySpan<byte> rowSpan = arena.Slice(start, end - start);
                int rowPos = 0;
                int colCount = ReadByte(rowSpan, ref rowPos);
                if (colCount != expectedColumns)
                {
                    throw new InvalidDataException(
                        $"Multi-column TemplateBlock row {i} column count ({colCount}) does not match template ParameterNames count ({expectedColumns}).");
                }

                for (int c = 0; c < colCount; c++)
                {
                    rowValues[c] = ReadString(rowSpan, ref rowPos);
                }

                result[i] = template.Materialize(rowValues);
            }

            return result;
        }

        throw new InvalidDataException($"Unknown TemplateBlock page mode {mode}.");
    }

    private const int PackedSpecPageV2Magic = unchecked((int)0xD0535032);
    private const byte PackedSpecPageV2Version = 2;

    internal static byte[] SerializePackedSpecPage(IReadOnlyList<TaskSpec> specs)
    {
        if (specs.Count == 0)
        {
            throw new ArgumentException("PackedSpecPage requires at least one TaskSpec.", nameof(specs));
        }

        // V2 format prefix: 4-byte negative magic (never collides with positive V1 sharedTemplateLen) + 1-byte version (=2).
        ArrayBufferWriter<byte> pageWriter = new(specs.Count * 96);
        WriteTaskSpec(pageWriter, specs[0]);
        int sharedTemplateLen = pageWriter.WrittenCount;

        ArrayBufferWriter<byte> arena = new(specs.Count * 64);
        int[] offsets = new int[specs.Count + 1];
        for (int i = 0; i < specs.Count; i++)
        {
            offsets[i] = arena.WrittenCount;
            WritePackedItemDelta(arena, specs[i], specs[0]);
        }

        offsets[specs.Count] = arena.WrittenCount;
        byte[] offsetAndArena = BuildOffsetTablePage(specs.Count, offsets, arena.WrittenSpan);

        const int prefixLen = 9; // 4-byte magic + 1-byte version + 4-byte sharedTemplateLen
        byte[] page = new byte[prefixLen + sharedTemplateLen + offsetAndArena.Length];
        BinaryPrimitives.WriteInt32LittleEndian(page.AsSpan(0, 4), PackedSpecPageV2Magic);
        page[4] = PackedSpecPageV2Version;
        BinaryPrimitives.WriteInt32LittleEndian(page.AsSpan(5, 4), sharedTemplateLen);
        pageWriter.WrittenSpan.CopyTo(page.AsSpan(prefixLen));
        offsetAndArena.CopyTo(page.AsSpan(prefixLen + sharedTemplateLen));
        return page;
    }

    internal static TaskSpec[] DeserializePackedSpecPage(ReadOnlySpan<byte> pageData)
    {
        if (pageData.Length < 8)
        {
            throw new InvalidDataException("PackedSpecPage is truncated.");
        }

        int firstInt = BinaryPrimitives.ReadInt32LittleEndian(pageData[0..4]);
        bool isV2 = firstInt == PackedSpecPageV2Magic;
        int bodyOffset;
        int sharedTemplateLen;
        int templateOffset;

        if (isV2)
        {
            if (pageData.Length < 13)
            {
                throw new InvalidDataException("PackedSpecPage V2 header is truncated.");
            }

            byte version = pageData[4];
            if (version != PackedSpecPageV2Version)
            {
                throw new InvalidDataException($"Unsupported PackedSpecPage version {version}.");
            }

            sharedTemplateLen = BinaryPrimitives.ReadInt32LittleEndian(pageData[5..9]);
            templateOffset = 9;
        }
        else
        {
            sharedTemplateLen = firstInt;
            templateOffset = 4;
        }

        if (sharedTemplateLen <= 0 || (long)templateOffset + sharedTemplateLen + 4L > pageData.Length)
        {
            throw new InvalidDataException($"Invalid PackedSpecPage shared template length {sharedTemplateLen}.");
        }

        bodyOffset = templateOffset + sharedTemplateLen;
        int pos = 0;
        TaskSpec proto = ReadTaskSpec(pageData.Slice(templateOffset, sharedTemplateLen), ref pos);

        ReadOnlySpan<byte> body = pageData[bodyOffset..];
        int count = BinaryPrimitives.ReadInt32LittleEndian(body[0..4]);
        if (count < 0)
        {
            throw new InvalidDataException($"Invalid PackedSpecPage item count {count}.");
        }

        long tableBytesLong = 4L + (((long)count + 1L) * 4L);
        if (tableBytesLong > body.Length)
        {
            throw new InvalidDataException("PackedSpecPage offset table exceeds page bounds.");
        }

        int tableBytes = (int)tableBytesLong;
        ReadOnlySpan<byte> arena = body[tableBytes..];

        TaskSpec[] result = new TaskSpec[count];
        for (int i = 0; i < count; i++)
        {
            int start = BinaryPrimitives.ReadInt32LittleEndian(body.Slice(4 + (i * 4), 4));
            int end = BinaryPrimitives.ReadInt32LittleEndian(body.Slice(4 + ((i + 1) * 4), 4));
            if (start < 0 || end < start || end > arena.Length)
            {
                throw new InvalidDataException($"PackedSpecPage item {i} slice [{start}, {end}) is out of bounds.");
            }

            int itemPos = 0;
            ReadOnlySpan<byte> itemSpan = arena.Slice(start, end - start);
            result[i] = isV2
                ? ReadPackedItemDelta(itemSpan, ref itemPos, proto)
                : ReadPackedItemDeltaV1(itemSpan, ref itemPos, proto);
        }

        return result;
    }

    private static byte[] BuildOffsetTablePage(int count, int[] offsets, ReadOnlySpan<byte> arena)
    {
        int tableBytes = 4 + ((count + 1) * 4);
        byte[] page = new byte[tableBytes + arena.Length];
        BinaryPrimitives.WriteInt32LittleEndian(page.AsSpan(0, 4), count);
        for (int i = 0; i <= count; i++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(page.AsSpan(4 + (i * 4), 4), offsets[i]);
        }

        arena.CopyTo(page.AsSpan(tableBytes));
        return page;
    }

    private static void WritePackedItemDelta(ArrayBufferWriter<byte> w, TaskSpec spec, TaskSpec proto)
    {
        if (!CanEncodeAsDelta(spec, proto))
        {
            WriteByte(w, 1);
            WriteTaskSpec(w, spec);
            return;
        }

        WriteByte(w, 0);
        WriteOptionalString(w, spec.BusinessKey);
        WriteBytes(w, spec.InputUtf8Json.Span);
        WriteInt32(w, spec.Priority);

        bool hasReq = spec.DeclarativeRequest is not null;
        WriteByte(w, hasReq ? (byte)1 : (byte)0);
        if (spec.DeclarativeRequest is RequestSpec req)
        {
            WriteString(w, req.Method);
            WriteString(w, req.RequestUri.OriginalString);
            WriteRequestBody(w, req.Body);
        }
    }

    private static TaskSpec ReadPackedItemDelta(ReadOnlySpan<byte> data, ref int pos, TaskSpec proto)
    {
        byte mode = ReadByte(data, ref pos);
        if (mode == 1)
        {
            return ReadTaskSpec(data, ref pos);
        }

        if (mode != 0)
        {
            throw new InvalidDataException($"Unknown PackedSpecPage item mode {mode}.");
        }

        return ReadPackedItemDeltaBody(data, ref pos, proto);
    }

    private static TaskSpec ReadPackedItemDeltaV1(ReadOnlySpan<byte> data, ref int pos, TaskSpec proto) =>
        ReadPackedItemDeltaBody(data, ref pos, proto);

    private static TaskSpec ReadPackedItemDeltaBody(ReadOnlySpan<byte> data, ref int pos, TaskSpec proto)
    {
        string? bk = ReadOptionalString(data, ref pos);
        byte[] inputBytes = ReadBytes(data, ref pos);
        int priority = ReadInt32(data, ref pos);

        bool hasReq = ReadByte(data, ref pos) == 1;
        RequestSpec? req = null;
        if (hasReq)
        {
            if (proto.DeclarativeRequest is not RequestSpec protoReq)
            {
                throw new InvalidDataException("PackedSpecPage delta item declared a RequestSpec without a prototype RequestSpec.");
            }

            string method = ReadString(data, ref pos);
            string uriStr = ReadString(data, ref pos);
            RequestBodySpec body = ReadRequestBody(data, ref pos);
            req = new RequestSpec(
                method,
                new Uri(uriStr, UriKind.RelativeOrAbsolute),
                protoReq.Target,
                protoReq.Headers,
                body,
                protoReq.ResponseMode,
                protoReq.Idempotency,
                protoReq.Timeout,
                protoReq.RetryPolicy,
                protoReq.DedupPolicy,
                protoReq.HandlerId,
                protoReq.SessionAffinityKey,
                priority,
                protoReq.DueAtUtc,
                protoReq.DeadlineUtc);
        }

        return new TaskSpec(
            proto.Kind,
            proto.SpiderId,
            proto.SpiderVersion,
            proto.TargetName,
            proto.SchemaId,
            inputBytes,
            proto.LargeInputRef,
            req,
            bk,
            proto.TenantId,
            proto.SolutionId,
            proto.SourceId,
            proto.AuthorizationScope,
            proto.SessionAffinityKey,
            priority,
            proto.DueAtUtc,
            proto.DeadlineUtc,
            proto.DedupPolicy,
            proto.RetryPolicy,
            proto.ParentTaskId);
    }

    private static bool CanEncodeAsDelta(TaskSpec spec, TaskSpec proto)
    {
        if (spec.Kind != proto.Kind ||
            spec.SpiderId != proto.SpiderId ||
            spec.SpiderVersion != proto.SpiderVersion ||
            !string.Equals(spec.TargetName, proto.TargetName, StringComparison.Ordinal) ||
            !string.Equals(spec.SchemaId, proto.SchemaId, StringComparison.Ordinal) ||
            !Equals(spec.LargeInputRef, proto.LargeInputRef) ||
            spec.TenantId != proto.TenantId ||
            spec.SolutionId != proto.SolutionId ||
            !string.Equals(spec.SourceId, proto.SourceId, StringComparison.Ordinal) ||
            !string.Equals(spec.AuthorizationScope, proto.AuthorizationScope, StringComparison.Ordinal) ||
            !string.Equals(spec.SessionAffinityKey, proto.SessionAffinityKey, StringComparison.Ordinal) ||
            spec.DueAtUtc != proto.DueAtUtc ||
            spec.DeadlineUtc != proto.DeadlineUtc ||
            !Equals(spec.DedupPolicy, proto.DedupPolicy) ||
            !Equals(spec.RetryPolicy, proto.RetryPolicy) ||
            spec.ParentTaskId != proto.ParentTaskId)
        {
            return false;
        }

        if (spec.DeclarativeRequest is null && proto.DeclarativeRequest is null)
        {
            return true;
        }

        if (spec.DeclarativeRequest is not RequestSpec sReq ||
            proto.DeclarativeRequest is not RequestSpec pReq)
        {
            return false;
        }

        return Equals(sReq.Target, pReq.Target) &&
               HeadersEqual(sReq.Headers, pReq.Headers) &&
               sReq.ResponseMode == pReq.ResponseMode &&
               sReq.Idempotency == pReq.Idempotency &&
               sReq.Timeout == pReq.Timeout &&
               Equals(sReq.RetryPolicy, pReq.RetryPolicy) &&
               Equals(sReq.DedupPolicy, pReq.DedupPolicy) &&
               string.Equals(sReq.HandlerId, pReq.HandlerId, StringComparison.Ordinal) &&
               string.Equals(sReq.SessionAffinityKey, pReq.SessionAffinityKey, StringComparison.Ordinal) &&
               sReq.Priority == spec.Priority &&
               sReq.DueAtUtc == pReq.DueAtUtc &&
               sReq.DeadlineUtc == pReq.DeadlineUtc;
    }

    private static bool HeadersEqual(
        IReadOnlyDictionary<string, IReadOnlyList<string>> left,
        IReadOnlyDictionary<string, IReadOnlyList<string>> right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left.Count != right.Count)
        {
            return false;
        }

        foreach ((string key, IReadOnlyList<string> leftValues) in left)
        {
            if (!right.TryGetValue(key, out IReadOnlyList<string>? rightValues) ||
                leftValues.Count != rightValues.Count)
            {
                return false;
            }

            for (int i = 0; i < leftValues.Count; i++)
            {
                if (!string.Equals(leftValues[i], rightValues[i], StringComparison.Ordinal))
                {
                    return false;
                }
            }
        }

        return true;
    }

    internal static void WriteTaskSpec(ArrayBufferWriter<byte> w, TaskSpec s)
    {
        WriteInt32(w, (int)s.Kind);
        WriteString(w, s.SpiderId.Value);
        WriteString(w, s.SpiderVersion.PackageId);
        WriteString(w, s.SpiderVersion.Version);
        WriteString(w, s.SpiderVersion.ContentHash);
        WriteString(w, s.TargetName);
        WriteString(w, s.SchemaId);
        WriteBytes(w, s.InputUtf8Json.Span);
        WriteOptionalStoredRef(w, s.LargeInputRef);
        WriteOptionalRequestSpec(w, s.DeclarativeRequest);
        WriteOptionalString(w, s.BusinessKey);
        WriteString(w, s.TenantId.Value);
        WriteString(w, s.SolutionId.Value);
        WriteString(w, s.SourceId);
        WriteString(w, s.AuthorizationScope);
        WriteOptionalString(w, s.SessionAffinityKey);
        WriteInt32(w, s.Priority);
        WriteOptionalDateTimeOffset(w, s.DueAtUtc);
        WriteOptionalDateTimeOffset(w, s.DeadlineUtc);
        WriteDedupPolicy(w, s.DedupPolicy);
        WriteRetryPolicy(w, s.RetryPolicy);
        WriteOptionalInt64(w, s.ParentTaskId?.Value);
    }

    internal static TaskSpec ReadTaskSpec(ReadOnlySpan<byte> d, ref int pos)
    {
        TaskKind kind = (TaskKind)ReadInt32(d, ref pos);
        SpiderId spiderId = new(ReadString(d, ref pos));
        SpiderVersionId ver = new(ReadString(d, ref pos), ReadString(d, ref pos), ReadString(d, ref pos));
        string targetName = ReadString(d, ref pos);
        string schemaId = ReadString(d, ref pos);
        byte[] input = ReadBytes(d, ref pos);
        StoredObjectRef? largeRef = ReadOptionalStoredRef(d, ref pos);
        RequestSpec? req = ReadOptionalRequestSpec(d, ref pos);
        string? bk = ReadOptionalString(d, ref pos);
        TenantId tenant = new(ReadString(d, ref pos));
        SolutionId sol = new(ReadString(d, ref pos));
        string source = ReadString(d, ref pos);
        string authScope = ReadString(d, ref pos);
        string? sessionAffinity = ReadOptionalString(d, ref pos);
        int priority = ReadInt32(d, ref pos);
        DateTimeOffset? dueAt = ReadOptionalDateTimeOffset(d, ref pos);
        DateTimeOffset? deadline = ReadOptionalDateTimeOffset(d, ref pos);
        DedupPolicy dedup = ReadDedupPolicy(d, ref pos);
        RetryPolicy retry = ReadRetryPolicy(d, ref pos);
        long? parentId = ReadOptionalInt64(d, ref pos);

        return new TaskSpec(
            kind,
            spiderId,
            ver,
            targetName,
            schemaId,
            input,
            largeRef,
            req,
            bk,
            tenant,
            sol,
            source,
            authScope,
            sessionAffinity,
            priority,
            dueAt,
            deadline,
            dedup,
            retry,
            parentId.HasValue ? new GlobalTaskId(parentId.Value) : null);
    }

    private static void WriteOptionalRequestSpec(ArrayBufferWriter<byte> w, RequestSpec? req)
    {
        if (req is null)
        {
            WriteByte(w, 0);
            return;
        }

        WriteByte(w, 1);
        WriteString(w, req.Method);
        WriteString(w, req.RequestUri.OriginalString);
        WriteString(w, req.Target.SourceId);
        WriteOptionalString(w, req.Target.AllowedOrigin?.AbsoluteUri);
        WriteString(w, req.Target.AuthorizationScope);
        WriteOptionalString(w, req.Target.SessionId);
        WriteString(w, req.Target.TransportId);
        WriteOptionalString(w, req.Target.TargetPathOrUri);

        WriteInt32(w, req.Headers.Count);
        foreach ((string k, IReadOnlyList<string> vals) in req.Headers)
        {
            WriteString(w, k);
            WriteInt32(w, vals.Count);
            for (int i = 0; i < vals.Count; i++)
            {
                WriteString(w, vals[i]);
            }
        }

        WriteRequestBody(w, req.Body);
        WriteInt32(w, (int)req.ResponseMode);
        WriteInt32(w, (int)req.Idempotency);
        WriteInt64(w, req.Timeout.Ticks);
        WriteRetryPolicy(w, req.RetryPolicy);
        WriteDedupPolicy(w, req.DedupPolicy);
        WriteOptionalString(w, req.HandlerId);
        WriteOptionalString(w, req.SessionAffinityKey);
        WriteInt32(w, req.Priority);
        WriteOptionalDateTimeOffset(w, req.DueAtUtc);
        WriteOptionalDateTimeOffset(w, req.DeadlineUtc);
    }

    private static RequestSpec? ReadOptionalRequestSpec(ReadOnlySpan<byte> d, ref int pos)
    {
        if (ReadByte(d, ref pos) == 0)
        {
            return null;
        }

        string method = ReadString(d, ref pos);
        string uriStr = ReadString(d, ref pos);
        string sourceId = ReadString(d, ref pos);
        string? originStr = ReadOptionalString(d, ref pos);
        string authScope = ReadString(d, ref pos);
        string? sessId = ReadOptionalString(d, ref pos);
        string transportId = ReadString(d, ref pos);
        string? targetPath = ReadOptionalString(d, ref pos);

        RequestTarget target = new(
            sourceId,
            originStr is null ? null : new Uri(originStr, UriKind.Absolute),
            authScope,
            sessId,
            transportId,
            targetPath);

        int headerCount = ReadInt32(d, ref pos);
        if (headerCount < 0 || (long)headerCount * 8L > d.Length - pos)
        {
            throw new InvalidDataException($"Invalid RequestSpec header count {headerCount} for remaining payload ({d.Length - pos} bytes).");
        }

        Dictionary<string, IReadOnlyList<string>> headers = new(headerCount, StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < headerCount; i++)
        {
            string key = ReadString(d, ref pos);
            int valCount = ReadInt32(d, ref pos);
            if (valCount < 0 || (long)valCount * 4L > d.Length - pos)
            {
                throw new InvalidDataException($"Invalid RequestSpec header value count {valCount} for remaining payload ({d.Length - pos} bytes).");
            }

            string[] vals = new string[valCount];
            for (int j = 0; j < valCount; j++)
            {
                vals[j] = ReadString(d, ref pos);
            }

            headers[key] = vals;
        }

        RequestBodySpec body = ReadRequestBody(d, ref pos);
        ResponseMode respMode = (ResponseMode)ReadInt32(d, ref pos);
        RequestIdempotency idem = (RequestIdempotency)ReadInt32(d, ref pos);
        TimeSpan timeout = TimeSpan.FromTicks(ReadInt64(d, ref pos));
        RetryPolicy retry = ReadRetryPolicy(d, ref pos);
        DedupPolicy dedup = ReadDedupPolicy(d, ref pos);
        string? handlerId = ReadOptionalString(d, ref pos);
        string? sessionAffinity = ReadOptionalString(d, ref pos);
        int priority = ReadInt32(d, ref pos);
        DateTimeOffset? dueAt = ReadOptionalDateTimeOffset(d, ref pos);
        DateTimeOffset? deadline = ReadOptionalDateTimeOffset(d, ref pos);

        return new RequestSpec(
            method,
            new Uri(uriStr, UriKind.RelativeOrAbsolute),
            target,
            headers,
            body,
            respMode,
            idem,
            timeout,
            retry,
            dedup,
            handlerId,
            sessionAffinity,
            priority,
            dueAt,
            deadline);
    }

    private static void WriteRequestBody(ArrayBufferWriter<byte> w, RequestBodySpec body)
    {
        WriteByte(w, (byte)body.Kind);
        switch (body.Kind)
        {
            case RequestBodyKind.Empty:
                break;
            case RequestBodyKind.Utf8Json:
            case RequestBodyKind.Bytes:
                WriteBytes(w, body.PayloadBytes.Span);
                WriteOptionalString(w, body.ContentType);
                break;
            case RequestBodyKind.FormUrlEncoded:
                int count = body.FormFields?.Count ?? 0;
                WriteInt32(w, count);
                if (body.FormFields is not null)
                {
                    foreach ((string k, string v) in body.FormFields)
                    {
                        WriteString(w, k);
                        WriteString(w, v);
                    }
                }

                break;
            case RequestBodyKind.StoredRef:
                WriteOptionalStoredRef(w, body.StoredRef);
                break;
        }
    }

    private static RequestBodySpec ReadRequestBody(ReadOnlySpan<byte> d, ref int pos)
    {
        RequestBodyKind kind = (RequestBodyKind)ReadByte(d, ref pos);
        switch (kind)
        {
            case RequestBodyKind.Empty:
                return RequestBodySpec.Empty;
            case RequestBodyKind.Utf8Json:
            {
                byte[] bytes = ReadBytes(d, ref pos);
                _ = ReadOptionalString(d, ref pos);
                return RequestBodySpec.FromUtf8Json(bytes);
            }
            case RequestBodyKind.Bytes:
            {
                byte[] bytes = ReadBytes(d, ref pos);
                string? ct = ReadOptionalString(d, ref pos);
                return RequestBodySpec.FromBytes(bytes, ct ?? "application/octet-stream");
            }
            case RequestBodyKind.FormUrlEncoded:
            {
                int count = ReadInt32(d, ref pos);
                if (count < 0 || (long)count * 8L > d.Length - pos)
                {
                    throw new InvalidDataException($"Invalid FormUrlEncoded field count {count} for remaining payload ({d.Length - pos} bytes).");
                }

                KeyValuePair<string, string>[] fields = new KeyValuePair<string, string>[count];
                for (int i = 0; i < count; i++)
                {
                    fields[i] = new KeyValuePair<string, string>(ReadString(d, ref pos), ReadString(d, ref pos));
                }

                return RequestBodySpec.FromForm(fields);
            }
            case RequestBodyKind.StoredRef:
                return RequestBodySpec.FromStoredRef(ReadOptionalStoredRef(d, ref pos)!);
            default:
                throw new InvalidDataException($"Unknown RequestBodyKind {kind}.");
        }
    }

    private static void WriteOptionalStoredRef(ArrayBufferWriter<byte> w, StoredObjectRef? obj)
    {
        if (obj is null)
        {
            WriteByte(w, 0);
            return;
        }

        WriteByte(w, 1);
        WriteString(w, obj.StoreId);
        WriteString(w, obj.Bucket);
        WriteString(w, obj.Key);
        WriteOptionalString(w, obj.Digest?.Value);
        WriteInt64(w, obj.LengthBytes);
        WriteOptionalString(w, obj.ContentType);
        WriteOptionalString(w, obj.VersionId);
    }

    private static StoredObjectRef? ReadOptionalStoredRef(ReadOnlySpan<byte> d, ref int pos)
    {
        if (ReadByte(d, ref pos) == 0)
        {
            return null;
        }

        string storeId = ReadString(d, ref pos);
        string bucket = ReadString(d, ref pos);
        string key = ReadString(d, ref pos);
        string? digest = ReadOptionalString(d, ref pos);
        long len = ReadInt64(d, ref pos);
        string? ct = ReadOptionalString(d, ref pos);
        string? ver = ReadOptionalString(d, ref pos);
        return new StoredObjectRef(storeId, bucket, key, digest is null ? null : new AssetId(digest), len, ct, ver);
    }

    private static void WriteDedupPolicy(ArrayBufferWriter<byte> w, DedupPolicy p)
    {
        WriteInt32(w, (int)p.ScopeKind);
        WriteByte(w, p.Enabled ? (byte)1 : (byte)0);
        WriteOptionalString(w, p.CustomScopeId);
        WriteOptionalInt64(w, p.RefreshInterval?.Ticks);
    }

    private static DedupPolicy ReadDedupPolicy(ReadOnlySpan<byte> d, ref int pos) =>
        new(
            (DedupScopeKind)ReadInt32(d, ref pos),
            ReadByte(d, ref pos) == 1,
            ReadOptionalString(d, ref pos),
            ReadOptionalInt64(d, ref pos) is long ticks ? TimeSpan.FromTicks(ticks) : null);

    private static void WriteRetryPolicy(ArrayBufferWriter<byte> w, RetryPolicy p)
    {
        WriteInt32(w, p.MaxAttempts);
        WriteInt64(w, p.InitialDelay.Ticks);
        WriteInt64(w, p.MaxDelay.Ticks);
        WriteDouble(w, p.BackoffMultiplier);
        WriteByte(w, p.RespectRetryAfter ? (byte)1 : (byte)0);
        WriteOptionalInt64(w, p.MaxTotalDuration?.Ticks);
    }

    private static RetryPolicy ReadRetryPolicy(ReadOnlySpan<byte> d, ref int pos) =>
        new(
            ReadInt32(d, ref pos),
            TimeSpan.FromTicks(ReadInt64(d, ref pos)),
            TimeSpan.FromTicks(ReadInt64(d, ref pos)),
            ReadDouble(d, ref pos),
            ReadByte(d, ref pos) == 1,
            ReadOptionalInt64(d, ref pos) is long ticks ? TimeSpan.FromTicks(ticks) : null);

    private static void WriteByte(ArrayBufferWriter<byte> w, byte v)
    {
        Span<byte> s = w.GetSpan(1);
        s[0] = v;
        w.Advance(1);
    }

    private static byte ReadByte(ReadOnlySpan<byte> d, ref int pos)
    {
        if (pos < 0 || d.Length - pos < 1)
        {
            throw new InvalidDataException("Unexpected end of L3 binary payload while reading Byte.");
        }

        return d[pos++];
    }

    private static void WriteInt32(ArrayBufferWriter<byte> w, int v)
    {
        Span<byte> s = w.GetSpan(4);
        BinaryPrimitives.WriteInt32LittleEndian(s, v);
        w.Advance(4);
    }

    private static int ReadInt32(ReadOnlySpan<byte> d, ref int pos)
    {
        if (pos < 0 || d.Length - pos < 4)
        {
            throw new InvalidDataException("Unexpected end of L3 binary payload while reading Int32.");
        }

        int v = BinaryPrimitives.ReadInt32LittleEndian(d.Slice(pos, 4));
        pos += 4;
        return v;
    }

    private static void WriteInt64(ArrayBufferWriter<byte> w, long v)
    {
        Span<byte> s = w.GetSpan(8);
        BinaryPrimitives.WriteInt64LittleEndian(s, v);
        w.Advance(8);
    }

    private static long ReadInt64(ReadOnlySpan<byte> d, ref int pos)
    {
        if (pos < 0 || d.Length - pos < 8)
        {
            throw new InvalidDataException("Unexpected end of L3 binary payload while reading Int64.");
        }

        long v = BinaryPrimitives.ReadInt64LittleEndian(d.Slice(pos, 8));
        pos += 8;
        return v;
    }

    private static void WriteDouble(ArrayBufferWriter<byte> w, double v)
    {
        Span<byte> s = w.GetSpan(8);
        BinaryPrimitives.WriteDoubleLittleEndian(s, v);
        w.Advance(8);
    }

    private static double ReadDouble(ReadOnlySpan<byte> d, ref int pos)
    {
        if (pos < 0 || d.Length - pos < 8)
        {
            throw new InvalidDataException("Unexpected end of L3 binary payload while reading Double.");
        }

        double v = BinaryPrimitives.ReadDoubleLittleEndian(d.Slice(pos, 8));
        pos += 8;
        return v;
    }

    private static void WriteOptionalInt64(ArrayBufferWriter<byte> w, long? v)
    {
        if (!v.HasValue)
        {
            WriteByte(w, 0);
            return;
        }

        WriteByte(w, 1);
        WriteInt64(w, v.Value);
    }

    private static long? ReadOptionalInt64(ReadOnlySpan<byte> d, ref int pos) =>
        ReadByte(d, ref pos) == 0 ? null : ReadInt64(d, ref pos);

    private static void WriteOptionalDateTimeOffset(ArrayBufferWriter<byte> w, DateTimeOffset? v)
    {
        if (!v.HasValue)
        {
            WriteByte(w, 0);
            return;
        }

        WriteByte(w, 1);
        WriteInt64(w, v.Value.UtcTicks);
    }

    private static DateTimeOffset? ReadOptionalDateTimeOffset(ReadOnlySpan<byte> d, ref int pos) =>
        ReadByte(d, ref pos) == 0 ? null : new DateTimeOffset(ReadInt64(d, ref pos), TimeSpan.Zero);

    private static void WriteBytes(ArrayBufferWriter<byte> w, ReadOnlySpan<byte> bytes)
    {
        WriteInt32(w, bytes.Length);
        if (!bytes.IsEmpty)
        {
            Span<byte> s = w.GetSpan(bytes.Length);
            bytes.CopyTo(s);
            w.Advance(bytes.Length);
        }
    }

    private static byte[] ReadBytes(ReadOnlySpan<byte> d, ref int pos)
    {
        int len = ReadInt32(d, ref pos);
        if (len < 0 || len > d.Length - pos)
        {
            throw new InvalidDataException($"Invalid L3 byte-array length {len} for remaining payload ({d.Length - pos} bytes).");
        }

        if (len == 0)
        {
            return [];
        }

        byte[] res = d.Slice(pos, len).ToArray();
        pos += len;
        return res;
    }

    private static void WriteString(ArrayBufferWriter<byte> w, string value)
    {
        int byteCount = Encoding.UTF8.GetByteCount(value);
        WriteInt32(w, byteCount);
        if (byteCount > 0)
        {
            Span<byte> s = w.GetSpan(byteCount);
            Encoding.UTF8.GetBytes(value, s);
            w.Advance(byteCount);
        }
    }

    private static string ReadString(ReadOnlySpan<byte> d, ref int pos)
    {
        int len = ReadInt32(d, ref pos);
        if (len < 0 || len > d.Length - pos)
        {
            throw new InvalidDataException($"Invalid L3 UTF-8 string byte length {len} for remaining payload ({d.Length - pos} bytes).");
        }

        if (len == 0)
        {
            return string.Empty;
        }

        string s = Encoding.UTF8.GetString(d.Slice(pos, len));
        pos += len;
        return s;
    }

    private static void WriteOptionalString(ArrayBufferWriter<byte> w, string? value)
    {
        if (value is null)
        {
            WriteByte(w, 0);
            return;
        }

        WriteByte(w, 1);
        WriteString(w, value);
    }

    private static string? ReadOptionalString(ReadOnlySpan<byte> d, ref int pos) =>
        ReadByte(d, ref pos) == 0 ? null : ReadString(d, ref pos);
}
