using System.Globalization;
using System.Text;
using System.Threading.Channels;
using Maguire.Runtime.Observability;
using Serilog.Core;
using Serilog.Events;
using Serilog.Parsing;

namespace Maguire.Hosting.Observability;

/// <summary>
/// Configuration options for the D11 bounded Serilog host pipeline (<c>11-OBSERVABILITY.md</c> §4).
/// </summary>
public sealed class BoundedSerilogOptions
{
    /// <summary>
    /// Gets the configured logging provider name (must remain <c>"Serilog"</c> per D11 lock).
    /// </summary>
    public string Provider { get; init; } = "Serilog";

    /// <summary>
    /// Gets the maximum number of queued log events before excess events are dropped (defaults to 8192).
    /// </summary>
    public int QueueCapacity { get; init; } = 8192;

    /// <summary>
    /// Gets the maximum serialized byte budget for a single log event snapshot (defaults to 8192).
    /// </summary>
    public int MaxEventBytes { get; init; } = 8192;

    /// <summary>
    /// Gets the maximum total buffered bytes allowed across the async log queue (defaults to 64 MiB).
    /// </summary>
    public long MaxBufferedBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>
    /// Gets the maximum bounded flush timeout in milliseconds during host shutdown (defaults to 3000 ms).
    /// </summary>
    public int FlushTimeoutMs { get; init; } = 3000;

    /// <summary>
    /// Validates that all capacities and byte budgets are strictly bounded and positive.
    /// </summary>
    public void Validate()
    {
        if (!string.Equals(Provider, "Serilog", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"Unsupported logging provider '{Provider}'. Only 'Serilog' is permitted.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(QueueCapacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxEventBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxBufferedBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(FlushTimeoutMs);
    }
}

/// <summary>
/// Non-blocking, item- and byte-bounded Serilog <see cref="ILogEventSink"/> bridge (<c>11-OBSERVABILITY.md</c> §4, <c>D11</c>).
/// Synchronously detaches and redacts all template properties and structured fields BEFORE formatting (with strict
/// depth/element caps), emits strictly via constant <c>"{Message}"</c> template (zero template injection), and defers
/// downstream sink disposal safely when shutdown flush times out so <c>Emit</c> never races with <c>Dispose</c>.
/// </summary>
public sealed class BoundedByteBudgetSink : ILogEventSink, IDisposable
{
    private const int MaxStructureDepth = 4;
    private const int MaxCollectionElements = 32;
    private const int MaxFlattenedValueChars = 1024;

    private static readonly MessageTemplate RenderedMessageTemplate =
        new MessageTemplateParser().Parse("{Message}");

    private readonly ILogEventSink _downstream;
    private readonly BoundedSerilogOptions _options;
    private readonly Channel<SanitizedLogSnapshot> _channel;
    private readonly Task _drainTask;
    private readonly CancellationTokenSource _shutdownCts = new();
    private long _bufferedBytes;
    private long _droppedEventsCount;
    private long _downstreamErrorsCount;
    private long _emittedEventsCount;
    private int _disposed;
    private int _downstreamCleanedUp;

    /// <summary>
    /// Initializes a new <see cref="BoundedByteBudgetSink"/> wrapping <paramref name="downstream"/>.
    /// </summary>
    public BoundedByteBudgetSink(ILogEventSink downstream, BoundedSerilogOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(downstream);
        _downstream = downstream;
        _options = options ?? new BoundedSerilogOptions();
        _options.Validate();

        _channel = Channel.CreateBounded<SanitizedLogSnapshot>(new BoundedChannelOptions(_options.QueueCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleWriter = false,
            SingleReader = true,
            AllowSynchronousContinuations = false,
        });

        _drainTask = Task.Run(DrainLoopAsync);
    }

    /// <summary>
    /// Gets the current number of buffered bytes held in the async queue.
    /// </summary>
    public long CurrentBufferedBytes => Interlocked.Read(ref _bufferedBytes);

    /// <summary>
    /// Gets the total number of log events dropped due to item or byte-budget saturation.
    /// </summary>
    public long DroppedEventsCount => Interlocked.Read(ref _droppedEventsCount);

    /// <summary>
    /// Gets the total number of downstream sink write failures suppressed.
    /// </summary>
    public long DownstreamErrorsCount => Interlocked.Read(ref _downstreamErrorsCount);

    /// <summary>
    /// Gets the total number of sanitized events emitted to the downstream sink.
    /// </summary>
    public long EmittedEventsCount => Interlocked.Read(ref _emittedEventsCount);

    /// <inheritdoc />
    public void Emit(LogEvent logEvent)
    {
        ArgumentNullException.ThrowIfNull(logEvent);
        if (Volatile.Read(ref _disposed) != 0)
        {
            Interlocked.Increment(ref _droppedEventsCount);
            return;
        }

        SanitizedLogSnapshot snapshot = CreateSanitizedSnapshot(logEvent, _options.MaxEventBytes);
        if (!TryReserveBytes(snapshot.EstimatedBytes))
        {
            Interlocked.Increment(ref _droppedEventsCount);
            return;
        }

        if (!_channel.Writer.TryWrite(snapshot))
        {
            Interlocked.Add(ref _bufferedBytes, -snapshot.EstimatedBytes);
            Interlocked.Increment(ref _droppedEventsCount);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _channel.Writer.TryComplete();

        try
        {
            if (!_drainTask.Wait(_options.FlushTimeoutMs))
            {
                _shutdownCts.Cancel();
                _drainTask.Wait(TimeSpan.FromMilliseconds(250));
            }
        }
        catch
        {
            // Never fail shutdown due to logging flush timeout or downstream failure.
        }
        finally
        {
            // Only dispose downstream synchronously once _drainTask has exited;
            // otherwise defer disposal to _drainTask completion so Emit() never races with Dispose()!
            if (_drainTask.IsCompleted)
            {
                DisposeDownstreamAndCtsSafe();
            }
            else
            {
                _ = _drainTask.ContinueWith(
                    static (_, state) => ((BoundedByteBudgetSink)state!).DisposeDownstreamAndCtsSafe(),
                    this,
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }
        }
    }

    private void DisposeDownstreamAndCtsSafe()
    {
        if (Interlocked.Exchange(ref _downstreamCleanedUp, 1) != 0)
        {
            return;
        }

        try
        {
            (_downstream as IDisposable)?.Dispose();
        }
        catch
        {
            // Never fail host shutdown on broken downstream sink disposal.
        }
        finally
        {
            try
            {
                _shutdownCts.Dispose();
            }
            catch
            {
            }
        }
    }

    private bool TryReserveBytes(int eventBytes)
    {
        while (true)
        {
            long current = Interlocked.Read(ref _bufferedBytes);
            long next = current + eventBytes;
            if (next > _options.MaxBufferedBytes)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref _bufferedBytes, next, current) == current)
            {
                return true;
            }
        }
    }

    private async Task DrainLoopAsync()
    {
        try
        {
            await foreach (SanitizedLogSnapshot snapshot in _channel.Reader.ReadAllAsync(_shutdownCts.Token).ConfigureAwait(false))
            {
                try
                {
                    LogEvent sanitizedEvent = ReconstructHostLogEvent(snapshot);
                    _downstream.Emit(sanitizedEvent);
                    Interlocked.Increment(ref _emittedEventsCount);
                }
                catch
                {
                    Interlocked.Increment(ref _downstreamErrorsCount);
                }
                finally
                {
                    Interlocked.Add(ref _bufferedBytes, -snapshot.EstimatedBytes);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Shutdown flush timeout reached; release any remaining byte accounting and count un-emitted items as dropped.
            while (_channel.Reader.TryRead(out SanitizedLogSnapshot? remaining))
            {
                Interlocked.Add(ref _bufferedBytes, -remaining.EstimatedBytes);
                Interlocked.Increment(ref _droppedEventsCount);
            }
        }
    }

    private static SanitizedLogSnapshot CreateSanitizedSnapshot(LogEvent logEvent, int maxEventBytes)
    {
        int textBudget = Math.Max(128, maxEventBytes / 2);

        // Redact sensitive template properties and destructured objects BEFORE substituting into rendered message!
        string preRedactedMessage = RenderMessageWithRedactedProperties(logEvent);
        string rendered = LogRedactor.Sanitize(preRedactedMessage, textBudget);

        string? exceptionSummary = logEvent.Exception is not null
            ? LogRedactor.SanitizeException(logEvent.Exception, Math.Max(64, maxEventBytes / 4))
            : null;

        List<KeyValuePair<string, string>> properties = new(logEvent.Properties.Count + (exceptionSummary is not null ? 1 : 0));
        int totalBytes = 64 + Encoding.UTF8.GetByteCount(rendered) + (exceptionSummary is not null ? Encoding.UTF8.GetByteCount(exceptionSummary) : 0);

        foreach ((string key, LogEventPropertyValue value) in logEvent.Properties)
        {
            if (totalBytes >= maxEventBytes)
            {
                break;
            }

            string sanitizedValue = LogRedactor.IsSensitiveKey(key)
                ? "[REDACTED]"
                : LogRedactor.Sanitize(FlattenAndRedactPropertyValue(value), 256);

            int propBytes = Encoding.UTF8.GetByteCount(key) + Encoding.UTF8.GetByteCount(sanitizedValue) + 8;
            if (totalBytes + propBytes > maxEventBytes)
            {
                continue;
            }

            properties.Add(new KeyValuePair<string, string>(key, sanitizedValue));
            totalBytes += propBytes;
        }

        if (exceptionSummary is not null)
        {
            properties.Add(new KeyValuePair<string, string>("exception_summary", exceptionSummary));
        }

        int boundedBytes = Math.Min(maxEventBytes, Math.Max(64, totalBytes));
        return new SanitizedLogSnapshot(
            logEvent.Timestamp,
            logEvent.Level,
            rendered,
            properties,
            boundedBytes);
    }

    private static string RenderMessageWithRedactedProperties(LogEvent logEvent)
    {
        StringBuilder sb = new(128);
        foreach (MessageTemplateToken token in logEvent.MessageTemplate.Tokens)
        {
            switch (token)
            {
                case TextToken textToken:
                    sb.Append(textToken.Text);
                    break;

                case PropertyToken propToken:
                    if (LogRedactor.IsSensitiveKey(propToken.PropertyName))
                    {
                        sb.Append("[REDACTED]");
                    }
                    else if (logEvent.Properties.TryGetValue(propToken.PropertyName, out LogEventPropertyValue? propValue))
                    {
                        sb.Append(FlattenAndRedactPropertyValue(propValue));
                    }
                    else
                    {
                        sb.Append(propToken.ToString());
                    }

                    break;

                default:
                    sb.Append(token.ToString());
                    break;
            }
        }

        return sb.ToString();
    }

    private static string FlattenAndRedactPropertyValue(LogEventPropertyValue value)
    {
        if (value is ScalarValue scalar)
        {
            return FormatScalar(scalar);
        }

        StringBuilder sb = new(128);
        AppendRedactedPropertyValue(value, depth: 0, sb);
        return sb.ToString();
    }

    private static void AppendRedactedPropertyValue(LogEventPropertyValue value, int depth, StringBuilder sb)
    {
        if (sb.Length >= MaxFlattenedValueChars)
        {
            return;
        }

        if (depth >= MaxStructureDepth)
        {
            sb.Append("[...]");
            return;
        }

        switch (value)
        {
            case ScalarValue scalar:
                sb.Append(LogRedactor.Sanitize(FormatScalar(scalar), 256));
                break;

            case StructureValue structure:
                sb.Append('{');
                int structLimit = Math.Min(structure.Properties.Count, MaxCollectionElements);
                for (int i = 0; i < structLimit; i++)
                {
                    if (sb.Length >= MaxFlattenedValueChars)
                    {
                        break;
                    }

                    if (i > 0)
                    {
                        sb.Append(", ");
                    }

                    LogEventProperty prop = structure.Properties[i];
                    sb.Append(prop.Name);
                    sb.Append('=');
                    if (LogRedactor.IsSensitiveKey(prop.Name))
                    {
                        sb.Append("[REDACTED]");
                    }
                    else
                    {
                        AppendRedactedPropertyValue(prop.Value, depth + 1, sb);
                    }
                }

                if (structure.Properties.Count > structLimit)
                {
                    sb.Append(", ...");
                }

                sb.Append('}');
                break;

            case DictionaryValue dictionary:
                sb.Append('{');
                int dictCount = 0;
                foreach (KeyValuePair<ScalarValue, LogEventPropertyValue> kvp in dictionary.Elements)
                {
                    if (dictCount >= MaxCollectionElements || sb.Length >= MaxFlattenedValueChars)
                    {
                        sb.Append(", ...");
                        break;
                    }

                    if (dictCount > 0)
                    {
                        sb.Append(", ");
                    }

                    string keyText = FormatScalar(kvp.Key);
                    sb.Append(LogRedactor.Sanitize(keyText, 64));
                    sb.Append('=');
                    if (LogRedactor.IsSensitiveKey(keyText))
                    {
                        sb.Append("[REDACTED]");
                    }
                    else
                    {
                        AppendRedactedPropertyValue(kvp.Value, depth + 1, sb);
                    }

                    dictCount++;
                }

                sb.Append('}');
                break;

            case SequenceValue sequence:
                sb.Append('[');
                int seqLimit = Math.Min(sequence.Elements.Count, MaxCollectionElements);
                for (int i = 0; i < seqLimit; i++)
                {
                    if (sb.Length >= MaxFlattenedValueChars)
                    {
                        break;
                    }

                    if (i > 0)
                    {
                        sb.Append(", ");
                    }

                    AppendRedactedPropertyValue(sequence.Elements[i], depth + 1, sb);
                }

                if (sequence.Elements.Count > seqLimit)
                {
                    sb.Append(", ...");
                }

                sb.Append(']');
                break;

            default:
                sb.Append(LogRedactor.Sanitize(value.ToString(), 256));
                break;
        }
    }

    private static string FormatScalar(ScalarValue scalar) => scalar.Value switch
    {
        null => "null",
        string s => s,
        IFormattable fmt => fmt.ToString(null, CultureInfo.InvariantCulture),
        _ => scalar.Value.ToString() ?? string.Empty,
    };

    private static LogEvent ReconstructHostLogEvent(SanitizedLogSnapshot snapshot)
    {
        List<LogEventProperty> props = new(snapshot.Properties.Count + 1)
        {
            new("Message", new ScalarValue(snapshot.RenderedMessage)),
        };

        foreach ((string key, string value) in snapshot.Properties)
        {
            if (!string.Equals(key, "Message", StringComparison.Ordinal))
            {
                props.Add(new LogEventProperty(key, new ScalarValue(value)));
            }
        }

        // Emit strictly via constant "{Message}" template — NEVER parse untrusted rendered text as a MessageTemplate!
        return new LogEvent(
            snapshot.Timestamp,
            snapshot.Level,
            exception: null,
            RenderedMessageTemplate,
            props);
    }

    private sealed record SanitizedLogSnapshot(
        DateTimeOffset Timestamp,
        LogEventLevel Level,
        string RenderedMessage,
        IReadOnlyList<KeyValuePair<string, string>> Properties,
        int EstimatedBytes);
}
