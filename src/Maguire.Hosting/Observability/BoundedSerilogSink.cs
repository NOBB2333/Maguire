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
/// Synchronously detaches and redacts all properties into host-only primitives/strings so slow downstream sinks
/// never block hot paths, never exceed <see cref="BoundedSerilogOptions.MaxBufferedBytes"/>, and never pin plugin
/// <see cref="Type"/>, DTO, or <see cref="Exception"/> objects in async queues.
/// </summary>
public sealed class BoundedByteBudgetSink : ILogEventSink, IDisposable
{
    private static readonly MessageTemplateParser TemplateParser = new();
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
            _shutdownCts.Dispose();
            (_downstream as IDisposable)?.Dispose();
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
        string rendered = LogRedactor.Sanitize(logEvent.RenderMessage(CultureInfo.InvariantCulture), textBudget);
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
                : LogRedactor.Sanitize(FormatPropertyValue(value), 256);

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

    private static string FormatPropertyValue(LogEventPropertyValue value) => value switch
    {
        ScalarValue scalar when scalar.Value is null => "null",
        ScalarValue scalar when scalar.Value is string s => s,
        ScalarValue scalar when scalar.Value is IFormattable fmt => fmt.ToString(null, CultureInfo.InvariantCulture),
        ScalarValue scalar => scalar.Value?.ToString() ?? string.Empty,
        _ => value.ToString(),
    };

    private static LogEvent ReconstructHostLogEvent(SanitizedLogSnapshot snapshot)
    {
        List<LogEventProperty> props = new(snapshot.Properties.Count);
        foreach ((string key, string value) in snapshot.Properties)
        {
            props.Add(new LogEventProperty(key, new ScalarValue(value)));
        }

        MessageTemplate template = TemplateParser.Parse(snapshot.RenderedMessage);
        return new LogEvent(
            snapshot.Timestamp,
            snapshot.Level,
            exception: null,
            template,
            props);
    }

    private sealed record SanitizedLogSnapshot(
        DateTimeOffset Timestamp,
        LogEventLevel Level,
        string RenderedMessage,
        IReadOnlyList<KeyValuePair<string, string>> Properties,
        int EstimatedBytes);
}
