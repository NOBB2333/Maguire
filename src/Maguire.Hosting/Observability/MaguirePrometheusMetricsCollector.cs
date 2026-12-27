using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text;
using Maguire.Runtime.Observability;

namespace Maguire.Hosting.Observability;

/// <summary>
/// Pure BCL <see cref="MeterListener"/> collector subscribed to <see cref="RuntimeTelemetry.InstrumentationName"/>
/// emitting Prometheus <c>text/plain; version=0.0.4</c> exposition with strictly low-cardinality labels
/// (<c>11-OBSERVABILITY.md</c> §3, <c>ADR-0001</c>, <c>ADR-0006</c>).
/// </summary>
public sealed class MaguirePrometheusMetricsCollector : IDisposable
{
    private static readonly double[] DefaultMillisecondBucketBounds =
    [
        1.0,
        5.0,
        10.0,
        25.0,
        50.0,
        100.0,
        250.0,
        500.0,
        1_000.0,
        2_500.0,
        5_000.0,
        10_000.0,
        30_000.0,
        60_000.0,
    ];

    private static readonly HashSet<string> AllowedLowCardinalityLabels = new(StringComparer.Ordinal)
    {
        "stage",
        "outcome",
        "wait_reason",
        "role",
        "pool",
        "source_class",
    };

    private readonly MeterListener _listener;
    private readonly ConcurrentDictionary<MetricKey, long> _counters = new();
    private readonly ConcurrentDictionary<MetricKey, HistogramAccumulator> _histograms = new();
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="MaguirePrometheusMetricsCollector"/> and starts listening to <c>Maguire.Runtime</c>.
    /// </summary>
    public MaguirePrometheusMetricsCollector()
    {
        _listener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (string.Equals(instrument.Meter.Name, RuntimeTelemetry.InstrumentationName, StringComparison.Ordinal))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };

        _listener.SetMeasurementEventCallback<long>(OnLongMeasurement);
        _listener.SetMeasurementEventCallback<double>(OnDoubleMeasurement);
        _listener.Start();
    }

    /// <summary>
    /// Renders current collected metrics in Prometheus <c>text/plain; version=0.0.4</c> format.
    /// </summary>
    public string RenderPrometheusText()
    {
        StringBuilder sb = new(1024);

        sb.AppendLine("# HELP maguire_executions_started_total Total execution stages started.");
        sb.AppendLine("# TYPE maguire_executions_started_total counter");
        AppendCounters(sb, "maguire.executions.started", "maguire_executions_started_total");

        sb.AppendLine("# HELP maguire_executions_completed_total Total execution stages completed.");
        sb.AppendLine("# TYPE maguire_executions_completed_total counter");
        AppendCounters(sb, "maguire.executions.completed", "maguire_executions_completed_total");

        sb.AppendLine("# HELP maguire_observer_errors_total Total isolated observer errors suppressed.");
        sb.AppendLine("# TYPE maguire_observer_errors_total counter");
        AppendCounters(sb, "maguire.observer.errors", "maguire_observer_errors_total");

        sb.AppendLine("# HELP maguire_executions_duration_ms Execution stage duration histogram in milliseconds.");
        sb.AppendLine("# TYPE maguire_executions_duration_ms histogram");
        AppendHistogram(sb, "maguire.executions.duration_ms", "maguire_executions_duration_ms");

        sb.AppendLine("# HELP maguire_admission_wait_ms Admission wait duration histogram in milliseconds.");
        sb.AppendLine("# TYPE maguire_admission_wait_ms histogram");
        AppendHistogram(sb, "maguire.admission.wait_ms", "maguire_admission_wait_ms");

        return sb.ToString();
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (!_disposed)
        {
            _disposed = true;
            _listener.Dispose();
        }
    }

    private void OnLongMeasurement(
        Instrument instrument,
        long measurement,
        ReadOnlySpan<KeyValuePair<string, object?>> tags,
        object? state)
    {
        MetricKey key = BuildKey(instrument.Name, tags);
        _counters.AddOrUpdate(key, measurement, (_, existing) => existing + measurement);
    }

    private void OnDoubleMeasurement(
        Instrument instrument,
        double measurement,
        ReadOnlySpan<KeyValuePair<string, object?>> tags,
        object? state)
    {
        MetricKey key = BuildKey(instrument.Name, tags);
        HistogramAccumulator acc = _histograms.GetOrAdd(key, static _ => new HistogramAccumulator());
        acc.Record(measurement);
    }

    private void AppendCounters(StringBuilder sb, string instrumentName, string promName)
    {
        bool any = false;
        foreach (KeyValuePair<MetricKey, long> kv in _counters.OrderBy(static p => p.Key.LabelString, StringComparer.Ordinal))
        {
            if (!string.Equals(kv.Key.InstrumentName, instrumentName, StringComparison.Ordinal))
            {
                continue;
            }

            any = true;
            sb.Append(promName);
            if (!string.IsNullOrEmpty(kv.Key.LabelString))
            {
                sb.Append('{').Append(kv.Key.LabelString).Append('}');
            }

            sb.Append(' ').Append(kv.Value.ToString(CultureInfo.InvariantCulture)).AppendLine();
        }

        if (!any)
        {
            sb.Append(promName).AppendLine(" 0");
        }
    }

    private void AppendHistogram(StringBuilder sb, string instrumentName, string promName)
    {
        bool any = false;
        foreach (KeyValuePair<MetricKey, HistogramAccumulator> kv in _histograms.OrderBy(static p => p.Key.LabelString, StringComparer.Ordinal))
        {
            if (!string.Equals(kv.Key.InstrumentName, instrumentName, StringComparison.Ordinal))
            {
                continue;
            }

            any = true;
            (long count, double sum, long[] cumulativeBuckets) = kv.Value.Snapshot();
            string baseLabels = kv.Key.LabelString;
            string labelsWithBraces = string.IsNullOrEmpty(baseLabels) ? string.Empty : $"{{{baseLabels}}}";

            for (int i = 0; i < DefaultMillisecondBucketBounds.Length; i++)
            {
                string le = DefaultMillisecondBucketBounds[i].ToString("G", CultureInfo.InvariantCulture);
                sb.Append(promName).Append("_bucket{");
                if (!string.IsNullOrEmpty(baseLabels))
                {
                    sb.Append(baseLabels).Append(',');
                }

                sb.Append("le=\"").Append(le).Append("\"} ")
                  .Append(cumulativeBuckets[i].ToString(CultureInfo.InvariantCulture))
                  .AppendLine();
            }

            sb.Append(promName).Append("_bucket{");
            if (!string.IsNullOrEmpty(baseLabels))
            {
                sb.Append(baseLabels).Append(',');
            }

            sb.Append("le=\"+Inf\"} ")
              .Append(count.ToString(CultureInfo.InvariantCulture))
              .AppendLine();

            sb.Append(promName).Append("_sum").Append(labelsWithBraces).Append(' ').Append(sum.ToString("G", CultureInfo.InvariantCulture)).AppendLine();
            sb.Append(promName).Append("_count").Append(labelsWithBraces).Append(' ').Append(count.ToString(CultureInfo.InvariantCulture)).AppendLine();
        }

        if (!any)
        {
            for (int i = 0; i < DefaultMillisecondBucketBounds.Length; i++)
            {
                string le = DefaultMillisecondBucketBounds[i].ToString("G", CultureInfo.InvariantCulture);
                sb.Append(promName).Append("_bucket{le=\"").Append(le).AppendLine("\"} 0");
            }

            sb.Append(promName).AppendLine("_bucket{le=\"+Inf\"} 0");
            sb.Append(promName).AppendLine("_sum 0");
            sb.Append(promName).AppendLine("_count 0");
        }
    }

    private static MetricKey BuildKey(string instrumentName, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        if (tags.IsEmpty)
        {
            return new MetricKey(instrumentName, string.Empty);
        }

        List<(string Key, string Value)> pairs = new(tags.Length);
        foreach (KeyValuePair<string, object?> tag in tags)
        {
            if (AllowedLowCardinalityLabels.Contains(tag.Key) && tag.Value is not null)
            {
                pairs.Add((tag.Key, Convert.ToString(tag.Value, CultureInfo.InvariantCulture) ?? string.Empty));
            }
        }

        if (pairs.Count == 0)
        {
            return new MetricKey(instrumentName, string.Empty);
        }

        pairs.Sort(static (a, b) => StringComparer.Ordinal.Compare(a.Key, b.Key));
        StringBuilder sb = new();
        for (int i = 0; i < pairs.Count; i++)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            sb.Append(pairs[i].Key)
              .Append("=\"")
              .Append(EscapeLabelValue(pairs[i].Value))
              .Append('"');
        }

        return new MetricKey(instrumentName, sb.ToString());
    }

    private static string EscapeLabelValue(string value) =>
        value.Replace("\\", "\\\\", StringComparison.Ordinal)
             .Replace("\"", "\\\"", StringComparison.Ordinal)
             .Replace("\n", "\\n", StringComparison.Ordinal);

    private readonly record struct MetricKey(string InstrumentName, string LabelString);

    private sealed class HistogramAccumulator
    {
        private readonly Lock _gate = new();
        private readonly long[] _bucketCounts = new long[DefaultMillisecondBucketBounds.Length];
        private long _count;
        private double _sum;

        public void Record(double value)
        {
            using (_gate.EnterScope())
            {
                _count++;
                _sum += value;
                for (int i = 0; i < DefaultMillisecondBucketBounds.Length; i++)
                {
                    if (value <= DefaultMillisecondBucketBounds[i])
                    {
                        _bucketCounts[i]++;
                    }
                }
            }
        }

        public (long Count, double Sum, long[] CumulativeBuckets) Snapshot()
        {
            using (_gate.EnterScope())
            {
                long[] copy = new long[_bucketCounts.Length];
                Array.Copy(_bucketCounts, copy, _bucketCounts.Length);
                return (_count, _sum, copy);
            }
        }
    }
}
