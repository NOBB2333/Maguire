using Maguire.Abstractions.Observability;
using Maguire.Runtime.Observability;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Serilog;
using Serilog.Core;
using Serilog.Events;

namespace Maguire.Hosting.Observability;

/// <summary>
/// Host DI and Serilog/OpenTelemetry observability wiring extensions (<c>11-OBSERVABILITY.md</c> §1, §4).
/// </summary>
public static class ObservabilityServiceCollectionExtensions
{
    /// <summary>
    /// Registers Maguire runtime observability (<see cref="RuntimeTelemetry"/>, <see cref="FaultIsolatedExecutionObserver"/>),
    /// OpenTelemetry tracing/metrics for <c>Maguire.Runtime</c>, and the bounded Serilog host pipeline.
    /// </summary>
    public static IServiceCollection AddMaguireObservability(
        this IServiceCollection services,
        BoundedSerilogOptions? serilogOptions = null,
        ILogEventSink? downstreamSink = null,
        LogEventLevel minimumLevel = LogEventLevel.Information)
    {
        ArgumentNullException.ThrowIfNull(services);

        BoundedSerilogOptions options = serilogOptions ?? new BoundedSerilogOptions();
        options.Validate();

        services.TryAddSingleton(options);
        services.TryAddSingleton<RuntimeTelemetry>();
        services.TryAddSingleton<IExecutionObserver>(sp =>
            new FaultIsolatedExecutionObserver(
                Array.Empty<IExecutionObserver>(),
                sp.GetRequiredService<RuntimeTelemetry>(),
                sp.GetService<Microsoft.Extensions.Logging.ILogger<FaultIsolatedExecutionObserver>>()));

        services.AddOpenTelemetry()
            .WithTracing(tracing => tracing.AddSource(RuntimeTelemetry.InstrumentationName))
            .WithMetrics(metrics => metrics.AddMeter(RuntimeTelemetry.InstrumentationName));

        if (downstreamSink is not null)
        {
            BoundedByteBudgetSink boundedSink = new(downstreamSink, options);
            services.AddSingleton(boundedSink);
            services.AddLogging(logging =>
            {
                Logger logger = new LoggerConfiguration()
                    .MinimumLevel.Is(minimumLevel)
                    .Enrich.FromLogContext()
                    .WriteTo.Sink(boundedSink)
                    .CreateLogger();

                logging.AddSerilog(logger, dispose: true);
            });
        }

        return services;
    }
}
