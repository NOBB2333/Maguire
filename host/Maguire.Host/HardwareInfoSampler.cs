using Hardware.Info;
using Maguire.Abstractions.Observability;
using Maguire.Hosting.Observability;
using Maguire.Runtime.Observability;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Maguire.Host;

/// <summary>
/// Optional default-off <c>M02</c> host-level sampler backed by <c>Hardware.Info 101.1.1.1</c>.
/// Calls strictly <see cref="IHardwareInfo.RefreshCPUList"/> and <see cref="IHardwareInfo.RefreshMemoryStatus"/>;
/// NEVER calls <c>RefreshAll()</c>.
/// </summary>
internal sealed class HardwareInfoSampler : IHostHardwareMetricsSource, IHostedService, IDisposable
{
    private readonly HardwareInfo _hardwareInfo = new();
    private readonly NonOverlappingSamplerRunner _runner;
    private readonly TimeProvider _timeProvider;
    private readonly Lock _sampleLock = new();
    private HostHardwareSample? _latest;

    public HardwareInfoSampler(
        TimeSpan? interval = null,
        TimeProvider? timeProvider = null,
        ILogger<HardwareInfoSampler>? logger = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _runner = new NonOverlappingSamplerRunner(
            "hardware-m02",
            interval ?? TimeSpan.FromSeconds(60),
            SampleOnceCoreAsync,
            MarkStale,
            logger);
    }

    public HostHardwareSample? GetLatestSample() => Volatile.Read(ref _latest);

    public ValueTask<bool> SampleOnceAsync(CancellationToken ct = default) => _runner.ExecuteSingleProbeAsync(ct);

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _runner.Start();
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) =>
        _runner.StopAsync(TimeSpan.FromSeconds(2));

    private ValueTask<bool> SampleOnceCoreAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
        try
        {
            // M02 rule: strictly CPU & Memory refresh only — NEVER call RefreshAll().
            _hardwareInfo.RefreshCPUList(includePercentProcessorTime: true);
            _hardwareInfo.RefreshMemoryStatus();

            double? avgCpu = null;
            if (_hardwareInfo.CpuList.Count > 0)
            {
                double sum = 0.0;
                int counted = 0;
                foreach (CPU cpu in _hardwareInfo.CpuList)
                {
                    sum += cpu.PercentProcessorTime;
                    counted++;
                }

                if (counted > 0)
                {
                    avgCpu = Math.Clamp(sum / counted, 0.0, 100.0);
                }
            }

            long? totalMem = _hardwareInfo.MemoryStatus.TotalPhysical > 0
                ? checked((long)Math.Min(_hardwareInfo.MemoryStatus.TotalPhysical, long.MaxValue))
                : null;
            long? availMem = _hardwareInfo.MemoryStatus.TotalPhysical > 0
                ? checked((long)Math.Min(_hardwareInfo.MemoryStatus.AvailablePhysical, long.MaxValue))
                : null;

            using (_sampleLock.EnterScope())
            {
                Volatile.Write(ref _latest, new HostHardwareSample(
                    nowUtc,
                    avgCpu,
                    totalMem,
                    availMem,
                    IsStale: false,
                    SanitizedError: null));
            }

            return ValueTask.FromResult(true);
        }
        catch (Exception ex)
        {
            string err = LogRedactor.SanitizeException(ex, 256);
            using (_sampleLock.EnterScope())
            {
                HostHardwareSample? prev = _latest;
                Volatile.Write(ref _latest, new HostHardwareSample(
                    prev?.SampledAtUtc ?? nowUtc,
                    prev?.CpuLoadPercent,
                    prev?.TotalPhysicalMemoryBytes,
                    prev?.AvailablePhysicalMemoryBytes,
                    IsStale: true,
                    SanitizedError: err));
            }

            return ValueTask.FromResult(false);
        }
    }

    private void MarkStale()
    {
        using (_sampleLock.EnterScope())
        {
            if (_latest is not null && !_latest.IsStale)
            {
                Volatile.Write(ref _latest, _latest with { IsStale = true });
            }
        }
    }

    public void Dispose() => _runner.Dispose();
}
