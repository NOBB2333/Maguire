using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;

namespace Maguire.Benchmarks.Micro;

internal sealed record MicroBenchmarkResult(
    string Group,
    string Name,
    int Rounds,
    int OpsPerRound,
    double MedianNsPerOp,
    double MinNsPerOp,
    double MaxNsPerOp,
    double P99NsPerOp,
    double OpsPerSecond,
    double AllocatedBytesPerOp);

internal static class SmokeSuiteRunner
{
    private static readonly JsonSerializerOptions PrettyJson = new() { WriteIndented = true };

    public static int Run(string outputDir)
    {
        Directory.CreateDirectory(outputDir);
        List<MicroBenchmarkResult> results = [];

        IdAllocationBenchmarks idBench = new();
        idBench.Setup();
        try
        {
            results.Add(Measure("IdAllocation", "InterlockedIncrement", 500_000, () => _ = idBench.InterlockedIncrement()));
            results.Add(Measure("IdAllocation", "HiLoHotPathNextId", 500_000, () => _ = idBench.HiLoHotPathNextId()));
        }
        finally
        {
            idBench.Cleanup();
        }

        ExactIndexAndFilterBenchmarks indexBench = new();
        indexBench.Setup();
        results.Add(Measure("ExactIndexAndFilter", "ConcurrentDictionaryLookup", 200_000, () => _ = indexBench.ConcurrentDictionaryLookup()));
        results.Add(Measure("ExactIndexAndFilter", "ShardedExactIndexTryGet", 200_000, () => _ = indexBench.ShardedExactIndexTryGet()));
        results.Add(Measure("ExactIndexAndFilter", "BinaryFuse16MayContain", 200_000, () => _ = indexBench.BinaryFuse16MayContain()));
        results.Add(Measure("ExactIndexAndFilter", "DenseBitmapTest", 500_000, () => _ = indexBench.DenseBitmapTest()));

        ReadyQueueBenchmarks queueBench = new();
        queueBench.Setup();
        try
        {
            results.Add(Measure("ReadyQueue", "BoundedChannelEnqueueDequeue", 200_000, () => _ = queueBench.BoundedChannelEnqueueDequeue()));
            results.Add(Measure("ReadyQueue", "SingleOwnerRingEnqueueDequeue", 200_000, () => _ = queueBench.SingleOwnerRingEnqueueDequeue()));
        }
        finally
        {
            queueBench.Cleanup();
        }

        TimingWheelBenchmarks wheelBench = new();
        results.Add(Measure("TimingWheel", "PriorityQueueEnqueueDequeue", 200_000, () => _ = wheelBench.PriorityQueueEnqueueDequeue()));
        results.Add(Measure("TimingWheel", "TimingWheelScheduleAndCancel", 200_000, () => _ = wheelBench.TimingWheelScheduleAndCancel()));
        results.Add(Measure("TimingWheel", "TimingWheelScheduleAndFire", 100_000, () => _ = wheelBench.TimingWheelScheduleAndFire()));

        ParsingBenchmarks parsingBench = new();
        results.Add(Measure("Parsing", "StringJsonDeserialize", 50_000, () => _ = parsingBench.StringJsonDeserialize()));
        results.Add(Measure("Parsing", "Utf8SpanSourceGenParse", 50_000, () => _ = parsingBench.Utf8SpanSourceGenParse()));
        results.Add(Measure("Parsing", "HtmlSelectTitleAndPrice", 1_000, () => _ = parsingBench.HtmlSelectTitleAndPrice()));

        var envelope = new
        {
            suite = "Maguire.Benchmarks.Micro",
            mode = "smoke-suite-release",
            machine = "Ben-host",
            osDescription = RuntimeInformation.OSDescription.Trim(),
            architecture = RuntimeInformation.OSArchitecture.ToString(),
            runtime = RuntimeInformation.FrameworkDescription,
            processorCount = Environment.ProcessorCount,
            recordedAtUtc = DateTimeOffset.UtcNow,
            results,
        };

        string jsonPath = Path.Combine(outputDir, "micro-summary.json");
        File.WriteAllText(jsonPath, JsonSerializer.Serialize(envelope, PrettyJson));

        StringBuilder csv = new();
        csv.AppendLine("Group,Name,Rounds,OpsPerRound,MedianNsPerOp,MinNsPerOp,MaxNsPerOp,P99NsPerOp,OpsPerSecond,AllocatedBytesPerOp");
        foreach (MicroBenchmarkResult r in results)
        {
            csv.AppendLine(string.Format(
                CultureInfo.InvariantCulture,
                "{0},{1},{2},{3},{4:F2},{5:F2},{6:F2},{7:F2},{8:F0},{9:F2}",
                r.Group,
                r.Name,
                r.Rounds,
                r.OpsPerRound,
                r.MedianNsPerOp,
                r.MinNsPerOp,
                r.MaxNsPerOp,
                r.P99NsPerOp,
                r.OpsPerSecond,
                r.AllocatedBytesPerOp));
        }

        string csvPath = Path.Combine(outputDir, "micro-summary.csv");
        File.WriteAllText(csvPath, csv.ToString());

        Console.WriteLine($"Micro smoke suite completed: {results.Count} benchmarks -> {jsonPath}");
        foreach (MicroBenchmarkResult r in results)
        {
            Console.WriteLine($"  {r.Group}/{r.Name,-32} median={r.MedianNsPerOp,9:F2} ns/op  ops/s={r.OpsPerSecond,12:N0}  alloc={r.AllocatedBytesPerOp,7:F2} B/op");
        }

        return 0;
    }

    private static MicroBenchmarkResult Measure(string group, string name, int opsPerRound, Action action, int rounds = 7)
    {
        // Warmup JIT & caches
        int warmupOps = Math.Max(100, Math.Min(10_000, opsPerRound / 5));
        for (int i = 0; i < warmupOps; i++)
        {
            action();
        }

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        double[] nsSamples = new double[rounds];
        double[] allocSamples = new double[rounds];
        double ticksToNs = 1_000_000_000.0 / Stopwatch.Frequency;

        for (int r = 0; r < rounds; r++)
        {
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long t0 = Stopwatch.GetTimestamp();
            for (int i = 0; i < opsPerRound; i++)
            {
                action();
            }

            long t1 = Stopwatch.GetTimestamp();
            long allocAfter = GC.GetAllocatedBytesForCurrentThread();

            double elapsedNs = (t1 - t0) * ticksToNs;
            nsSamples[r] = elapsedNs / opsPerRound;
            allocSamples[r] = Math.Max(0, allocAfter - allocBefore) / (double)opsPerRound;
        }

        Array.Sort(nsSamples);
        Array.Sort(allocSamples);

        double medianNs = nsSamples[rounds / 2];
        double p99Ns = nsSamples[Math.Min(rounds - 1, (int)Math.Ceiling(rounds * 0.99) - 1)];
        double medianAlloc = allocSamples[rounds / 2];
        double opsPerSec = medianNs > 0 ? 1_000_000_000.0 / medianNs : 0;

        return new MicroBenchmarkResult(
            group,
            name,
            rounds,
            opsPerRound,
            Math.Round(medianNs, 2),
            Math.Round(nsSamples[0], 2),
            Math.Round(nsSamples[^1], 2),
            Math.Round(p99Ns, 2),
            Math.Round(opsPerSec, 0),
            Math.Round(medianAlloc, 2));
    }
}
