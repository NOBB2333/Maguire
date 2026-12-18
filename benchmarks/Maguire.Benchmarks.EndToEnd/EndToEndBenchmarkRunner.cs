using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Frontier;
using Maguire.Hosting.Observability;
using Maguire.Persistence.PostgreSql;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Sdk;
using Maguire.Transport.Http;
using Microsoft.Extensions.Logging;
using Npgsql;
using Serilog;
using Serilog.Core;
using Serilog.Events;

namespace Maguire.Benchmarks.EndToEnd;

internal static class EndToEndBenchmarkRunner
{
    private static readonly JsonSerializerOptions PrettyJson = new() { WriteIndented = true };

    public static async Task<int> RunAsync(string suite, string outputDir, CancellationToken ct = default)
    {
        Directory.CreateDirectory(outputDir);
        string normalized = suite.Trim().ToLowerInvariant();
        bool runAll = normalized == "all";

        P01QueueResult? p01 = runAll || normalized == "p01"
            ? await RunP01Async(ct).ConfigureAwait(false)
            : null;
        P07DedupResult? p07 = runAll || normalized == "p07"
            ? RunP07()
            : null;
        P09PgResult? p09 = runAll || normalized == "p09"
            ? await RunP09PgAsync(ct).ConfigureAwait(false)
            : null;
        P10BaselineResult? p10 = runAll || normalized is "p10" or "w18" or "d11"
            ? await RunP10BaselineAsync(ct).ConfigureAwait(false)
            : null;

        var report = new
        {
            suite = "Maguire.Benchmarks.EndToEnd",
            machine = "macos-arm64-loopback",
            osDescription = RuntimeInformation.OSDescription.Trim(),
            architecture = RuntimeInformation.OSArchitecture.ToString(),
            runtime = RuntimeInformation.FrameworkDescription,
            processorCount = Environment.ProcessorCount,
            recordedAtUtc = DateTimeOffset.UtcNow,
            p01,
            p07,
            p09,
            p10,
        };

        string jsonPath = Path.Combine(outputDir, "e2e-summary.json");
        await File.WriteAllTextAsync(jsonPath, JsonSerializer.Serialize(report, PrettyJson), ct).ConfigureAwait(false);

        StringBuilder csv = new();
        csv.AppendLine("Benchmark,Profile,MedianOpsOrResultsPerSec,Min,Max,P50Ms,P95Ms,P99Ms,AllocBytesPerOp,CpuMsPerResult,RssMb,DroppedLogs,DiskBytesPerSec,Notes");

        if (p01 is not null)
        {
            csv.AppendLine(FormatCsv("P01", "SingleOwnerRing_1P1C", p01.Ring1P1CMedianOpsPerSec, p01.Ring1P1CMinOpsPerSec, p01.Ring1P1CMaxOpsPerSec, 0, 0, 0, 0, 0, 0, 0, 0, $"items={p01.ItemsPerRound};rounds={p01.Rounds}"));
            csv.AppendLine(FormatCsv("P01", "BoundedChannel_MPMC_4x4", p01.Mpmc4x4MedianOpsPerSec, p01.Mpmc4x4MinOpsPerSec, p01.Mpmc4x4MaxOpsPerSec, 0, 0, 0, 0, 0, 0, 0, 0, $"items={p01.ItemsPerRound};rounds={p01.Rounds}"));
        }

        if (p07 is not null)
        {
            csv.AppendLine(FormatCsv("P07", "ShardedExactKeyIndex_1M_Lookup", p07.MedianLookupsPerSec, p07.MinLookupsPerSec, p07.MaxLookupsPerSec, 0, 0, 0, p07.AllocBytesPerLookup, 0, 0, 0, 0, $"indexed={p07.IndexedKeys};lookups={p07.LookupsPerRound}"));
        }

        if (p09 is not null)
        {
            foreach (P09BatchMetric b in p09.Batches)
            {
                csv.AppendLine(FormatCsv("P09", $"PG16_Batch_{b.BatchSize}", b.MedianRowsPerSec, b.MinRowsPerSec, b.MaxRowsPerSec, b.P50BatchMs, b.P95BatchMs, b.P99BatchMs, 0, 0, 0, 0, 0, $"status={p09.Status};totalRows={b.TotalRowsCommitted}"));
            }
        }

        if (p10 is not null)
        {
            foreach (P10ProfileMetrics prof in p10.Profiles)
            {
                csv.AppendLine(FormatCsv("P10_W18_D11", prof.Profile, prof.MedianResultsPerSec, prof.MinResultsPerSec, prof.MaxResultsPerSec, prof.P50LatencyMs, prof.P95LatencyMs, prof.P99LatencyMs, prof.AllocBytesPerResult, prof.CpuMsPerResult, prof.RssMb, prof.DroppedLogs, prof.DiskBytesPerSec, $"reps={prof.Repetitions};reqsPerRep={prof.RequestsPerRepetition};concurrency={p10.Concurrency}"));
            }
        }

        string csvPath = Path.Combine(outputDir, "e2e-summary.csv");
        await File.WriteAllTextAsync(csvPath, csv.ToString(), ct).ConfigureAwait(false);

        Console.WriteLine($"EndToEnd benchmark suite complete -> {jsonPath}");
        if (p01 is not null)
        {
            Console.WriteLine($"  P01 Ring 1P/1C median={p01.Ring1P1CMedianOpsPerSec:N0} items/s | MPMC 4x4 median={p01.Mpmc4x4MedianOpsPerSec:N0} items/s");
        }

        if (p07 is not null)
        {
            Console.WriteLine($"  P07 ShardedExactKeyIndex (1M keys) median={p07.MedianLookupsPerSec:N0} lookups/s | alloc={p07.AllocBytesPerLookup:F2} B/op");
        }

        if (p09 is not null)
        {
            foreach (P09BatchMetric b in p09.Batches)
            {
                Console.WriteLine($"  P09 PG16 batch={b.BatchSize}: median={b.MedianRowsPerSec:N0} rows/s (p50={b.P50BatchMs:F2}ms p95={b.P95BatchMs:F2}ms p99={b.P99BatchMs:F2}ms)");
            }
        }

        if (p10 is not null)
        {
            foreach (P10ProfileMetrics prof in p10.Profiles)
            {
                Console.WriteLine($"  P10/W18 {prof.Profile,-34} median={prof.MedianResultsPerSec,8:N1} res/s [{prof.MinResultsPerSec,8:N1}..{prof.MaxResultsPerSec,8:N1}] cpu={prof.CpuMsPerResult:F3}ms alloc={prof.AllocBytesPerResult:N0}B p99={prof.P99LatencyMs:F2}ms drop={prof.DroppedLogs}");
            }
        }

        return 0;
    }

    private static async Task<P01QueueResult> RunP01Async(CancellationToken ct)
    {
        const int rounds = 5;
        const int itemsPerRound = 200_000;
        TaskDescriptor template = new(
            new GlobalTaskId(100),
            new AttemptEpoch(1),
            42,
            1_700_000_000_000L,
            0xABCDEF01u,
            1,
            (ushort)TaskDescriptorFlags.None);

        double[] ringRates = new double[rounds];
        using (SingleOwnerRingReadyQueue ring = new(capacity: 8192))
        {
            // Warmup
            await RunSinglePairRingRoundAsync(ring, template, 20_000, ct).ConfigureAwait(false);
            for (int r = 0; r < rounds; r++)
            {
                ringRates[r] = await RunSinglePairRingRoundAsync(ring, template, itemsPerRound, ct).ConfigureAwait(false);
            }
        }

        double[] mpmcRates = new double[rounds];
        BoundedChannelReadyQueue channel = new(capacity: 8192, singleReader: false, singleWriter: false);
        await RunMpmcRoundAsync(channel, template, 20_000, writers: 4, readers: 4, ct).ConfigureAwait(false);
        for (int r = 0; r < rounds; r++)
        {
            mpmcRates[r] = await RunMpmcRoundAsync(channel, template, itemsPerRound, writers: 4, readers: 4, ct).ConfigureAwait(false);
        }

        Array.Sort(ringRates);
        Array.Sort(mpmcRates);

        return new P01QueueResult(
            rounds,
            itemsPerRound,
            Math.Round(ringRates[rounds / 2], 0),
            Math.Round(ringRates[0], 0),
            Math.Round(ringRates[^1], 0),
            Math.Round(mpmcRates[rounds / 2], 0),
            Math.Round(mpmcRates[0], 0),
            Math.Round(mpmcRates[^1], 0));
    }

    private static async Task<double> RunSinglePairRingRoundAsync(
        SingleOwnerRingReadyQueue ring,
        TaskDescriptor template,
        int count,
        CancellationToken ct)
    {
        long t0 = Stopwatch.GetTimestamp();
        Task producer = Task.Run(() =>
        {
            for (int i = 0; i < count; i++)
            {
                while (!ring.TryEnqueue(in template))
                {
                    ct.ThrowIfCancellationRequested();
                    Thread.SpinWait(4);
                }
            }
        }, ct);

        Task consumer = Task.Run(() =>
        {
            int consumed = 0;
            while (consumed < count)
            {
                if (ring.TryDequeue(out _))
                {
                    consumed++;
                }
                else
                {
                    ct.ThrowIfCancellationRequested();
                    Thread.SpinWait(4);
                }
            }
        }, ct);

        await Task.WhenAll(producer, consumer).ConfigureAwait(false);
        double elapsedSec = Stopwatch.GetElapsedTime(t0).TotalSeconds;
        return count / elapsedSec;
    }

    private static async Task<double> RunMpmcRoundAsync(
        BoundedChannelReadyQueue queue,
        TaskDescriptor template,
        int count,
        int writers,
        int readers,
        CancellationToken ct)
    {
        int remainingProduce = count;
        int remainingConsume = count;

        long t0 = Stopwatch.GetTimestamp();
        Task[] tasks = new Task[writers + readers];
        for (int w = 0; w < writers; w++)
        {
            tasks[w] = Task.Run(async () =>
            {
                while (Interlocked.Decrement(ref remainingProduce) >= 0)
                {
                    await queue.EnqueueAsync(template, ct).ConfigureAwait(false);
                }
            }, ct);
        }

        for (int r = 0; r < readers; r++)
        {
            tasks[writers + r] = Task.Run(() =>
            {
                while (true)
                {
                    if (Volatile.Read(ref remainingConsume) <= 0)
                    {
                        break;
                    }

                    if (queue.TryDequeue(out _))
                    {
                        Interlocked.Decrement(ref remainingConsume);
                    }
                    else
                    {
                        ct.ThrowIfCancellationRequested();
                        Thread.SpinWait(8);
                    }
                }
            }, ct);
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
        double elapsedSec = Stopwatch.GetElapsedTime(t0).TotalSeconds;
        return count / elapsedSec;
    }

    private static P07DedupResult RunP07()
    {
        const int keyCount = 1_000_000;
        const int lookupsPerRound = 500_000;
        const int rounds = 5;

        ShardedExactKeyIndex index = new(shardCount: 64);
        DedupScope scope = new(new TenantId("p07"), DedupScopeKind.Run, "1", "src", "auth", "Operation");
        DedupKey[] sampleProbeKeys = new DedupKey[4096];

        for (int i = 0; i < keyCount; i++)
        {
            DedupKey key = DedupKeyFactory.CreateFromCanonicalBytes(
                scope,
                Encoding.UTF8.GetBytes($"https://catalog.example.test/p/{i}"));
            index.TryPut(in key, new GlobalTaskId(i + 1));
            if (i < sampleProbeKeys.Length)
            {
                sampleProbeKeys[i] = key;
            }
        }

        // Warmup
        int hits = 0;
        for (int i = 0; i < 50_000; i++)
        {
            if (index.TryGet(in sampleProbeKeys[i & 4095], out _))
            {
                hits++;
            }
        }

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        double[] rates = new double[rounds];
        double[] allocs = new double[rounds];
        for (int r = 0; r < rounds; r++)
        {
            long alloc0 = GC.GetAllocatedBytesForCurrentThread();
            long t0 = Stopwatch.GetTimestamp();
            for (int i = 0; i < lookupsPerRound; i++)
            {
                if (index.TryGet(in sampleProbeKeys[i & 4095], out _))
                {
                    hits++;
                }
            }

            double elapsedSec = Stopwatch.GetElapsedTime(t0).TotalSeconds;
            long alloc1 = GC.GetAllocatedBytesForCurrentThread();

            rates[r] = lookupsPerRound / elapsedSec;
            allocs[r] = Math.Max(0, alloc1 - alloc0) / (double)lookupsPerRound;
        }

        Array.Sort(rates);
        Array.Sort(allocs);
        GC.KeepAlive(hits);

        return new P07DedupResult(
            keyCount,
            lookupsPerRound,
            rounds,
            Math.Round(rates[rounds / 2], 0),
            Math.Round(rates[0], 0),
            Math.Round(rates[^1], 0),
            Math.Round(allocs[rounds / 2], 4));
    }

    private static async Task<P09PgResult> RunP09PgAsync(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_e2ebench_{Guid.NewGuid():N}";

        try
        {
            await using (NpgsqlConnection admin = new(baseConn))
            {
                await admin.OpenAsync(ct).ConfigureAwait(false);
                await using NpgsqlCommand cmd = new($"CREATE DATABASE \"{dbName}\";", admin);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            NpgsqlConnectionStringBuilder csb = new(baseConn) { Database = dbName };
            string connStr = csb.ConnectionString;
            await PostgresDatabaseMigrator.MigrateAsync(connStr, ct).ConfigureAwait(false);

            await using PostgresFrontierStore store = new(
                connStr,
                new PostgresFrontierStoreOptions { PartitionCount = 1 });
            SpiderVersionId version = new("bench.pg", "1.0.0", new string('a', 64));
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(new TenantId("bench"), new SolutionId("bench"), new SpiderId("pg-bench"), version, IsInputSealed: false, InitialState: RunState.Running),
                ct).ConfigureAwait(false);

            int[] batchSizes = [64, 256];
            List<P09BatchMetric> metrics = [];
            WorkerIdentity worker = new(new WorkerId("pg-bench-w1"), 1);

            foreach (int batchSize in batchSizes)
            {
                int batchCount = 12;
                int totalTasks = batchSize * batchCount;
                TaskSubmissionItem[] items = new TaskSubmissionItem[totalTasks];
                for (int i = 0; i < totalTasks; i++)
                {
                    TaskSpec spec = new(
                        TaskKind.Operation,
                        run.SpiderId,
                        run.SpiderVersion,
                        "bench.op",
                        "v1",
                        Encoding.UTF8.GetBytes($"{{\"i\":{i}}}"),
                        null,
                        null,
                        $"BK-{batchSize}-{i}",
                        run.TenantId,
                        run.SolutionId,
                        "pg-bench-src",
                        "pg-bench-scope");
                    items[i] = new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec));
                }

                await store.SubmitAsync(run.RunId, items, ct).ConfigureAwait(false);

                List<double> batchRates = [];
                List<double> batchLatenciesMs = [];
                int committedTotal = 0;

                for (int b = 0; b < batchCount; b++)
                {
                    long t0 = Stopwatch.GetTimestamp();
                    IReadOnlyList<LeasedTask> claimed = await store.ClaimAsync(
                        new TaskClaimRequest(new PartitionId(0), worker, batchSize, RunId: run.RunId),
                        TimeSpan.FromSeconds(30),
                        ct).ConfigureAwait(false);

                    if (claimed.Count == 0)
                    {
                        break;
                    }

                    CommitBatchItem[] commits = new CommitBatchItem[claimed.Count];
                    for (int i = 0; i < claimed.Count; i++)
                    {
                        LeasedTask lt = claimed[i];
                        TaskEffectsBuilder eb = new();
                        eb.AddResult(new ResultEffect("bench.v1", Encoding.UTF8.GetBytes($"{{\"ok\":true,\"id\":{lt.TaskId.Value}}}"), lt.Spec.BusinessKey));
                        TaskEffects effects = eb.Build();
                        commits[i] = new CommitBatchItem(
                            lt.TaskId,
                            lt.AttemptEpoch,
                            run.Generation,
                            new AttemptOutcome(AttemptOutcomeKind.Succeeded, effects, CompletedAtUtc: DateTimeOffset.UtcNow));
                    }

                    await store.CommitBatchAsync(commits, ct).ConfigureAwait(false);
                    double elapsedMs = Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
                    committedTotal += claimed.Count;
                    batchLatenciesMs.Add(elapsedMs);
                    batchRates.Add(claimed.Count / (elapsedMs / 1000.0));
                }

                batchRates.Sort();
                batchLatenciesMs.Sort();
                metrics.Add(new P09BatchMetric(
                    batchSize,
                    committedTotal,
                    Math.Round(Percentile(batchRates, 0.50), 0),
                    Math.Round(batchRates[0], 0),
                    Math.Round(batchRates[^1], 0),
                    Math.Round(Percentile(batchLatenciesMs, 0.50), 2),
                    Math.Round(Percentile(batchLatenciesMs, 0.95), 2),
                    Math.Round(Percentile(batchLatenciesMs, 0.99), 2)));
            }

            return new P09PgResult("Executed", metrics);
        }
        catch (Exception ex)
        {
            return new P09PgResult($"NOT_RUN ({ex.GetType().Name}: {ex.Message})", []);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            try
            {
                await using NpgsqlConnection admin = new(baseConn);
                await admin.OpenAsync(CancellationToken.None);
                await using NpgsqlCommand drop = new($"DROP DATABASE IF EXISTS \"{dbName}\" WITH (FORCE);", admin);
                await drop.ExecuteNonQueryAsync(CancellationToken.None);
            }
            catch
            {
            }
        }
    }

    private static async Task<P10BaselineResult> RunP10BaselineAsync(CancellationToken ct)
    {
        const int repetitions = 5;
        const int requestsPerRepetition = 800;
        const int concurrency = 16;

        await using SyntheticWorkloadServer workload = await SyntheticWorkloadServer.StartAsync(ct: ct).ConfigureAwait(false);
        workload.Stats.ConfigureConditionalProduct("SKU-1", 101.25m, "v1");
        Uri targetUri = new($"{workload.BaseUri}api/conditional-product/SKU-1");
        string logPath = Path.Combine(Path.GetTempPath(), $"maguire_e2e_log_{Guid.NewGuid():N}.log");

        try
        {
            List<P10ProfileMetrics> profiles =
            [
                await MeasureNativeHttpClientAsync(targetUri, repetitions, requestsPerRepetition, concurrency, ct).ConfigureAwait(false),
                await MeasureMaguireRequestExecutorAsync("Maguire_ObserverOff", targetUri, workload.Authority, enableObserver: false, enableSerilogFileSink: false, logPath, repetitions, requestsPerRepetition, concurrency, ct).ConfigureAwait(false),
                await MeasureMaguireRequestExecutorAsync("Maguire_ObserverOn", targetUri, workload.Authority, enableObserver: true, enableSerilogFileSink: false, logPath, repetitions, requestsPerRepetition, concurrency, ct).ConfigureAwait(false),
                await MeasureMaguireRequestExecutorAsync("Maguire_ObserverPlusSerilogFile", targetUri, workload.Authority, enableObserver: true, enableSerilogFileSink: true, logPath, repetitions, requestsPerRepetition, concurrency, ct).ConfigureAwait(false),
            ];

            return new P10BaselineResult(repetitions, requestsPerRepetition, concurrency, profiles);
        }
        finally
        {
            if (File.Exists(logPath))
            {
                try
                {
                    File.Delete(logPath);
                }
                catch
                {
                }
            }
        }
    }

    private static async Task<P10ProfileMetrics> MeasureNativeHttpClientAsync(
        Uri targetUri,
        int repetitions,
        int requestsPerRep,
        int concurrency,
        CancellationToken ct)
    {
        using SocketsHttpHandler handler = new()
        {
            MaxConnectionsPerServer = concurrency * 2,
            AllowAutoRedirect = false,
            UseCookies = false,
        };
        using HttpClient client = new(handler);

        // Warmup
        await ExecuteConcurrentAsync(64, concurrency, async _idx =>
        {
            using HttpResponseMessage r = await client.GetAsync(targetUri, ct).ConfigureAwait(false);
            byte[] body = await r.Content.ReadAsByteArrayAsync(ct).ConfigureAwait(false);
            GC.KeepAlive(body);
        }).ConfigureAwait(false);

        return await RunProfileRepetitionsAsync(
            "Native_HttpClient",
            repetitions,
            requestsPerRep,
            concurrency,
            async () =>
            {
                using HttpResponseMessage r = await client.GetAsync(targetUri, ct).ConfigureAwait(false);
                byte[] body = await r.Content.ReadAsByteArrayAsync(ct).ConfigureAwait(false);
                using JsonDocument doc = JsonDocument.Parse(body);
                _ = doc.RootElement.GetProperty("price").GetDecimal();
            },
            droppedLogsSelector: null,
            logFilePath: null).ConfigureAwait(false);
    }

    private static async Task<P10ProfileMetrics> MeasureMaguireRequestExecutorAsync(
        string profileName,
        Uri targetUri,
        string authority,
        bool enableObserver,
        bool enableSerilogFileSink,
        string logFilePath,
        int repetitions,
        int requestsPerRep,
        int concurrency,
        CancellationToken ct)
    {
        using LocalResourceGovernor governor = new();
        InMemorySessionManager sessions = new();
        EndpointSecurityPolicy secPolicy = new()
        {
            AllowedLoopbackAuthorities = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { authority },
        };
        using HttpTransport transport = new(
            new HttpTransportOptions { MaxConnectionsPerServer = concurrency * 2 },
            new EndpointSecurityValidator(secPolicy));

        BoundedByteBudgetSink? boundedSink = null;
        Logger? serilogLogger = null;
        ILoggerFactory? loggerFactory = null;
        MeterListener? meterListener = null;

        IExecutionObserver observer = NoopObserver.Instance;
        if (enableObserver)
        {
            RuntimeTelemetry telemetry = new();
            meterListener = new MeterListener();
            meterListener.InstrumentPublished = (inst, l) =>
            {
                if (inst.Meter.Name == RuntimeTelemetry.InstrumentationName)
                {
                    l.EnableMeasurementEvents(inst);
                }
            };
            meterListener.Start();

            Microsoft.Extensions.Logging.ILogger<FaultIsolatedExecutionObserver>? obsLogger = null;
            if (enableSerilogFileSink)
            {
                FileLineSink fileSink = new(logFilePath);
                boundedSink = new BoundedByteBudgetSink(fileSink, new BoundedSerilogOptions
                {
                    QueueCapacity = 8192,
                    MaxEventBytes = 4096,
                    MaxBufferedBytes = 8 * 1024 * 1024,
                    FlushTimeoutMs = 1500,
                });
                serilogLogger = new LoggerConfiguration()
                    .MinimumLevel.Debug()
                    .WriteTo.Sink(boundedSink)
                    .CreateLogger();
                loggerFactory = LoggerFactory.Create(b => b.AddSerilog(serilogLogger, dispose: false));
                obsLogger = loggerFactory.CreateLogger<FaultIsolatedExecutionObserver>();
            }

            observer = new FaultIsolatedExecutionObserver(null, telemetry, obsLogger);
        }

        try
        {
            RequestExecutor executor = new(governor, sessions, transport, observer);
            SpiderVersionId version = new("bench.e2e", "1.0.0", new string('b', 64));
            WorkerIdentity worker = new(new WorkerId("e2e-w1"), 1);
            ISessionHandle session = await sessions.GetOrCreateAsync(
                new TenantId("bench"),
                "bench-auth",
                "bench-sess",
                ct: ct).ConfigureAwait(false);
            RequestTarget target = RequestTarget.ForSource("bench-src", targetUri.AbsoluteUri, authorizationScope: "bench-auth");

            long seq = 0;
            // Warmup
            await ExecuteConcurrentAsync(64, concurrency, async _idx =>
            {
                long id = Interlocked.Increment(ref seq);
                RequestExecutionContext ctx = new(
                    new TenantId("bench"),
                    new SolutionId("bench"),
                    new SpiderId("e2e"),
                    version,
                    new RunId(1),
                    new GlobalTaskId(id),
                    new AttemptEpoch(1),
                    worker,
                    session,
                    ct);
                RequestSpec req = new("GET", targetUri, target, dedupPolicy: new DedupPolicy(DedupScopeKind.Run, false));
                using TransportResponse resp = await executor.ExecuteAsync(ctx, req, ct).ConfigureAwait(false);
                await using SpiderResponse sr = new(resp);
                JsonElement doc = await sr.ReadJsonAsync<JsonElement>(ct).ConfigureAwait(false);
                GC.KeepAlive(doc.GetProperty("price").GetDecimal());
            }).ConfigureAwait(false);

            return await RunProfileRepetitionsAsync(
                profileName,
                repetitions,
                requestsPerRep,
                concurrency,
                async () =>
                {
                    long id = Interlocked.Increment(ref seq);
                    RequestExecutionContext ctx = new(
                        new TenantId("bench"),
                        new SolutionId("bench"),
                        new SpiderId("e2e"),
                        version,
                        new RunId(1),
                        new GlobalTaskId(id),
                        new AttemptEpoch(1),
                        worker,
                        session,
                        ct);
                    RequestSpec req = new("GET", targetUri, target, dedupPolicy: new DedupPolicy(DedupScopeKind.Run, false));
                    using TransportResponse resp = await executor.ExecuteAsync(ctx, req, ct).ConfigureAwait(false);
                    await using SpiderResponse sr = new(resp);
                    JsonElement doc = await sr.ReadJsonAsync<JsonElement>(ct).ConfigureAwait(false);
                    _ = doc.GetProperty("price").GetDecimal();
                },
                droppedLogsSelector: boundedSink is null ? null : () => boundedSink.DroppedEventsCount,
                logFilePath: enableSerilogFileSink ? logFilePath : null).ConfigureAwait(false);
        }
        finally
        {
            meterListener?.Dispose();
            loggerFactory?.Dispose();
            serilogLogger?.Dispose();
            boundedSink?.Dispose();
        }
    }

    private static async Task<P10ProfileMetrics> RunProfileRepetitionsAsync(
        string profileName,
        int repetitions,
        int requestsPerRep,
        int concurrency,
        Func<Task> op,
        Func<long>? droppedLogsSelector,
        string? logFilePath)
    {
        List<double> rpsSamples = new(repetitions);
        List<double> cpuPerResSamples = new(repetitions);
        List<double> allocPerResSamples = new(repetitions);
        List<double> p50Samples = new(repetitions);
        List<double> p95Samples = new(repetitions);
        List<double> p99Samples = new(repetitions);
        List<double> diskBpsSamples = new(repetitions);
        long droppedStart = droppedLogsSelector?.Invoke() ?? 0;

        for (int r = 0; r < repetitions; r++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            double[] latenciesMs = new double[requestsPerRep];
            long alloc0 = GC.GetTotalAllocatedBytes(precise: true);
            TimeSpan cpu0 = Process.GetCurrentProcess().TotalProcessorTime;
            long disk0 = !string.IsNullOrWhiteSpace(logFilePath) && File.Exists(logFilePath) ? new FileInfo(logFilePath).Length : 0;
            long t0 = Stopwatch.GetTimestamp();

            await ExecuteConcurrentAsync(requestsPerRep, concurrency, async idx =>
            {
                long req0 = Stopwatch.GetTimestamp();
                await op().ConfigureAwait(false);
                latenciesMs[idx] = Stopwatch.GetElapsedTime(req0).TotalMilliseconds;
            }).ConfigureAwait(false);

            double elapsedSec = Stopwatch.GetElapsedTime(t0).TotalSeconds;
            TimeSpan cpu1 = Process.GetCurrentProcess().TotalProcessorTime;
            long alloc1 = GC.GetTotalAllocatedBytes(precise: true);
            long disk1 = !string.IsNullOrWhiteSpace(logFilePath) && File.Exists(logFilePath) ? new FileInfo(logFilePath).Length : 0;

            Array.Sort(latenciesMs);
            rpsSamples.Add(requestsPerRep / elapsedSec);
            cpuPerResSamples.Add(Math.Max(0, (cpu1 - cpu0).TotalMilliseconds) / requestsPerRep);
            allocPerResSamples.Add(Math.Max(0, alloc1 - alloc0) / (double)requestsPerRep);
            p50Samples.Add(Percentile(latenciesMs, 0.50));
            p95Samples.Add(Percentile(latenciesMs, 0.95));
            p99Samples.Add(Percentile(latenciesMs, 0.99));
            diskBpsSamples.Add(Math.Max(0, disk1 - disk0) / elapsedSec);
        }

        long droppedTotal = (droppedLogsSelector?.Invoke() ?? 0) - droppedStart;
        double rssMb = Process.GetCurrentProcess().WorkingSet64 / (1024.0 * 1024.0);

        rpsSamples.Sort();
        cpuPerResSamples.Sort();
        allocPerResSamples.Sort();
        p50Samples.Sort();
        p95Samples.Sort();
        p99Samples.Sort();
        diskBpsSamples.Sort();

        return new P10ProfileMetrics(
            profileName,
            repetitions,
            requestsPerRep,
            Math.Round(Percentile(rpsSamples, 0.50), 1),
            Math.Round(rpsSamples[0], 1),
            Math.Round(rpsSamples[^1], 1),
            Math.Round(Percentile(cpuPerResSamples, 0.50), 4),
            Math.Round(Percentile(allocPerResSamples, 0.50), 1),
            Math.Round(rssMb, 2),
            Math.Round(Percentile(p50Samples, 0.50), 3),
            Math.Round(Percentile(p95Samples, 0.50), 3),
            Math.Round(Percentile(p99Samples, 0.50), 3),
            droppedTotal,
            Math.Round(Percentile(diskBpsSamples, 0.50), 0));
    }

    private static async Task ExecuteConcurrentAsync(int totalCount, int concurrency, Func<int, Task> work)
    {
        int nextIndex = -1;
        Task[] workers = new Task[concurrency];
        for (int w = 0; w < concurrency; w++)
        {
            workers[w] = Task.Run(async () =>
            {
                while (true)
                {
                    int idx = Interlocked.Increment(ref nextIndex);
                    if (idx >= totalCount)
                    {
                        break;
                    }

                    await work(idx).ConfigureAwait(false);
                }
            });
        }

        await Task.WhenAll(workers).ConfigureAwait(false);
    }

    private static double Percentile(IReadOnlyList<double> sorted, double quantile)
    {
        if (sorted.Count == 0)
        {
            return 0;
        }

        int idx = Math.Clamp((int)Math.Ceiling(sorted.Count * quantile) - 1, 0, sorted.Count - 1);
        return sorted[idx];
    }

    private static string FormatCsv(
        string bench,
        string profile,
        double median,
        double min,
        double max,
        double p50,
        double p95,
        double p99,
        double allocB,
        double cpuMs,
        double rssMb,
        long dropped,
        double diskBps,
        string notes) =>
        string.Format(
            CultureInfo.InvariantCulture,
            "{0},{1},{2:F2},{3:F2},{4:F2},{5:F3},{6:F3},{7:F3},{8:F1},{9:F4},{10:F2},{11},{12:F0},\"{13}\"",
            bench, profile, median, min, max, p50, p95, p99, allocB, cpuMs, rssMb, dropped, diskBps, notes);

    private sealed class NoopObserver : IExecutionObserver
    {
        public static readonly NoopObserver Instance = new();
        public void OnStarted(in ExecutionInfo info) { }
        public void OnCompleted(in ExecutionOutcome outcome) { }
    }

    private sealed class FileLineSink : ILogEventSink, IDisposable
    {
        private readonly StreamWriter _writer;
        private readonly Lock _gate = new();

        public FileLineSink(string path)
        {
            FileStream fs = new(path, FileMode.Create, FileAccess.Write, FileShare.Read, 65536);
            _writer = new StreamWriter(fs, Encoding.UTF8, 65536) { AutoFlush = false };
        }

        public void Emit(LogEvent logEvent)
        {
            using (_gate.EnterScope())
            {
                _writer.Write(logEvent.Timestamp.ToString("O", CultureInfo.InvariantCulture));
                _writer.Write(' ');
                _writer.Write(logEvent.Level.ToString());
                _writer.Write(' ');
                _writer.WriteLine(logEvent.RenderMessage());
            }
        }

        public void Dispose()
        {
            using (_gate.EnterScope())
            {
                _writer.Flush();
                _writer.Dispose();
            }
        }
    }

    internal sealed record P01QueueResult(
        int Rounds,
        int ItemsPerRound,
        double Ring1P1CMedianOpsPerSec,
        double Ring1P1CMinOpsPerSec,
        double Ring1P1CMaxOpsPerSec,
        double Mpmc4x4MedianOpsPerSec,
        double Mpmc4x4MinOpsPerSec,
        double Mpmc4x4MaxOpsPerSec);

    internal sealed record P07DedupResult(
        int IndexedKeys,
        int LookupsPerRound,
        int Rounds,
        double MedianLookupsPerSec,
        double MinLookupsPerSec,
        double MaxLookupsPerSec,
        double AllocBytesPerLookup);

    internal sealed record P09BatchMetric(
        int BatchSize,
        int TotalRowsCommitted,
        double MedianRowsPerSec,
        double MinRowsPerSec,
        double MaxRowsPerSec,
        double P50BatchMs,
        double P95BatchMs,
        double P99BatchMs);

    internal sealed record P09PgResult(
        string Status,
        IReadOnlyList<P09BatchMetric> Batches);

    internal sealed record P10ProfileMetrics(
        string Profile,
        int Repetitions,
        int RequestsPerRepetition,
        double MedianResultsPerSec,
        double MinResultsPerSec,
        double MaxResultsPerSec,
        double CpuMsPerResult,
        double AllocBytesPerResult,
        double RssMb,
        double P50LatencyMs,
        double P95LatencyMs,
        double P99LatencyMs,
        long DroppedLogs,
        double DiskBytesPerSec);

    internal sealed record P10BaselineResult(
        int Repetitions,
        int RequestsPerRepetition,
        int Concurrency,
        IReadOnlyList<P10ProfileMetrics> Profiles);
}
