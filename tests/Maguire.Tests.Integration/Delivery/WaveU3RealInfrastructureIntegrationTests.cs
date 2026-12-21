using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Xml.Linq;
using Amazon.Runtime;
using Confluent.Kafka;
using DotNet.Testcontainers.Builders;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Coordination.Redis;
using Maguire.Delivery;
using Maguire.Messaging.Kafka;
using Maguire.Messaging.RabbitMq;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Storage.S3;
using Maguire.Tests.Integration.Persistence;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using RabbitMQ.Client;
using StackExchange.Redis;
using Testcontainers.Kafka;
using Testcontainers.RabbitMq;
using Testcontainers.Redis;
using Xunit;
using AspNetServer = Microsoft.AspNetCore.Hosting.Server.IServer;
using EventId = Maguire.Abstractions.Identifiers.EventId;
using KafkaHeaders = Confluent.Kafka.Headers;
using RedisServer = StackExchange.Redis.IServer;

namespace Maguire.Tests.Integration.Delivery;

/// <summary>
/// Ephemeral Docker test fixture spinning up real <c>redis:7.4-alpine</c>, <c>rabbitmq:4.0-alpine</c>, and
/// <c>apache/kafka:3.9.0</c> containers labeled <c>maguire.test=true</c> (via Testcontainers with WSL2/Windows
/// docker CLI fallback matching <see cref="TestPostgresServer"/>) and tearing them down deterministically.
/// </summary>
public sealed class WaveU3DockerInfraFixture : IAsyncLifetime
{
    private const string RedisImage = "redis:7.4-alpine";
    private const string RabbitMqImage = "rabbitmq:4.0-alpine";
    private const string KafkaImage = "apache/kafka:3.9.0";

    private RedisContainer? _redisContainer;
    private RabbitMqContainer? _rabbitContainer;
    private KafkaContainer? _kafkaContainer;
    private string? _redisCliId;
    private string? _rabbitCliId;
    private string? _kafkaCliId;
    private int _disposed;

    public string RedisConnectionString { get; private set; } = string.Empty;
    public int RedisPort { get; private set; }
    public string RabbitHost { get; private set; } = "127.0.0.1";
    public int RabbitPort { get; private set; }
    public string RabbitUser { get; private set; } = "guest";
    public string RabbitPassword { get; private set; } = "guest";
    public string KafkaBootstrapServers { get; private set; } = string.Empty;

    public async ValueTask InitializeAsync()
    {
        AppDomain.CurrentDomain.ProcessExit += OnProcessExitCleanup;
        try
        {
            await Task.WhenAll(
                StartRedisAsync(),
                StartRabbitMqAsync(),
                StartKafkaAsync()).ConfigureAwait(false);
        }
        catch
        {
            await DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        AppDomain.CurrentDomain.ProcessExit -= OnProcessExitCleanup;
        await DisposeContainerBestEffortAsync(_redisContainer).ConfigureAwait(false);
        await DisposeContainerBestEffortAsync(_rabbitContainer).ConfigureAwait(false);
        await DisposeContainerBestEffortAsync(_kafkaContainer).ConfigureAwait(false);
        await RemoveCliContainerBestEffortAsync(_redisCliId).ConfigureAwait(false);
        await RemoveCliContainerBestEffortAsync(_rabbitCliId).ConfigureAwait(false);
        await RemoveCliContainerBestEffortAsync(_kafkaCliId).ConfigureAwait(false);
        _redisContainer = null;
        _rabbitContainer = null;
        _kafkaContainer = null;
        _redisCliId = null;
        _rabbitCliId = null;
        _kafkaCliId = null;
    }

    private void OnProcessExitCleanup(object? sender, EventArgs e)
    {
        try
        {
            DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
        catch
        {
        }
    }

    private async Task StartRedisAsync()
    {
        string? envRedis = Environment.GetEnvironmentVariable("MAGUIRE_TEST_REDIS");
        if (!string.IsNullOrWhiteSpace(envRedis))
        {
            string trimmed = envRedis.Trim();
            string conn = trimmed;
            if (!conn.Contains("allowAdmin=", StringComparison.OrdinalIgnoreCase))
            {
                conn += ",allowAdmin=true";
            }

            if (!conn.Contains("abortConnect=", StringComparison.OrdinalIgnoreCase))
            {
                conn += ",abortConnect=false";
            }

            RedisConnectionString = conn;
            string endpoint = trimmed.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)[0];
            int colon = endpoint.LastIndexOf(':');
            if (colon >= 0 && int.TryParse(endpoint[(colon + 1)..], NumberStyles.Integer, CultureInfo.InvariantCulture, out int envPort))
            {
                RedisPort = envPort;
            }
            else
            {
                RedisPort = 6379;
            }

            await WaitRedisReadyAsync(RedisConnectionString).ConfigureAwait(false);
            return;
        }

        try
        {
            RedisContainer container = new RedisBuilder(RedisImage)
                .WithLabel("maguire.test", "true")
                .Build();
            _redisContainer = container;
            await container.StartAsync().ConfigureAwait(false);
            RedisPort = container.GetMappedPublicPort(6379);
            RedisConnectionString = $"127.0.0.1:{RedisPort},allowAdmin=true,abortConnect=false";
            await WaitRedisReadyAsync(RedisConnectionString).ConfigureAwait(false);
            return;
        }
        catch (DockerUnavailableException)
        {
            await DisposeContainerBestEffortAsync(_redisContainer).ConfigureAwait(false);
            _redisContainer = null;
        }

        int port = AllocateFreePort();
        _redisCliId = (await RunDockerCliAsync([
            "run", "-d", "--rm",
            "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{port}:6379"),
            "--label", "maguire.test=true",
            RedisImage,
        ]).ConfigureAwait(false)).Trim();
        RedisPort = port;
        RedisConnectionString = $"127.0.0.1:{port},allowAdmin=true,abortConnect=false";
        await WaitRedisReadyAsync(RedisConnectionString).ConfigureAwait(false);
    }

    private async Task StartRabbitMqAsync()
    {
        string? envHost = Environment.GetEnvironmentVariable("MAGUIRE_TEST_RABBITMQ_HOST");
        if (!string.IsNullOrWhiteSpace(envHost))
        {
            RabbitHost = envHost.Trim();
            string? envPortRaw = Environment.GetEnvironmentVariable("MAGUIRE_TEST_RABBITMQ_PORT");
            RabbitPort = !string.IsNullOrWhiteSpace(envPortRaw)
                && int.TryParse(envPortRaw.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out int parsedPort)
                && parsedPort > 0
                ? parsedPort
                : 5672;
            string? envUser = Environment.GetEnvironmentVariable("MAGUIRE_TEST_RABBITMQ_USER");
            if (!string.IsNullOrWhiteSpace(envUser))
            {
                RabbitUser = envUser.Trim();
            }

            string? envPass = Environment.GetEnvironmentVariable("MAGUIRE_TEST_RABBITMQ_PASSWORD");
            if (!string.IsNullOrWhiteSpace(envPass))
            {
                RabbitPassword = envPass.Trim();
            }

            await WaitRabbitReadyAsync(RabbitHost, RabbitPort, RabbitUser, RabbitPassword).ConfigureAwait(false);
            return;
        }

        try
        {
            RabbitMqContainer container = new RabbitMqBuilder(RabbitMqImage)
                .WithUsername("guest")
                .WithPassword("guest")
                .WithLabel("maguire.test", "true")
                .Build();
            _rabbitContainer = container;
            await container.StartAsync().ConfigureAwait(false);
            RabbitHost = "127.0.0.1";
            RabbitPort = container.GetMappedPublicPort(5672);
            await WaitRabbitReadyAsync(RabbitHost, RabbitPort, RabbitUser, RabbitPassword).ConfigureAwait(false);
            return;
        }
        catch (DockerUnavailableException)
        {
            await DisposeContainerBestEffortAsync(_rabbitContainer).ConfigureAwait(false);
            _rabbitContainer = null;
        }

        int port = AllocateFreePort();
        _rabbitCliId = (await RunDockerCliAsync([
            "run", "-d", "--rm",
            "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{port}:5672"),
            "--label", "maguire.test=true",
            RabbitMqImage,
        ]).ConfigureAwait(false)).Trim();
        RabbitHost = "127.0.0.1";
        RabbitPort = port;
        await WaitRabbitReadyAsync(RabbitHost, RabbitPort, RabbitUser, RabbitPassword).ConfigureAwait(false);
    }

    private async Task StartKafkaAsync()
    {
        string? envBrokers = Environment.GetEnvironmentVariable("MAGUIRE_TEST_KAFKA_BROKERS");
        if (!string.IsNullOrWhiteSpace(envBrokers))
        {
            KafkaBootstrapServers = envBrokers.Trim();
            await WaitKafkaReadyAsync(KafkaBootstrapServers).ConfigureAwait(false);
            return;
        }

        try
        {
            KafkaContainer container = new KafkaBuilder(KafkaImage)
                .WithLabel("maguire.test", "true")
                .Build();
            _kafkaContainer = container;
            await container.StartAsync().ConfigureAwait(false);
            KafkaBootstrapServers = container.GetBootstrapAddress();
            await WaitKafkaReadyAsync(KafkaBootstrapServers).ConfigureAwait(false);
            return;
        }
        catch (DockerUnavailableException)
        {
            await DisposeContainerBestEffortAsync(_kafkaContainer).ConfigureAwait(false);
            _kafkaContainer = null;
        }

        int port = AllocateFreePort();
        _kafkaCliId = (await RunDockerCliAsync([
            "run", "-d", "--rm",
            "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{port}:{port}"),
            "-e", "KAFKA_NODE_ID=1",
            "-e", "KAFKA_PROCESS_ROLES=broker,controller",
            "-e", string.Create(CultureInfo.InvariantCulture, $"KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:{port},CONTROLLER://127.0.0.1:9093"),
            "-e", string.Create(CultureInfo.InvariantCulture, $"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:{port}"),
            "-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
            "-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093",
            "-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            "-e", "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
            "-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
            "--label", "maguire.test=true",
            KafkaImage,
        ]).ConfigureAwait(false)).Trim();
        KafkaBootstrapServers = $"127.0.0.1:{port}";
        await WaitKafkaReadyAsync(KafkaBootstrapServers).ConfigureAwait(false);
    }

    private static async Task WaitRedisReadyAsync(string connStr)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(60);
        Exception? lastErr = null;
        while (DateTimeOffset.UtcNow < deadline)
        {
            try
            {
                await using ConnectionMultiplexer mux = await ConnectionMultiplexer.ConnectAsync(connStr).ConfigureAwait(false);
                if (await mux.GetDatabase().PingAsync().ConfigureAwait(false) >= TimeSpan.Zero)
                {
                    return;
                }
            }
            catch (Exception ex)
            {
                lastErr = ex;
                await Task.Delay(250).ConfigureAwait(false);
            }
        }

        throw new TimeoutException($"Redis container at '{connStr}' did not become ready.", lastErr);
    }

    private static async Task WaitRabbitReadyAsync(string host, int port, string user, string password)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(90);
        Exception? lastErr = null;
        while (DateTimeOffset.UtcNow < deadline)
        {
            try
            {
                ConnectionFactory factory = new()
                {
                    HostName = host,
                    Port = port,
                    UserName = user,
                    Password = password,
                    RequestedConnectionTimeout = TimeSpan.FromSeconds(2),
                };
                await using IConnection conn = await factory.CreateConnectionAsync().ConfigureAwait(false);
                if (conn.IsOpen)
                {
                    return;
                }
            }
            catch (Exception ex)
            {
                lastErr = ex;
                await Task.Delay(400).ConfigureAwait(false);
            }
        }

        throw new TimeoutException($"RabbitMQ container on {host}:{port} did not become ready.", lastErr);
    }

    private static async Task WaitKafkaReadyAsync(string bootstrapServers)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(90);
        Exception? lastErr = null;
        while (DateTimeOffset.UtcNow < deadline)
        {
            try
            {
                using IAdminClient admin = new AdminClientBuilder(new AdminClientConfig
                {
                    BootstrapServers = bootstrapServers,
                    SocketTimeoutMs = 2000,
                }).Build();
                Metadata meta = admin.GetMetadata(TimeSpan.FromSeconds(2));
                if (meta.Brokers.Count > 0)
                {
                    await ConfluentKafkaProducerSession.EnsureTopicExistsAsync(bootstrapServers, "u3-probe", numPartitions: 1).ConfigureAwait(false);
                    return;
                }
            }
            catch (Exception ex)
            {
                lastErr = ex;
                await Task.Delay(500).ConfigureAwait(false);
            }
        }

        throw new TimeoutException($"Kafka container at '{bootstrapServers}' did not become ready.", lastErr);
    }

    private static async Task DisposeContainerBestEffortAsync(IAsyncDisposable? container)
    {
        if (container is null)
        {
            return;
        }

        try
        {
            await container.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private static async Task RemoveCliContainerBestEffortAsync(string? id)
    {
        if (string.IsNullOrWhiteSpace(id))
        {
            return;
        }

        try
        {
            await RunDockerCliAsync(["rm", "-f", id]).ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private static int AllocateFreePort()
    {
        using TcpListener l = new(IPAddress.Loopback, 0);
        l.Start();
        return ((IPEndPoint)l.LocalEndpoint).Port;
    }

    private static async Task<string> RunDockerCliAsync(string[] args)
    {
        ProcessStartInfo psi = CreateDockerPsi(args);
        using Process proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to launch docker CLI.");
        Task<string> outTask = proc.StandardOutput.ReadToEndAsync();
        Task<string> errTask = proc.StandardError.ReadToEndAsync();
        await proc.WaitForExitAsync().ConfigureAwait(false);
        string stdout = await outTask.ConfigureAwait(false);
        string stderr = await errTask.ConfigureAwait(false);
        if (proc.ExitCode != 0)
        {
            throw new InvalidOperationException($"docker {string.Join(' ', args)} failed ({proc.ExitCode}): {stderr.Trim()}");
        }

        return stdout;
    }

    private static ProcessStartInfo CreateDockerPsi(string[] args)
    {
        if (!OperatingSystem.IsWindows())
        {
            ProcessStartInfo unix = new("docker") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
            foreach (string a in args)
            {
                unix.ArgumentList.Add(a);
            }

            return unix;
        }

        string? dockerExe = FindOnPath("docker.exe");
        if (dockerExe is not null)
        {
            ProcessStartInfo exe = new(dockerExe) { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
            foreach (string a in args)
            {
                exe.ArgumentList.Add(a);
            }

            return exe;
        }

        if (FindOnPath("docker.cmd") is not null || FindOnPath("docker.bat") is not null)
        {
            ProcessStartInfo cmd = new(Environment.GetEnvironmentVariable("ComSpec") ?? "cmd.exe") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
            cmd.ArgumentList.Add("/d");
            cmd.ArgumentList.Add("/c");
            cmd.ArgumentList.Add("docker");
            foreach (string a in args)
            {
                cmd.ArgumentList.Add(a);
            }

            return cmd;
        }

        ProcessStartInfo wsl = new("wsl.exe") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
        wsl.ArgumentList.Add("--");
        wsl.ArgumentList.Add("docker");
        foreach (string a in args)
        {
            wsl.ArgumentList.Add(a);
        }

        return wsl;
    }

    private static string? FindOnPath(string fileName)
    {
        string? path = Environment.GetEnvironmentVariable("PATH");
        if (string.IsNullOrWhiteSpace(path))
        {
            return null;
        }

        foreach (string dir in path.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            try
            {
                string full = Path.Combine(dir.Trim('"'), fileName);
                if (File.Exists(full))
                {
                    return full;
                }
            }
            catch
            {
            }
        }

        return null;
    }
}

public sealed class WaveU3RealInfrastructureIntegrationTests(WaveU3DockerInfraFixture infra)
    : IClassFixture<WaveU3DockerInfraFixture>
{
    private readonly WaveU3DockerInfraFixture _infra = infra;

    // -------------------------------------------------------------------------
    // 1. REAL Redis 7.4 (redis:7.4-alpine)
    // -------------------------------------------------------------------------

    [Fact]
    public async Task Redis74_RealDocker_ClusterWideFlushFreeze_TwoAdapters_AtomicPolicyCap_BoundedSweep_AndAtomicFence()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string slotTag = $"maguire:u3:{Guid.NewGuid():N}";

        await using ConnectionMultiplexer mux = await ConnectionMultiplexer.ConnectAsync(_infra.RedisConnectionString);
        await using StackExchangeRedisQuotaDatabase dbA = new(mux, ownsMultiplexer: false);
        await using StackExchangeRedisQuotaDatabase dbB = new(mux, ownsMultiplexer: false);
        await using StackExchangeRedisQuotaDatabase dbC = new(mux, ownsMultiplexer: false);

        RedisQuotaOptions opts = new()
        {
            HashSlotTag = slotTag,
            PolicyNotifyChannel = $"maguire:u3:notify:{Guid.NewGuid():N}",
            ConservativeRestartFreezeDuration = TimeSpan.FromMilliseconds(800),
        };
        await using RedisQuotaAndCacheAdapter nodeA = new(dbA, opts);
        await using RedisQuotaAndCacheAdapter nodeB = new(dbB, opts);

        ResourceScopeKey tenantScope = new(ResourceScopeKind.Tenant, "tenant-u3");
        ResourceScopeKey sourceScope = new(ResourceScopeKind.Source, "shop-u3");
        WorkerIdentity workerA = new(new WorkerId("worker-u3-a"), 1);
        WorkerIdentity workerB = new(new WorkerId("worker-u3-b"), 1);

        // 1. Upsert multi-scope policies with rate cap = 10 RPS
        await nodeA.UpsertPolicyAsync(new ResourceQuotaPolicy(tenantScope, new PolicyRevision(10), MaxConcurrency: 6, MaxRequestsPerSecond: 10, MaxBufferedBytes: null), ct);
        await nodeA.UpsertPolicyAsync(new ResourceQuotaPolicy(sourceScope, new PolicyRevision(20), MaxConcurrency: 6, MaxRequestsPerSecond: 10, MaxBufferedBytes: null), ct);

        // 2. Atomic batch grants across BOTH separate adapters + verify ScopeRevisions populated!
        QuotaGrantReceipt g1 = await nodeA.TryAcquireGrantAsync(
            new QuotaGrantRequest(workerA, [tenantScope, sourceScope], RequestedCount: 2, ConsumeRateTokens: true, GrantTtl: TimeSpan.FromSeconds(10), GrantId: "g-u3-1"), ct);
        Assert.Equal(2, g1.GrantedCount);
        Assert.Equal(new PolicyRevision(10), g1.EffectiveMinPolicyRevision);
        Assert.NotNull(g1.ScopeRevisions);
        Assert.Equal(new PolicyRevision(10), g1.ScopeRevisions![tenantScope]);
        Assert.Equal(new PolicyRevision(20), g1.ScopeRevisions[sourceScope]);

        QuotaGrantReceipt g2 = await nodeB.TryAcquireGrantAsync(
            new QuotaGrantRequest(workerB, [tenantScope, sourceScope], RequestedCount: 1, ConsumeRateTokens: true, GrantTtl: TimeSpan.FromSeconds(10), GrantId: "g-u3-2"), ct);
        Assert.Equal(1, g2.GrantedCount);
        Assert.Equal(nodeA.ActiveClusterBootNonce, nodeB.ActiveClusterBootNonce);

        // 3. Atomic UpsertPolicyAsync rate reduction MUST clamp excess tokens (7 left -> cap reduced to 2 -> cannot acquire 3!)
        //    AND reducing MaxConcurrency below current occupancy (3) transitions policy atomically to Draining!
        ResourcePolicySnapshot reducedSnap = await nodeA.UpsertPolicyAsync(
            new ResourceQuotaPolicy(sourceScope, new PolicyRevision(21), MaxConcurrency: 2, MaxRequestsPerSecond: 2, MaxBufferedBytes: null), ct);
        Assert.Equal(PolicyEnforcementState.Draining, reducedSnap.Policy.State);
        QuotaScopeOccupancy? occAfterReduce = await nodeA.GetScopeOccupancyAsync(sourceScope, ct);
        Assert.NotNull(occAfterReduce);
        Assert.True(occAfterReduce!.AvailableRateTokens <= 2.1, $"Expected clamped tokens <= 2, got {occAfterReduce.AvailableRateTokens}.");

        // Restore concurrency cap so we can test rate clamp directly
        await nodeA.UpsertPolicyAsync(new ResourceQuotaPolicy(sourceScope, new PolicyRevision(22), MaxConcurrency: 10, MaxRequestsPerSecond: 2, MaxBufferedBytes: null), ct);
        QuotaGrantReceipt rateDenied = await nodeA.TryAcquireGrantAsync(
            new QuotaGrantRequest(workerA, [tenantScope, sourceScope], RequestedCount: 3, ConsumeRateTokens: true, GrantTtl: TimeSpan.FromSeconds(10)), ct);
        Assert.Equal(0, rateDenied.GrantedCount);
        Assert.Equal(ResourceWaitReason.RateLimit, rateDenied.WaitReason);

        // 4. Bounded SweepExpiredToFrozenAsync backed strictly by Redis SERVER TIME (U3-05)!
        await nodeA.UpsertPolicyAsync(new ResourceQuotaPolicy(tenantScope, new PolicyRevision(11), MaxConcurrency: 20, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);
        await nodeA.UpsertPolicyAsync(new ResourceQuotaPolicy(sourceScope, new PolicyRevision(23), MaxConcurrency: 20, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);

        // U3-12: Duplicate ResourceScopeKey entries are deduplicated (charge 1, NOT 2) AND scope IDs containing ',' settle cleanly!
        ResourceScopeKey commaScope = new(ResourceScopeKind.Domain, "shop,eu.example");
        await nodeA.UpsertPolicyAsync(new ResourceQuotaPolicy(commaScope, new PolicyRevision(1), MaxConcurrency: 5, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);
        QuotaGrantReceipt dedupCommaGrant = await nodeA.TryAcquireGrantAsync(
            new QuotaGrantRequest(workerA, [sourceScope, sourceScope, commaScope], RequestedCount: 1, ConsumeRateTokens: false, GrantTtl: TimeSpan.FromSeconds(30), GrantId: "g-u3-dedup-comma"), ct);
        Assert.Equal(1, dedupCommaGrant.GrantedCount);
        QuotaScopeOccupancy? commaOccBefore = await nodeA.GetScopeOccupancyAsync(commaScope, ct);
        Assert.Equal(1, commaOccBefore!.ActiveConcurrency);
        await nodeA.ReturnCreditsAsync(dedupCommaGrant.GrantId, workerA, completedCount: 1, unusedReturnedCount: 0, ct);
        QuotaScopeOccupancy? commaOccAfter = await nodeA.GetScopeOccupancyAsync(commaScope, ct);
        Assert.Equal(0, commaOccAfter!.ActiveConcurrency);

        // U3-05 negative check: an unexpired 30s grant MUST NOT be frozen even if caller supplies a skewed future utcNow (+1 hour)!
        WorkerIdentity liveWorker = new(new WorkerId("worker-u3-live"), 1);
        QuotaGrantReceipt liveGrant = await nodeA.TryAcquireGrantAsync(
            new QuotaGrantRequest(liveWorker, [sourceScope], RequestedCount: 1, ConsumeRateTokens: false, GrantTtl: TimeSpan.FromSeconds(30), GrantId: "g-u3-live-unexpired"), ct);
        Assert.Equal(1, liveGrant.GrantedCount);
        int prematureSwept = await nodeA.SweepExpiredGrantsAsync(DateTimeOffset.UtcNow.AddHours(1), maxBatch: 10, ct);
        Assert.Equal(0, prematureSwept);
        await nodeA.ReturnCreditsAsync(liveGrant.GrantId, liveWorker, completedCount: 1, unusedReturnedCount: 0, ct);

        WorkerIdentity shortWorker = new(new WorkerId("worker-u3-sweep"), 1);
        for (int i = 0; i < 4; i++)
        {
            QuotaGrantReceipt sg = await nodeA.TryAcquireGrantAsync(
                new QuotaGrantRequest(shortWorker, [sourceScope], RequestedCount: 1, ConsumeRateTokens: false, GrantTtl: TimeSpan.FromMilliseconds(50), GrantId: $"g-sweep-{i}"), ct);
            Assert.Equal(1, sg.GrantedCount);
        }

        await Task.Delay(150, ct);
        // Sweep using UNSHIFTED DateTimeOffset.UtcNow (authoritative Redis server TIME governs expiry!).
        int swept1 = await nodeA.SweepExpiredGrantsAsync(DateTimeOffset.UtcNow, maxBatch: 2, ct);
        Assert.Equal(2, swept1);
        int swept2 = await nodeA.SweepExpiredGrantsAsync(DateTimeOffset.UtcNow, maxBatch: 2, ct);
        Assert.Equal(2, swept2);

        // 5. Atomic ConfirmWorkerStoppedAsync reclaims frozen + active slots and fences worker incarnation
        int reclaimed = await nodeA.ConfirmWorkerStoppedAsync(shortWorker, ct);
        Assert.Equal(4, reclaimed);
        QuotaGrantReceipt fenced = await nodeA.TryAcquireGrantAsync(
            new QuotaGrantRequest(shortWorker, [sourceScope], RequestedCount: 1, ConsumeRateTokens: false), ct);
        Assert.Equal(0, fenced.GrantedCount);
        Assert.Equal(ResourceWaitReason.GrantUnavailable, fenced.WaitReason);

        // 6. CRITICAL P0 FIX VERIFICATION: Real Redis FLUSHDB wipes state -> Node A writes KEYS[2] into Redis ->
        //    Node A, Node B, AND brand-new Node C ALL fail closed cluster-wide!
        RedisServer redisServer = mux.GetServer("127.0.0.1", _infra.RedisPort);
        await redisServer.FlushDatabaseAsync();

        QuotaGrantReceipt postFlushA = await nodeA.TryAcquireGrantAsync(
            new QuotaGrantRequest(workerA, [tenantScope, sourceScope], RequestedCount: 1, ConsumeRateTokens: false), ct);
        Assert.Equal(0, postFlushA.GrantedCount);
        Assert.Equal(ResourceWaitReason.GrantUnavailable, postFlushA.WaitReason);
        Assert.Equal(QuotaGrantState.FrozenInFlight, postFlushA.State);

        // Verify KEYS[2] (recovery_freeze_until) was ACTUALLY persisted in Redis!
        IDatabase rawDb = mux.GetDatabase();
        RedisValue freezeKeyVal = await rawDb.StringGetAsync($"{{{slotTag}}}:recovery_freeze_until");
        Assert.True(freezeKeyVal.HasValue && long.TryParse(freezeKeyVal.ToString(), out long freezeMs) && freezeMs > 0);

        // Separate Node B (which never ran locally after flush) MUST also fail closed!
        QuotaGrantReceipt postFlushB = await nodeB.TryAcquireGrantAsync(
            new QuotaGrantRequest(workerB, [tenantScope, sourceScope], RequestedCount: 1, ConsumeRateTokens: false), ct);
        Assert.Equal(0, postFlushB.GrantedCount);
        Assert.Equal(ResourceWaitReason.GrantUnavailable, postFlushB.WaitReason);
        Assert.Equal(QuotaGrantState.FrozenInFlight, postFlushB.State);

        // Brand-new Node C (never saw prior nonce) MUST ALSO fail closed via KEYS[2]!
        await using RedisQuotaAndCacheAdapter nodeC = new(dbC, opts);
        QuotaGrantReceipt postFlushC = await nodeC.TryAcquireGrantAsync(
            new QuotaGrantRequest(new WorkerIdentity(new WorkerId("worker-u3-c"), 1), [tenantScope, sourceScope], RequestedCount: 1, ConsumeRateTokens: false), ct);
        Assert.Equal(0, postFlushC.GrantedCount);
        Assert.Equal(ResourceWaitReason.GrantUnavailable, postFlushC.WaitReason);
        Assert.Equal(QuotaGrantState.FrozenInFlight, postFlushC.State);

        // Wait for conservative freeze window to expire and re-upsert policies -> cluster recovers cleanly!
        await Task.Delay(950, ct);
        await nodeA.UpsertPolicyAsync(new ResourceQuotaPolicy(tenantScope, new PolicyRevision(100), MaxConcurrency: 5, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);
        await nodeA.UpsertPolicyAsync(new ResourceQuotaPolicy(sourceScope, new PolicyRevision(100), MaxConcurrency: 5, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);

        QuotaGrantReceipt recoveredB = await nodeB.TryAcquireGrantAsync(
            new QuotaGrantRequest(workerB, [tenantScope, sourceScope], RequestedCount: 1, ConsumeRateTokens: false), ct);
        Assert.Equal(1, recoveredB.GrantedCount);
    }

    // -------------------------------------------------------------------------
    // 2. REAL RabbitMQ 4.0 (rabbitmq:4.0-alpine)
    // -------------------------------------------------------------------------

    [Fact]
    public async Task RabbitMq40_RealDocker_SeparateConnections_Confirms_UnroutableReturn_ReconnectFencing_AndQ05Dlq()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string suffix = Guid.NewGuid().ToString("N")[..8];
        string exchange = $"maguire.u3.{suffix}";
        string queue = $"maguire.u3.q.{suffix}";
        string dlx = $"{exchange}.dlx";
        string dlq = $"{queue}.dlq";

        ConnectionFactory factory = new()
        {
            HostName = _infra.RabbitHost,
            Port = _infra.RabbitPort,
            UserName = _infra.RabbitUser,
            Password = _infra.RabbitPassword,
        };

        await using RabbitMqChannelSession session = await RabbitMqChannelSession.ConnectAsync(factory, ct);
        await session.DeclareDurableTopologyAsync(exchange, queue, "orders.#", dlx, dlq, "dead-letter", ExchangeType.Topic, ct);

        // 1. Unroutable mandatory publish -> detected via O(1) active-publish latch!
        DeliveryMessage unroutableMsg = new(new EventId(9001), new RunId(1), new GlobalTaskId(1), "orders.lost", "{\"lost\":true}"u8.ToArray(), DateTimeOffset.UtcNow);
        RabbitMqPublishResult unroutableRes = await session.PublishMandatoryAsync(exchange, "unroutable.route", unroutableMsg, ct);
        Assert.False(unroutableRes.Confirmed);
        Assert.True(unroutableRes.WasReturnedUnroutable);

        // 2. Valid routed publish -> publisher confirms succeed -> consumed on separate consumer connection!
        SpySimpleInboxStore inbox = new();
        RabbitMqInboxConsumer inboxConsumer = new(session, inbox, new RabbitMqInboxConsumerOptions { ConsumerId = $"rmq-u3-{suffix}", PrefetchCount = 8 });
        TaskCompletionSource<RabbitMqReceivedMessage> receivedOkTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<RabbitMqReceivedMessage> receivedGen2Tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await inboxConsumer.StartAsync(queue, (msg, _) =>
        {
            if (msg.EventId == new EventId(9002))
            {
                receivedOkTcs.TrySetResult(msg);
            }
            else if (msg.EventId == new EventId(9003))
            {
                receivedGen2Tcs.TrySetResult(msg);
            }

            return ValueTask.CompletedTask;
        }, ct);

        long gen1 = session.CurrentChannelGeneration;
        Assert.True(gen1 >= 1);

        DeliveryMessage validMsg = new(new EventId(9002), new RunId(1), new GlobalTaskId(2), "orders.created", "{\"order\":9002}"u8.ToArray(), DateTimeOffset.UtcNow);
        RabbitMqPublishResult pubOk = await session.PublishMandatoryAsync(exchange, "orders.created", validMsg, ct);
        Assert.True(pubOk.Confirmed);
        Assert.False(pubOk.WasReturnedUnroutable);

        RabbitMqReceivedMessage consumed1 = await receivedOkTcs.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
        Assert.Equal(gen1, consumed1.ChannelGeneration);
        Assert.Equal("{\"order\":9002}", Encoding.UTF8.GetString(consumed1.PayloadUtf8Json.Span));

        // 3. ReconnectAsync advances channel generation and fences stale delivery tags!
        await session.ReconnectAsync(ct);
        long gen2 = session.CurrentChannelGeneration;
        Assert.True(gen2 > gen1);

        await Assert.ThrowsAsync<InvalidOperationException>(() => session.AckAsync(consumed1.DeliveryTag, gen1, ct).AsTask());

        DeliveryMessage afterReconnectMsg = new(new EventId(9003), new RunId(1), new GlobalTaskId(3), "orders.updated", "{\"order\":9003}"u8.ToArray(), DateTimeOffset.UtcNow);
        RabbitMqPublishResult pubAfterReconnect = await session.PublishMandatoryAsync(exchange, "orders.updated", afterReconnectMsg, ct);
        Assert.True(pubAfterReconnect.Confirmed);

        RabbitMqReceivedMessage consumed2 = await receivedGen2Tcs.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
        Assert.Equal(gen2, consumed2.ChannelGeneration);

        // 4. Q-05 fail-closed routing: raw message missing EventId -> Nack(requeue: false) -> lands directly in real DLQ!
        int inboxCountBeforePoison = inbox.ExecutedCount;
        await using (IConnection rawConn = await factory.CreateConnectionAsync(ct))
        await using (IChannel rawCh = await rawConn.CreateChannelAsync(cancellationToken: ct))
        {
            await rawCh.BasicPublishAsync(
                exchange: exchange,
                routingKey: "orders.poison",
                mandatory: true,
                basicProperties: new BasicProperties { Persistent = true, Type = "orders.poison" }, // NO MessageId, NO x-maguire-event-id!
                body: "{\"poison\":true}"u8.ToArray(),
                cancellationToken: ct);

            // Poll real DLQ until the poison message arrives!
            BasicGetResult? dlqMsg = null;
            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(10);
            while (DateTimeOffset.UtcNow < deadline && dlqMsg is null)
            {
                dlqMsg = await rawCh.BasicGetAsync(dlq, autoAck: true, cancellationToken: ct);
                if (dlqMsg is null)
                {
                    await Task.Delay(100, ct);
                }
            }

            Assert.NotNull(dlqMsg);
            Assert.Equal("{\"poison\":true}", Encoding.UTF8.GetString(dlqMsg!.Body.Span));
            Assert.Equal(inboxCountBeforePoison, inbox.ExecutedCount); // NEVER touched IInboxStore!
        }

        // 5. U3-06: Two-phase CurrentlyInProgress inbox lease conflict -> RabbitMQ MUST requeue (requeue: true), NEVER DLQ!
        string rmqSqlitePath = Path.Combine(Path.GetTempPath(), $"maguire-u3-rmq-inbox-{Guid.NewGuid():N}.db");
        try
        {
            string rmqQueue2 = $"maguire.u3.q2.{suffix}";
            string rmqDlq2 = $"{rmqQueue2}.dlq";
            await session.DeclareDurableTopologyAsync(exchange, rmqQueue2, "conflict.#", dlx, rmqDlq2, "dead-letter-2", ExchangeType.Topic, ct);

            await using SqliteDeliveryStore rmqInboxStore = new($"Data Source={rmqSqlitePath};Mode=ReadWriteCreate;Cache=Shared");
            await rmqInboxStore.InitializeAsync(ct);

            string consumer2Id = $"rmq-u3-2p-{suffix}";
            EventId conflictEvt = new(9055);
            // Hold an active unexpired Processing lease from another worker!
            InboxProcessingClaim heldClaim = await rmqInboxStore.TryBeginProcessingAsync(consumer2Id, conflictEvt, TimeSpan.FromSeconds(30), ct);
            Assert.Equal(InboxClaimOutcome.Acquired, heldClaim.Outcome);

            await using RabbitMqChannelSession session2 = await RabbitMqChannelSession.ConnectAsync(factory, ct);
            TaskCompletionSource<EventId> processedAfterAbortTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
            RabbitMqInboxConsumer consumer2 = new(session2, rmqInboxStore, new RabbitMqInboxConsumerOptions
            {
                ConsumerId = consumer2Id,
                PrefetchCount = 4,
                ProcessingLease = TimeSpan.FromSeconds(10),
            });
            await consumer2.StartAsync(rmqQueue2, (msg, _) =>
            {
                processedAfterAbortTcs.TrySetResult(msg.EventId);
                return ValueTask.CompletedTask;
            }, ct);

            DeliveryMessage conflictMsg = new(conflictEvt, new RunId(1), new GlobalTaskId(55), "conflict.item", "{\"conflict\":1}"u8.ToArray(), DateTimeOffset.UtcNow);
            Assert.True((await session2.PublishMandatoryAsync(exchange, "conflict.item", conflictMsg, ct)).Confirmed);

            // Let RabbitMQ deliver & Nack(requeue: true) while lease is held -> verify 0 messages enter DLQ!
            await Task.Delay(250, ct);
            await using (IConnection checkConn = await factory.CreateConnectionAsync(ct))
            await using (IChannel checkCh = await checkConn.CreateChannelAsync(cancellationToken: ct))
            {
                BasicGetResult? dlqCheck = await checkCh.BasicGetAsync(rmqDlq2, autoAck: true, cancellationToken: ct);
                Assert.Null(dlqCheck);
            }

            // Release the competing lease -> the requeued RabbitMQ message MUST now process cleanly and commit!
            Assert.True(await rmqInboxStore.TryAbortProcessingAsync(consumer2Id, conflictEvt, heldClaim.ProcessingEpoch, ct));
            EventId completedEvt = await processedAfterAbortTcs.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
            Assert.Equal(conflictEvt, completedEvt);
            DateTimeOffset waitDone = DateTimeOffset.UtcNow.AddSeconds(5);
            while (DateTimeOffset.UtcNow < waitDone && !await rmqInboxStore.HasProcessedAsync(consumer2Id, conflictEvt, ct))
            {
                await Task.Delay(25, ct);
            }

            Assert.True(await rmqInboxStore.HasProcessedAsync(consumer2Id, conflictEvt, ct));
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            TryDeleteFile(rmqSqlitePath);
            TryDeleteFile(rmqSqlitePath + "-wal");
            TryDeleteFile(rmqSqlitePath + "-shm");
        }
    }

    // -------------------------------------------------------------------------
    // 3. REAL Kafka 3.9 (apache/kafka:3.9.0)
    // -------------------------------------------------------------------------

    [Fact]
    public async Task Kafka39_RealDocker_IdempotentAcksAll_CollisionProneUtf8EventId_Offset0SeekBeforeFirstPoll_AndQ05Dlq()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string suffix = Guid.NewGuid().ToString("N")[..8];
        string topic = $"maguire-u3-events-{suffix}";
        string dlqTopic = $"maguire-u3-events-dlq-{suffix}";

        await ConfluentKafkaProducerSession.EnsureTopicExistsAsync(_infra.KafkaBootstrapServers, topic, numPartitions: 1, replicationFactor: 1, ct);
        await ConfluentKafkaProducerSession.EnsureTopicExistsAsync(_infra.KafkaBootstrapServers, dlqTopic, numPartitions: 1, replicationFactor: 1, ct);

        const long collisionProneEventId = 0x3132333435363738L; // 3544952156018063160 — ASCII bytes "87654321" in little-endian!

        using ConfluentKafkaProducerSession producer = new(new ProducerConfig
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
            ClientId = $"u3-prod-{suffix}",
        });
        Assert.True(producer.IsIdempotentEnabled);
        Assert.Equal(Acks.All, producer.ConfiguredAcks);

        // 1. Produce normal EventId + collision-prone 64-bit EventId with Acks.All + EnableIdempotence
        KafkaProduceReceipt r1 = await producer.ProduceIdempotentAsync(topic, "run-1", new EventId(1001), "order.created", "{\"n\":1}"u8.ToArray(), ct);
        Assert.True(r1.Persisted);
        KafkaProduceReceipt r2 = await producer.ProduceIdempotentAsync(topic, "run-1", new EventId(collisionProneEventId), "order.created", "{\"n\":2}"u8.ToArray(), ct);
        Assert.True(r2.Persisted);

        // 2. Consume and verify exact UTF-8 EventId round-trip (NO ASCII/binary collision!)
        using (ConfluentKafkaConsumerSession consumer = new(new ConsumerConfig
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
            GroupId = $"u3-grp1-{suffix}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
        }))
        {
            consumer.Subscribe(topic);
            SpySimpleInboxStore inbox = new();
            KafkaEventReplayConsumer replayConsumer = new(consumer, inbox, $"k-c1-{suffix}", producer, dlqTopic);

            List<EventId> seen = [];
            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(20);
            while (seen.Count < 2 && DateTimeOffset.UtcNow < deadline)
            {
                await replayConsumer.PollAndProcessOnceAsync(
                    TimeSpan.FromMilliseconds(500),
                    (rec, _) =>
                    {
                        seen.Add(rec.EventId);
                        return ValueTask.CompletedTask;
                    },
                    ct);
            }

            Assert.Equal([new EventId(1001), new EventId(collisionProneEventId)], seen);
        }

        // 3. Offset-0 SeekAsync BEFORE first ConsumeAsync poll on a brand-new consumer!
        using (ConfluentKafkaConsumerSession seekConsumer = new(new ConsumerConfig
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
            GroupId = $"u3-grp-seek-{suffix}",
            AutoOffsetReset = AutoOffsetReset.Latest, // Latest proves SeekAsync(0) actually rewinds to offset 0!
        }))
        {
            seekConsumer.Subscribe(topic);
            await seekConsumer.SeekAsync(topic, partition: 0, offset: 0, ct);

            KafkaConsumedRecord? firstReplayed = null;
            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(15);
            while (firstReplayed is null && DateTimeOffset.UtcNow < deadline)
            {
                firstReplayed = await seekConsumer.ConsumeAsync(TimeSpan.FromMilliseconds(500), ct);
            }

            Assert.NotNull(firstReplayed);
            Assert.Equal(0L, firstReplayed!.Offset);
            Assert.Equal(new EventId(1001), firstReplayed.EventId);
        }

        // 4. Q-05 fail-closed missing-EventId -> real Kafka DLQ topic!
        using (IProducer<string, byte[]> rawProducer = new ProducerBuilder<string, byte[]>(new ProducerConfig
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
        }).Build())
        {
            await rawProducer.ProduceAsync(
                topic,
                new Message<string, byte[]>
                {
                    Key = "poison-k",
                    Value = "{\"poison\":1}"u8.ToArray(),
                    Headers = new KafkaHeaders { { "x-maguire-event-type", "order.poison"u8.ToArray() } }, // NO x-maguire-event-id!
                },
                ct);
        }

        using (ConfluentKafkaConsumerSession dlqDriver = new(new ConsumerConfig
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
            GroupId = $"u3-grp-dlq-{suffix}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
        }))
        {
            dlqDriver.Subscribe(topic);
            SpySimpleInboxStore dlqInbox = new();
            KafkaEventReplayConsumer replayDriver = new(dlqDriver, dlqInbox, $"k-dlq-{suffix}", producer, dlqTopic);

            int processedRecords = 0;
            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(20);
            while (processedRecords < 3 && DateTimeOffset.UtcNow < deadline)
            {
                if (await replayDriver.PollAndProcessOnceAsync(TimeSpan.FromMilliseconds(500), (_, _) => ValueTask.CompletedTask, ct))
                {
                    processedRecords++;
                }
            }

            Assert.Equal(3, processedRecords);
            Assert.Equal(2, dlqInbox.ExecutedCount); // Poison 3rd message NEVER touched IInboxStore!
        }

        // Verify the poison record actually landed in the real Kafka DLQ topic with diagnostic headers!
        using IConsumer<string, byte[]> dlqReader = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
            GroupId = $"u3-dlq-verify-{suffix}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        dlqReader.Subscribe(dlqTopic);
        ConsumeResult<string, byte[]>? dlqRecord = null;
        DateTimeOffset dlqDeadline = DateTimeOffset.UtcNow.AddSeconds(15);
        while (dlqRecord is null && DateTimeOffset.UtcNow < dlqDeadline)
        {
            ConsumeResult<string, byte[]>? r = dlqReader.Consume(TimeSpan.FromMilliseconds(250));
            if (r is not null && !r.IsPartitionEOF)
            {
                dlqRecord = r;
            }
        }

        Assert.NotNull(dlqRecord);
        Assert.Equal("{\"poison\":1}", Encoding.UTF8.GetString(dlqRecord!.Message.Value));
        Assert.True(dlqRecord.Message.Headers.TryGetLastBytes("x-maguire-dlq-reason", out byte[]? reasonBytes));
        Assert.Equal("missing_or_invalid_event_id", Encoding.UTF8.GetString(reasonBytes!));
        dlqReader.Close();
    }

    // -------------------------------------------------------------------------
    // 4. REAL Loopback Kestrel SigV4 S3 Verification
    // -------------------------------------------------------------------------

    [Fact]
    public async Task S3ObjectStore_RealLoopbackKestrelSigV4_VerifiesAws4Headers_ListStagingOrphans_ListByPrefix_Throttle_AndA12Gate()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // A12 MinIO fail-closed gate still intact!
        S3StorageProfile unapprovedMinio = S3StorageProfile.MinIoLegacyComparison("minio-legacy", ownerApprovalGranted: false);
        Assert.Throws<InvalidOperationException>(() =>
            new S3ObjectStore(unapprovedMinio, new BasicAWSCredentials("AKIA", "SECRET")));

        await using LoopbackSigV4S3Server s3Server = await LoopbackSigV4S3Server.StartAsync();
        const string secretKey = "u3-super-secret-key-must-never-leak";
        S3StorageProfile profile = new(
            S3StorageProviderKind.MeansSingleNamespace,
            storeId: "s3-u3-means",
            capabilities: ObjectStoreCapabilities.ConditionalCreate | ObjectStoreCapabilities.RangeRead | ObjectStoreCapabilities.MultipartUpload | ObjectStoreCapabilities.ChecksumVerification,
            serviceUrl: s3Server.BaseAddress.AbsoluteUri.TrimEnd('/'),
            regionSystemName: "us-east-1",
            forcePathStyle: true,
            enforceTenantNamespacing: true,
            maxErrorRetry: 0,
            useChunkedPayloadSigning: false);

        using S3ObjectStore store = new(profile, new BasicAWSCredentials("AKIAU3TESTKEY", secretKey));
        const string bucket = "maguire-u3-bucket";

        // 1. PutAsync + PutIfAbsentAsync + HeadAsync + GetRangeAsync + ListByPrefixAsync
        byte[] payload = Encoding.UTF8.GetBytes("sigv4-verified-object-payload-0123456789");
        using (MemoryStream ms = new(payload))
        {
            ObjectMetadata meta = await store.PutAsync(bucket, "tenants/tenant-s3/assets/a1.bin", ms, "application/octet-stream", ct: ct);
            Assert.Equal(payload.Length, meta.LengthBytes);
        }

        // Conditional create collision -> ObjectStoreException(AlreadyExists)
        using (MemoryStream msDup = new(payload))
        {
            ObjectStoreException dupEx = await Assert.ThrowsAsync<ObjectStoreException>(() =>
                store.PutIfAbsentAsync(bucket, "tenants/tenant-s3/assets/a1.bin", msDup, ct: ct).AsTask());
            Assert.Equal(ObjectStoreErrorKind.AlreadyExists, dupEx.ErrorKind);
        }

        ObjectMetadata? head = await store.HeadAsync(bucket, "tenants/tenant-s3/assets/a1.bin", ct);
        Assert.NotNull(head);
        Assert.Equal(payload.Length, head!.LengthBytes);

        byte[] rangeBuf = new byte[10];
        Assert.Equal(10, await store.GetRangeAsync(bucket, "tenants/tenant-s3/assets/a1.bin", 6, rangeBuf, ct));
        Assert.Equal("verified-o", Encoding.UTF8.GetString(rangeBuf));

        IReadOnlyList<string> listed = await store.ListByPrefixAsync(bucket, "tenants/tenant-s3/assets/", ct: ct);
        Assert.Contains("tenants/tenant-s3/assets/a1.bin", listed);

        // 2. Paginated ListStagingOrphansAsync: discovers BOTH stale staging/ objects AND paginated incomplete multiparts!
        using (MemoryStream msStage = new("orphan-staging-obj"u8.ToArray()))
        {
            await store.PutAsync(bucket, "tenants/tenant-s3/staging/stale-stage.tmp", msStage, ct: ct);
        }

        // Seed sibling tenant ("tenant-other") staging orphan + multipart to verify U3-03 tenant isolation!
        using (MemoryStream msOtherStage = new("sibling-tenant-secret-staging"u8.ToArray()))
        {
            await store.PutAsync(bucket, "tenants/tenant-other/staging/sibling-orphan.tmp", msOtherStage, ct: ct);
        }

        s3Server.BackdateObject("tenants/tenant-s3/staging/stale-stage.tmp", DateTimeOffset.UtcNow.AddHours(-2));
        s3Server.BackdateObject("tenants/tenant-other/staging/sibling-orphan.tmp", DateTimeOffset.UtcNow.AddHours(-2));

        MultipartUploadHandle mp1 = await store.BeginMultipartAsync(bucket, "tenants/tenant-s3/staging/mp-orphan-1.bin", ct: ct);
        MultipartUploadHandle mp2 = await store.BeginMultipartAsync(bucket, "tenants/tenant-s3/staging/mp-orphan-2.bin", ct: ct);
        MultipartUploadHandle mpOther = await store.BeginMultipartAsync(bucket, "tenants/tenant-other/staging/mp-sibling.bin", ct: ct);
        s3Server.BackdateMultipart(mp1.UploadId, DateTimeOffset.UtcNow.AddHours(-2));
        s3Server.BackdateMultipart(mp2.UploadId, DateTimeOffset.UtcNow.AddHours(-2));
        s3Server.BackdateMultipart(mpOther.UploadId, DateTimeOffset.UtcNow.AddHours(-2));
        s3Server.MaxUploadsPageSize = 1; // Force multi-page KeyMarker/UploadIdMarker pagination!

        IReadOnlyList<StagedObjectInfo> orphans = await store.ListStagingOrphansAsync(bucket, DateTimeOffset.UtcNow.AddMinutes(-30), limit: 20, ct: ct);
        Assert.Contains(orphans, o => o.Key == "tenants/tenant-s3/staging/stale-stage.tmp" && o.UploadId is null);
        Assert.Contains(orphans, o => o.UploadId == mp1.UploadId);
        Assert.Contains(orphans, o => o.UploadId == mp2.UploadId);

        // U3-03: Tenant-bound S3ObjectStore MUST return ONLY its bound tenant's staging orphans and ZERO sibling-tenant keys!
        S3StorageProfile boundProfile = new(
            S3StorageProviderKind.MeansSingleNamespace,
            storeId: "s3-u3-bound",
            capabilities: ObjectStoreCapabilities.ConditionalCreate | ObjectStoreCapabilities.RangeRead | ObjectStoreCapabilities.MultipartUpload | ObjectStoreCapabilities.ChecksumVerification,
            serviceUrl: s3Server.BaseAddress.AbsoluteUri.TrimEnd('/'),
            regionSystemName: "us-east-1",
            forcePathStyle: true,
            enforceTenantNamespacing: true,
            boundTenantId: new TenantId("tenant-s3"),
            maxErrorRetry: 0,
            useChunkedPayloadSigning: false);
        using (S3ObjectStore boundStore = new(boundProfile, new BasicAWSCredentials("AKIAU3TESTKEY", secretKey)))
        {
            IReadOnlyList<StagedObjectInfo> boundOrphans = await boundStore.ListStagingOrphansAsync(bucket, DateTimeOffset.UtcNow.AddMinutes(-30), limit: 20, ct: ct);
            Assert.Contains(boundOrphans, o => o.Key == "tenants/tenant-s3/staging/stale-stage.tmp" && o.UploadId is null);
            Assert.Contains(boundOrphans, o => o.UploadId == mp1.UploadId);
            Assert.Contains(boundOrphans, o => o.UploadId == mp2.UploadId);
            Assert.DoesNotContain(boundOrphans, o => o.Key.Contains("tenant-other", StringComparison.Ordinal));
            Assert.DoesNotContain(boundOrphans, o => o.UploadId == mpOther.UploadId);
        }

        await store.AbortMultipartAsync(mp1, ct);
        await store.AbortMultipartAsync(mp2, ct);
        await store.AbortMultipartAsync(mpOther, ct);

        // Verify EVERY wire request carried genuine structured AWS4-HMAC-SHA256 Authorization header (Credential + SignedHeaders + 64-hex Signature)!
        Assert.True(s3Server.TotalRequests >= 12, $"Expected >=12 S3 wire requests, saw {s3Server.TotalRequests}.");
        Assert.Equal(s3Server.TotalRequests, s3Server.SigV4AuthorizedRequests);

        // 3. HTTP 503 SlowDown -> structured ObjectStoreException(Throttled) with ZERO secret leakage!
        s3Server.ForceThrottle503 = true;
        using (MemoryStream msThrottle = new("throttled"u8.ToArray()))
        {
            ObjectStoreException throttleEx = await Assert.ThrowsAsync<ObjectStoreException>(() =>
                store.PutAsync(bucket, "tenants/tenant-s3/assets/throttled.bin", msThrottle, ct: ct).AsTask());
            Assert.Equal(ObjectStoreErrorKind.Throttled, throttleEx.ErrorKind);
            Assert.DoesNotContain(secretKey, throttleEx.Message, StringComparison.Ordinal);
            Assert.DoesNotContain(secretKey, throttleEx.ToString(), StringComparison.Ordinal);
        }
    }

    // -------------------------------------------------------------------------
    // 5. REAL PG16 & SQLite: segment_read_lease TTL + Renew + Two-Phase Inbox Crash Recovery
    // -------------------------------------------------------------------------

    [Fact]
    public async Task Postgres16_And_Sqlite_Enforce_SegmentReadLeaseTtlExpiry_And_TwoPhaseInboxCrashRecovery()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // --- A. SQLite with deterministic fake clock ---
        string sqlitePath = Path.Combine(Path.GetTempPath(), $"maguire-u3-sqlite-{Guid.NewGuid():N}.db");
        try
        {
            MutableTimeProvider fakeClock = new(new DateTimeOffset(2026, 12, 19, 12, 0, 0, TimeSpan.Zero));
            string sqliteConn = $"Data Source={sqlitePath};Mode=ReadWriteCreate;Cache=Shared";

            await using (SqliteFrontierStore sqFrontier = new(sqliteConn, new SqliteFrontierStoreOptions { TimeProvider = fakeClock }))
            {
                await sqFrontier.InitializeAsync(ct);
                RunRecord run = await sqFrontier.CreateRunAsync(
                    new CreateRunRequest(new TenantId("t-sq"), new SolutionId("sol"), new SpiderId("sp"), new SpiderVersionId("Pkg", "1.0.0", "sha256:1")),
                    ct);
                await RunSegmentLeaseTtlVerificationAsync(
                    sqFrontier,
                    run.RunId,
                    TimeSpan.FromSeconds(5),
                    () =>
                    {
                        fakeClock.Advance(TimeSpan.FromSeconds(6));
                        return ValueTask.CompletedTask;
                    },
                    ct);
            }

            await using (SqliteDeliveryStore sqDelivery = new(sqliteConn, fakeClock))
            {
                await sqDelivery.InitializeAsync(ct);
                await RunTwoPhaseInboxRecoveryVerificationAsync(
                    sqDelivery,
                    TimeSpan.FromSeconds(5),
                    () =>
                    {
                        fakeClock.Advance(TimeSpan.FromSeconds(6));
                        return ValueTask.CompletedTask;
                    },
                    ct);
            }
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            TryDeleteFile(sqlitePath);
            TryDeleteFile(sqlitePath + "-wal");
            TryDeleteFile(sqlitePath + "-shm");
        }

        // --- B. Real PostgreSQL 16 (Docker / local) ---
        string adminConn = await TestPostgresServer.GetAdminConnectionStringAsync(ct);
        string dbName = $"maguire_u3_{Guid.NewGuid():N}";
        await using (NpgsqlConnection admin = new(adminConn))
        {
            await admin.OpenAsync(ct);
            await using NpgsqlCommand createCmd = new($"CREATE DATABASE \"{dbName}\";", admin);
            await createCmd.ExecuteNonQueryAsync(ct);
        }

        string testConn = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
        try
        {
            await using (PostgresFrontierStore pgFrontier = new(testConn))
            {
                await pgFrontier.InitializeAsync(ct);
                RunRecord run = await pgFrontier.CreateRunAsync(
                    new CreateRunRequest(new TenantId("t-pg"), new SolutionId("sol"), new SpiderId("sp"), new SpiderVersionId("Pkg", "1.0.0", "sha256:1")),
                    ct);
                await RunSegmentLeaseTtlVerificationAsync(
                    pgFrontier,
                    run.RunId,
                    TimeSpan.FromMilliseconds(250),
                    async () => await Task.Delay(400, ct),
                    ct);
            }

            await using (PostgresDeliveryStore pgDelivery = new(testConn))
            {
                await pgDelivery.InitializeAsync(ct);
                await RunTwoPhaseInboxRecoveryVerificationAsync(
                    pgDelivery,
                    TimeSpan.FromMilliseconds(250),
                    async () => await Task.Delay(400, ct),
                    ct);
            }
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await using NpgsqlConnection admin = new(adminConn);
            await admin.OpenAsync(ct);
            await using NpgsqlCommand dropCmd = new($"DROP DATABASE IF EXISTS \"{dbName}\" WITH (FORCE);", admin);
            await dropCmd.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task RunSegmentLeaseTtlVerificationAsync(
        IL3BlockStore store,
        RunId runId,
        TimeSpan ttl,
        Func<ValueTask> expireLeaseAsync,
        CancellationToken ct)
    {
        SegmentId segId = new(7701);
        AssetId digest1 = AssetId.FromHashBytes(SHA256.HashData("seg-gen-1"u8));
        AssetId digest2 = AssetId.FromHashBytes(SHA256.HashData("seg-gen-2"u8));

        await store.RegisterSegmentAndBlockAsync(
            new RegisterBlockRequest(
                new BlockId(7701),
                runId,
                0,
                segId,
                L3TaskLayoutKind.ExplicitTask,
                0,
                10,
                1,
                null,
                digest1,
                "local",
                "segments/seg-7701-v1.seg",
                1,
                1024,
                DateTimeOffset.UtcNow),
            ct);

        // Acquire short-TTL reader lease on gen 1 (locked FOR SHARE on PG16!)
        SegmentReadLeaseRecord? lease = await store.AcquireSegmentReadLeaseAsync(segId, ttl, ct);
        Assert.NotNull(lease);
        Assert.Equal(1, lease!.ManifestGeneration);
        Assert.NotNull(lease.LeaseUntilUtc);

        // Switch manifest atomically to gen 2 -> gen 1 is queued for retirement
        SegmentManifestRecord? switched = await store.SwitchSegmentManifestAtomicallyAsync(
            new SwitchSegmentManifestRequest(segId, 1, "s3", "segments/seg-7701-v2.seg", 1024, digest2, 10, DateTimeOffset.UtcNow),
            ct);
        Assert.NotNull(switched);
        Assert.Equal(2, switched!.ManifestGeneration);

        // Renew succeeds while active, and active lease blocks SweepRetiredSegmentsAsync
        Assert.True(await store.RenewSegmentReadLeaseAsync(lease.LeaseId, ttl, ct));
        List<string> deletedKeys = [];
        int sweptWhilePinned = await store.SweepRetiredSegmentsAsync((_, key, _) =>
        {
            deletedKeys.Add(key);
            return ValueTask.FromResult(true);
        }, ct);
        Assert.Equal(0, sweptWhilePinned);
        Assert.Empty(deletedKeys);

        // Simulate crashed reader (never calls ReleaseSegmentReadLeaseAsync) -> TTL expires!
        await expireLeaseAsync();

        // Renew on expired lease returns false; SweepRetiredSegmentsAsync cleans up retired gen-1 segment!
        Assert.False(await store.RenewSegmentReadLeaseAsync(lease.LeaseId, ttl, ct));
        int sweptAfterExpiry = await store.SweepRetiredSegmentsAsync((_, key, _) =>
        {
            deletedKeys.Add(key);
            return ValueTask.FromResult(true);
        }, ct);
        Assert.Equal(1, sweptAfterExpiry);
        Assert.Equal(["segments/seg-7701-v1.seg"], deletedKeys);
    }

    private static async Task RunTwoPhaseInboxRecoveryVerificationAsync(
        IInboxStore store,
        TimeSpan leaseDuration,
        Func<ValueTask> expireLeaseAsync,
        CancellationToken ct)
    {
        Assert.True(store.SupportsTwoPhaseProcessing);
        string consumerId = "inbox-u3-consumer";

        // 1. Single-phase TryRecordAsync remains 100% compatible!
        EventId singleEvt = new(44001);
        Assert.True(await store.TryRecordAsync(consumerId, singleEvt, ct));
        Assert.False(await store.TryRecordAsync(consumerId, singleEvt, ct));
        Assert.True(await store.HasProcessedAsync(consumerId, singleEvt, ct));

        // 2. Two-phase crash recovery + ProcessingEpoch fencing
        EventId crashEvt = new(44002);
        InboxProcessingClaim c1 = await store.TryBeginProcessingAsync(consumerId, crashEvt, leaseDuration, ct);
        Assert.Equal(InboxClaimOutcome.Acquired, c1.Outcome);
        Assert.Equal(1L, c1.ProcessingEpoch);
        Assert.False(await store.HasProcessedAsync(consumerId, crashEvt, ct)); // Processing != Completed!

        // Active lease blocks concurrent duplicate worker
        InboxProcessingClaim cConcurrent = await store.TryBeginProcessingAsync(consumerId, crashEvt, leaseDuration, ct);
        Assert.Equal(InboxClaimOutcome.CurrentlyInProgress, cConcurrent.Outcome);

        // Worker 1 crashes before CompleteProcessingAsync -> lease expires!
        await expireLeaseAsync();

        // Worker 2 reclaims lease with incremented ProcessingEpoch = 2!
        InboxProcessingClaim c2 = await store.TryBeginProcessingAsync(consumerId, crashEvt, leaseDuration, ct);
        Assert.Equal(InboxClaimOutcome.Acquired, c2.Outcome);
        Assert.Equal(2L, c2.ProcessingEpoch);

        // Stale Worker 1 (epoch 1) CANNOT abort or complete Worker 2's active lease!
        Assert.False(await store.TryAbortProcessingAsync(consumerId, crashEvt, processingEpoch: 1, ct));
        Assert.False(await store.CompleteProcessingAsync(consumerId, crashEvt, processingEpoch: 1, ct));

        // Worker 2 (epoch 2) completes cleanly!
        Assert.True(await store.CompleteProcessingAsync(consumerId, crashEvt, processingEpoch: 2, ct));
        Assert.True(await store.HasProcessedAsync(consumerId, crashEvt, ct));

        // Subsequent redelivery sees AlreadyCompleted!
        InboxProcessingClaim cAfter = await store.TryBeginProcessingAsync(consumerId, crashEvt, leaseDuration, ct);
        Assert.Equal(InboxClaimOutcome.AlreadyCompleted, cAfter.Outcome);

        // 3. End-to-end InboxProcessor: handler failure -> fenced abort -> retry succeeds -> duplicate skipped!
        InboxProcessor processor = new(store, leaseDuration);
        EventId procEvt = new(44003);
        int sideEffects = 0;

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            processor.ProcessAsync(consumerId, procEvt, _ => throw new InvalidOperationException("transient boom"), ct).AsTask());
        Assert.False(await store.HasProcessedAsync(consumerId, procEvt, ct));

        Assert.True(await processor.ProcessAsync(consumerId, procEvt, _ =>
        {
            sideEffects++;
            return ValueTask.CompletedTask;
        }, ct));
        Assert.False(await processor.ProcessAsync(consumerId, procEvt, _ =>
        {
            sideEffects++;
            return ValueTask.CompletedTask;
        }, ct));
        Assert.Equal(1, sideEffects);
        Assert.Equal(1, processor.ProcessedCount);
        Assert.Equal(1, processor.DeduplicatedCount);

        // 4. U3-06: TryExecuteIdempotentAsync MUST NOT silently treat status=0 (in-flight or crashed) as AlreadyCompleted!
        EventId crashedDirectEvt = new(44004);
        InboxProcessingClaim activeDirect = await store.TryBeginProcessingAsync(consumerId, crashedDirectEvt, leaseDuration, ct);
        Assert.Equal(InboxClaimOutcome.Acquired, activeDirect.Outcome);

        // While active lease is unexpired -> throws transient InboxLeaseConflictException (NOT false / NOT InvalidOperationException)!
        await Assert.ThrowsAsync<InboxLeaseConflictException>(() =>
            store.TryExecuteIdempotentAsync(consumerId, crashedDirectEvt, _ => ValueTask.CompletedTask, ct).AsTask());
        await Assert.ThrowsAsync<InboxLeaseConflictException>(() =>
            processor.ProcessAsync(consumerId, crashedDirectEvt, _ => ValueTask.CompletedTask, ct).AsTask());

        // After lease expires (simulating crashed worker with status=0) -> TryExecuteIdempotentAsync reclaims and executes ONCE!
        await expireLeaseAsync();
        int reclaimedRuns = 0;
        Assert.True(await store.TryExecuteIdempotentAsync(consumerId, crashedDirectEvt, _ =>
        {
            reclaimedRuns++;
            return ValueTask.CompletedTask;
        }, ct));
        Assert.Equal(1, reclaimedRuns);
        Assert.True(await store.HasProcessedAsync(consumerId, crashedDirectEvt, ct));
        Assert.False(await store.TryExecuteIdempotentAsync(consumerId, crashedDirectEvt, _ =>
        {
            reclaimedRuns++;
            return ValueTask.CompletedTask;
        }, ct));
        Assert.Equal(1, reclaimedRuns);
    }

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch
        {
        }
    }

    private sealed class MutableTimeProvider(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed class SpySimpleInboxStore : IInboxStore
    {
        private readonly ConcurrentDictionary<(string Consumer, long EventId), byte> _seen = new();
        private int _executedCount;
        public int ExecutedCount => Volatile.Read(ref _executedCount);

        public ValueTask<bool> HasProcessedAsync(string consumerId, Maguire.Abstractions.Identifiers.EventId eventId, CancellationToken ct = default) =>
            ValueTask.FromResult(_seen.ContainsKey((consumerId, eventId.Value)));

        public async ValueTask<bool> TryExecuteIdempotentAsync(string consumerId, Maguire.Abstractions.Identifiers.EventId eventId, Func<CancellationToken, ValueTask> handler, CancellationToken ct = default)
        {
            if (!_seen.TryAdd((consumerId, eventId.Value), 0))
            {
                return false;
            }

            Interlocked.Increment(ref _executedCount);
            await handler(ct).ConfigureAwait(false);
            return true;
        }
    }

    /// <summary>
    /// Minimal Kestrel HTTP S3 loopback wire server verifying genuine AWS SigV4 Authorization headers,
    /// PutObject (with If-None-Match: *), HeadObject, GetObject (+ Range), DeleteObject, ListObjectsV2
    /// (with Delimiter="/"), and paginated Multipart Uploads + 503 throttling.
    /// </summary>
    private sealed class LoopbackSigV4S3Server : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly ConcurrentDictionary<string, StoredObj> _objects = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, ActiveMp> _multiparts = new(StringComparer.Ordinal);
        private readonly Lock _condLock = new();
        private long _totalRequests;
        private long _sigV4Requests;

        private LoopbackSigV4S3Server(WebApplication app, Uri baseAddress)
        {
            _app = app;
            BaseAddress = baseAddress;
        }

        public Uri BaseAddress { get; }
        public long TotalRequests => Volatile.Read(ref _totalRequests);
        public long SigV4AuthorizedRequests => Volatile.Read(ref _sigV4Requests);
        public bool ForceThrottle503 { get; set; }
        public int MaxUploadsPageSize { get; set; } = 1000;

        public void BackdateObject(string key, DateTimeOffset lastModifiedUtc)
        {
            if (_objects.TryGetValue(key, out StoredObj? cur))
            {
                _objects[key] = cur with { LastModifiedUtc = lastModifiedUtc.ToUniversalTime() };
            }
        }

        public void BackdateMultipart(string uploadId, DateTimeOffset initiatedUtc)
        {
            if (_multiparts.TryGetValue(uploadId, out ActiveMp? mp))
            {
                mp.InitiatedUtc = initiatedUtc.ToUniversalTime();
            }
        }

        public static async Task<LoopbackSigV4S3Server> StartAsync()
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            WebApplication app = builder.Build();
            LoopbackSigV4S3Server? instance = null;
            app.Run(ctx => instance!.HandleAsync(ctx));
            await app.StartAsync().ConfigureAwait(false);
            AspNetServer server = app.Services.GetRequiredService<AspNetServer>();
            string addr = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            instance = new LoopbackSigV4S3Server(app, new Uri(addr, UriKind.Absolute));
            return instance;
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync().ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }

        private async Task HandleAsync(HttpContext ctx)
        {
            Interlocked.Increment(ref _totalRequests);
            string auth = ctx.Request.Headers.Authorization.FirstOrDefault() ?? string.Empty;
            if (IsValidStructuredSigV4Authorization(auth))
            {
                Interlocked.Increment(ref _sigV4Requests);
            }

            if (ForceThrottle503)
            {
                await WriteErrorAsync(ctx, 503, "SlowDown", "Please reduce your request rate.").ConfigureAwait(false);
                return;
            }

            string rawPath = (ctx.Request.Path.Value ?? "/").TrimStart('/');
            int slash = rawPath.IndexOf('/');
            string bucket = slash >= 0 ? rawPath[..slash] : rawPath;
            string key = slash >= 0 ? Uri.UnescapeDataString(rawPath[(slash + 1)..]) : string.Empty;
            string method = ctx.Request.Method;
            IQueryCollection query = ctx.Request.Query;

            if (HttpMethods.IsGet(method) && string.IsNullOrEmpty(key) && query.ContainsKey("uploads"))
            {
                await HandleListMultipartsAsync(ctx, bucket, query["prefix"].FirstOrDefault() ?? string.Empty).ConfigureAwait(false);
                return;
            }

            if (HttpMethods.IsGet(method) && string.IsNullOrEmpty(key) && query.ContainsKey("list-type"))
            {
                await HandleListObjectsV2Async(ctx, bucket, query["prefix"].FirstOrDefault() ?? string.Empty).ConfigureAwait(false);
                return;
            }

            if (HttpMethods.IsPost(method) && query.ContainsKey("uploads"))
            {
                string uploadId = $"mp-{Guid.NewGuid():N}";
                _multiparts[uploadId] = new ActiveMp(uploadId, key);
                XElement xml = new("InitiateMultipartUploadResult", new XElement("Bucket", bucket), new XElement("Key", key), new XElement("UploadId", uploadId));
                ctx.Response.StatusCode = 200;
                ctx.Response.ContentType = "application/xml";
                await ctx.Response.WriteAsync(xml.ToString(SaveOptions.DisableFormatting)).ConfigureAwait(false);
                return;
            }

            if (HttpMethods.IsDelete(method) && query.TryGetValue("uploadId", out var abortId))
            {
                _multiparts.TryRemove(abortId.FirstOrDefault() ?? string.Empty, out _);
                ctx.Response.StatusCode = 204;
                return;
            }

            if (HttpMethods.IsPut(method))
            {
                using MemoryStream bodyMs = new();
                await ctx.Request.Body.CopyToAsync(bodyMs).ConfigureAwait(false);
                byte[] bytes = bodyMs.ToArray();
                string? ifNoneMatch = ctx.Request.Headers.IfNoneMatch.FirstOrDefault();
                string etag = $"\"{Convert.ToHexStringLower(SHA256.HashData(bytes))[..32]}\"";

                bool conflict = false;
                using (_condLock.EnterScope())
                {
                    if (string.Equals(ifNoneMatch?.Trim(), "*", StringComparison.Ordinal) && _objects.ContainsKey(key))
                    {
                        conflict = true;
                    }
                    else
                    {
                        _objects[key] = new StoredObj(bytes, ctx.Request.ContentType ?? "application/octet-stream", etag, DateTimeOffset.UtcNow);
                    }
                }

                if (conflict)
                {
                    await WriteErrorAsync(ctx, 412, "PreconditionFailed", "Object already exists.").ConfigureAwait(false);
                    return;
                }

                ctx.Response.StatusCode = 200;
                ctx.Response.Headers.ETag = etag;
                return;
            }

            if (HttpMethods.IsHead(method))
            {
                if (!_objects.TryGetValue(key, out StoredObj? obj))
                {
                    ctx.Response.StatusCode = 404;
                    return;
                }

                ctx.Response.StatusCode = 200;
                ctx.Response.ContentType = obj.ContentType;
                ctx.Response.ContentLength = obj.Bytes.Length;
                ctx.Response.Headers.ETag = obj.ETag;
                ctx.Response.Headers.LastModified = obj.LastModifiedUtc.ToString("R", CultureInfo.InvariantCulture);
                return;
            }

            if (HttpMethods.IsGet(method))
            {
                if (!_objects.TryGetValue(key, out StoredObj? obj))
                {
                    await WriteErrorAsync(ctx, 404, "NoSuchKey", "Key does not exist.").ConfigureAwait(false);
                    return;
                }

                ctx.Response.ContentType = obj.ContentType;
                ctx.Response.Headers.ETag = obj.ETag;
                string? rangeHdr = ctx.Request.Headers.Range.FirstOrDefault();
                if (!string.IsNullOrWhiteSpace(rangeHdr) && rangeHdr.StartsWith("bytes=", StringComparison.OrdinalIgnoreCase))
                {
                    string[] parts = rangeHdr["bytes=".Length..].Split('-');
                    int start = int.Parse(parts[0], CultureInfo.InvariantCulture);
                    int end = Math.Min(obj.Bytes.Length - 1, int.Parse(parts[1], CultureInfo.InvariantCulture));
                    int len = end - start + 1;
                    ctx.Response.StatusCode = 206;
                    ctx.Response.Headers["Content-Range"] = $"bytes {start}-{end}/{obj.Bytes.Length}";
                    ctx.Response.ContentLength = len;
                    await ctx.Response.Body.WriteAsync(obj.Bytes.AsMemory(start, len)).ConfigureAwait(false);
                    return;
                }

                ctx.Response.StatusCode = 200;
                ctx.Response.ContentLength = obj.Bytes.Length;
                await ctx.Response.Body.WriteAsync(obj.Bytes).ConfigureAwait(false);
                return;
            }

            if (HttpMethods.IsDelete(method))
            {
                _objects.TryRemove(key, out _);
                ctx.Response.StatusCode = 204;
                return;
            }

            ctx.Response.StatusCode = 405;
        }

        private async Task HandleListMultipartsAsync(HttpContext ctx, string bucket, string prefix)
        {
            string keyMarker = ctx.Request.Query["key-marker"].FirstOrDefault() ?? string.Empty;
            string uploadIdMarker = ctx.Request.Query["upload-id-marker"].FirstOrDefault() ?? string.Empty;
            int reqMax = int.TryParse(ctx.Request.Query["max-uploads"].FirstOrDefault(), NumberStyles.None, CultureInfo.InvariantCulture, out int m) && m > 0 ? m : 1000;
            int limit = Math.Min(reqMax, MaxUploadsPageSize);

            List<ActiveMp> ordered = _multiparts.Values
                .Where(u => u.Key.StartsWith(prefix, StringComparison.Ordinal))
                .OrderBy(static u => u.Key, StringComparer.Ordinal)
                .ThenBy(static u => u.UploadId, StringComparer.Ordinal)
                .Where(u =>
                    string.IsNullOrEmpty(keyMarker) ||
                    string.CompareOrdinal(u.Key, keyMarker) > 0 ||
                    (string.Equals(u.Key, keyMarker, StringComparison.Ordinal) && string.CompareOrdinal(u.UploadId, uploadIdMarker) > 0))
                .ToList();

            bool truncated = ordered.Count > limit;
            List<ActiveMp> page = ordered.Take(limit).ToList();
            XNamespace ns = "http://s3.amazonaws.com/doc/2006-03-01/";
            XElement root = new(
                ns + "ListMultipartUploadsResult",
                new XElement(ns + "Bucket", bucket),
                new XElement(ns + "Prefix", prefix),
                new XElement(ns + "IsTruncated", truncated ? "true" : "false"));
            if (truncated && page.Count > 0)
            {
                root.Add(new XElement(ns + "NextKeyMarker", page[^1].Key));
                root.Add(new XElement(ns + "NextUploadIdMarker", page[^1].UploadId));
            }

            foreach (ActiveMp u in page)
            {
                root.Add(new XElement(
                    ns + "Upload",
                    new XElement(ns + "Key", u.Key),
                    new XElement(ns + "UploadId", u.UploadId),
                    new XElement(ns + "Initiated", u.InitiatedUtc.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture))));
            }

            ctx.Response.StatusCode = 200;
            ctx.Response.ContentType = "application/xml";
            await ctx.Response.WriteAsync(root.ToString(SaveOptions.DisableFormatting)).ConfigureAwait(false);
        }

        private async Task HandleListObjectsV2Async(HttpContext ctx, string bucket, string prefix)
        {
            string? delimiter = ctx.Request.Query["delimiter"].FirstOrDefault();
            List<KeyValuePair<string, StoredObj>> matching = _objects
                .Where(kvp => kvp.Key.StartsWith(prefix, StringComparison.Ordinal))
                .OrderBy(static kvp => kvp.Key, StringComparer.Ordinal)
                .ToList();

            XNamespace ns = "http://s3.amazonaws.com/doc/2006-03-01/";
            SortedSet<string> commonPrefixes = new(StringComparer.Ordinal);
            List<KeyValuePair<string, StoredObj>> direct = [];

            if (!string.IsNullOrEmpty(delimiter))
            {
                foreach (KeyValuePair<string, StoredObj> kvp in matching)
                {
                    string rest = kvp.Key[prefix.Length..];
                    int idx = rest.IndexOf(delimiter, StringComparison.Ordinal);
                    if (idx >= 0)
                    {
                        commonPrefixes.Add(prefix + rest[..(idx + delimiter.Length)]);
                    }
                    else
                    {
                        direct.Add(kvp);
                    }
                }
            }
            else
            {
                direct.AddRange(matching);
            }

            XElement root = new(
                ns + "ListBucketResult",
                new XElement(ns + "Name", bucket),
                new XElement(ns + "Prefix", prefix),
                new XElement(ns + "KeyCount", direct.Count + commonPrefixes.Count),
                new XElement(ns + "MaxKeys", 1000),
                new XElement(ns + "IsTruncated", "false"));

            foreach (KeyValuePair<string, StoredObj> kvp in direct)
            {
                root.Add(new XElement(
                    ns + "Contents",
                    new XElement(ns + "Key", kvp.Key),
                    new XElement(ns + "LastModified", kvp.Value.LastModifiedUtc.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture)),
                    new XElement(ns + "ETag", kvp.Value.ETag),
                    new XElement(ns + "Size", kvp.Value.Bytes.Length)));
            }

            foreach (string cp in commonPrefixes)
            {
                root.Add(new XElement(ns + "CommonPrefixes", new XElement(ns + "Prefix", cp)));
            }

            ctx.Response.StatusCode = 200;
            ctx.Response.ContentType = "application/xml";
            await ctx.Response.WriteAsync(root.ToString(SaveOptions.DisableFormatting)).ConfigureAwait(false);
        }

        private static async Task WriteErrorAsync(HttpContext ctx, int status, string code, string message)
        {
            XElement xml = new("Error", new XElement("Code", code), new XElement("Message", message));
            ctx.Response.StatusCode = status;
            ctx.Response.ContentType = "application/xml";
            await ctx.Response.WriteAsync(xml.ToString(SaveOptions.DisableFormatting)).ConfigureAwait(false);
        }

        private static bool IsValidStructuredSigV4Authorization(string authHeader)
        {
            if (!authHeader.StartsWith("AWS4-HMAC-SHA256 ", StringComparison.Ordinal))
            {
                return false;
            }

            string payload = authHeader["AWS4-HMAC-SHA256 ".Length..];
            string? credential = null;
            string? signedHeaders = null;
            string? signature = null;
            foreach (string part in payload.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries))
            {
                if (part.StartsWith("Credential=", StringComparison.Ordinal))
                {
                    credential = part["Credential=".Length..];
                }
                else if (part.StartsWith("SignedHeaders=", StringComparison.Ordinal))
                {
                    signedHeaders = part["SignedHeaders=".Length..];
                }
                else if (part.StartsWith("Signature=", StringComparison.Ordinal))
                {
                    signature = part["Signature=".Length..];
                }
            }

            if (string.IsNullOrWhiteSpace(credential) ||
                string.IsNullOrWhiteSpace(signedHeaders) ||
                signature is null ||
                signature.Length != 64)
            {
                return false;
            }

            string[] credParts = credential.Split('/');
            if (credParts.Length != 5 ||
                credParts[0] != "AKIAU3TESTKEY" ||
                credParts[2] != "us-east-1" ||
                credParts[3] != "s3" ||
                credParts[4] != "aws4_request")
            {
                return false;
            }

            foreach (char c in signature)
            {
                if (!((c is >= '0' and <= '9') || (c is >= 'a' and <= 'f')))
                {
                    return false;
                }
            }

            return true;
        }

        private sealed record StoredObj(byte[] Bytes, string ContentType, string ETag, DateTimeOffset LastModifiedUtc);

        private sealed class ActiveMp(string uploadId, string key)
        {
            public string UploadId => uploadId;
            public string Key => key;
            public DateTimeOffset InitiatedUtc { get; set; } = DateTimeOffset.UtcNow;
        }
    }
}
