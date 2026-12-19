using System.Diagnostics;
using System.Globalization;
using DotNet.Testcontainers.Builders;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

[assembly: AssemblyFixture(typeof(Maguire.Tests.Integration.Persistence.TestPostgresServerAssemblyFixture))]

namespace Maguire.Tests.Integration.Persistence;

/// <summary>
/// Resolves a PostgreSQL 16 admin connection string for integration tests:
/// 1. Honors <c>MAGUIRE_TEST_PG_ADMIN_CONN</c> if set.
/// 2. Probes local <c>127.0.0.1:5432</c> with default developer credentials.
/// 3. Otherwise starts ONE shared ephemeral Docker <c>postgres:16-alpine</c> container
///    labeled <c>maguire.test=true</c> (via Testcontainers, with WSL2 docker CLI fallback)
///    and disposes it deterministically on assembly exit.
/// </summary>
public static class TestPostgresServer
{
    private const string ImageName = "postgres:16-alpine";
    private const string DefaultLocalAdminConn = "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
    private const string ContainerDb = "postgres";
    private const string ContainerUser = "postgres";
    private const string ContainerPassword = "maguire_test_pw";

    private static readonly SemaphoreSlim InitGate = new(1, 1);
    private static string? _resolvedAdminConn;
    private static PostgreSqlContainer? _container;
    private static string? _cliContainerId;
    private static int _cleanupHookRegistered;

    public static async ValueTask<string> GetAdminConnectionStringAsync(CancellationToken ct = default)
    {
        string? envOverride = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN");
        if (!string.IsNullOrWhiteSpace(envOverride))
        {
            return envOverride.Trim();
        }

        string? cached = Volatile.Read(ref _resolvedAdminConn);
        if (cached is not null)
        {
            return cached;
        }

        await InitGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            cached = Volatile.Read(ref _resolvedAdminConn);
            if (cached is not null)
            {
                return cached;
            }

            if (await CanOpenLocalPostgresAsync(DefaultLocalAdminConn, ct).ConfigureAwait(false))
            {
                Volatile.Write(ref _resolvedAdminConn, DefaultLocalAdminConn);
                return DefaultLocalAdminConn;
            }

            RegisterProcessExitFallback();
            string containerConn = await StartSharedContainerAsync(ct).ConfigureAwait(false);
            Volatile.Write(ref _resolvedAdminConn, containerConn);
            return containerConn;
        }
        finally
        {
            InitGate.Release();
        }
    }

    public static async ValueTask DisposeSharedContainerAsync()
    {
        NpgsqlConnection.ClearAllPools();

        PostgreSqlContainer? container = Interlocked.Exchange(ref _container, null);
        if (container is not null)
        {
            try
            {
                await container.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
            }
        }

        string? cliId = Interlocked.Exchange(ref _cliContainerId, null);
        if (!string.IsNullOrEmpty(cliId))
        {
            try
            {
                await RunDockerCliAsync(["rm", "-f", cliId]).ConfigureAwait(false);
            }
            catch
            {
            }
        }

        Volatile.Write(ref _resolvedAdminConn, null);
    }

    private static void RegisterProcessExitFallback()
    {
        if (Interlocked.Exchange(ref _cleanupHookRegistered, 1) == 0)
        {
            AppDomain.CurrentDomain.ProcessExit += static (_, _) =>
            {
                try
                {
                    DisposeSharedContainerAsync().AsTask().GetAwaiter().GetResult();
                }
                catch
                {
                }
            };
        }
    }

    private static async ValueTask<bool> CanOpenLocalPostgresAsync(string connStr, CancellationToken ct)
    {
        try
        {
            string probeConn = new NpgsqlConnectionStringBuilder(connStr)
            {
                Pooling = false,
                Timeout = 2,
                CommandTimeout = 2,
            }.ConnectionString;

            await using NpgsqlConnection conn = new(probeConn);
            await conn.OpenAsync(ct).ConfigureAwait(false);
            await using NpgsqlCommand cmd = new("SELECT 1;", conn);
            _ = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch
        {
            return false;
        }
    }

    private static async Task<string> StartSharedContainerAsync(CancellationToken ct)
    {
        try
        {
            PostgreSqlContainer container = new PostgreSqlBuilder(ImageName)
                .WithDatabase(ContainerDb)
                .WithUsername(ContainerUser)
                .WithPassword(ContainerPassword)
                .WithLabel("maguire.test", "true")
                .WithCommand("-c", "max_connections=300", "-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "full_page_writes=off")
                .Build();

            _container = container;
            await container.StartAsync(ct).ConfigureAwait(false);
            string connStr = container.GetConnectionString();
            await VerifyPostgresReadyAsync(connStr, ct).ConfigureAwait(false);
            return connStr;
        }
        catch (DockerUnavailableException)
        {
            PostgreSqlContainer? failed = Interlocked.Exchange(ref _container, null);
            if (failed is not null)
            {
                try
                {
                    await failed.DisposeAsync().ConfigureAwait(false);
                }
                catch
                {
                }
            }

            (string containerId, string connStr) = await StartContainerViaDockerCliAsync(ct).ConfigureAwait(false);
            _cliContainerId = containerId;
            return connStr;
        }
        catch
        {
            await DisposeSharedContainerAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static async Task VerifyPostgresReadyAsync(string connStr, CancellationToken ct)
    {
        string probe = new NpgsqlConnectionStringBuilder(connStr) { Pooling = false, Timeout = 5 }.ConnectionString;
        await using NpgsqlConnection conn = new(probe);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("SELECT 1;", conn);
        _ = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
    }

    private static async Task<(string ContainerId, string ConnectionString)> StartContainerViaDockerCliAsync(CancellationToken ct)
    {
        string runOut = await RunDockerCliAsync([
            "run", "-d", "--rm",
            "-p", "127.0.0.1:0:5432",
            "-e", $"POSTGRES_DB={ContainerDb}",
            "-e", $"POSTGRES_USER={ContainerUser}",
            "-e", $"POSTGRES_PASSWORD={ContainerPassword}",
            "--label", "maguire.test=true",
            ImageName,
            "-c", "max_connections=300",
            "-c", "fsync=off",
            "-c", "synchronous_commit=off",
            "-c", "full_page_writes=off",
        ]).ConfigureAwait(false);

        string containerId = runOut.Trim();
        if (string.IsNullOrWhiteSpace(containerId))
        {
            throw new InvalidOperationException("Failed to start ephemeral postgres:16-alpine container via docker CLI.");
        }

        try
        {
            string portOut = await RunDockerCliAsync(["port", containerId, "5432/tcp"]).ConfigureAwait(false);
            string firstLine = portOut.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).FirstOrDefault() ?? string.Empty;
            int colonIdx = firstLine.LastIndexOf(':');
            if (colonIdx < 0 || !int.TryParse(firstLine[(colonIdx + 1)..], NumberStyles.Integer, CultureInfo.InvariantCulture, out int hostPort) || hostPort <= 0)
            {
                throw new InvalidOperationException($"Unable to parse bound port from 'docker port {containerId} 5432/tcp': '{portOut.Trim()}'.");
            }

            string connStr = $"Host=127.0.0.1;Port={hostPort};Database={ContainerDb};Username={ContainerUser};Password={ContainerPassword};Pooling=true";
            string probeConnStr = $"Host=127.0.0.1;Port={hostPort};Database={ContainerDb};Username={ContainerUser};Password={ContainerPassword};Pooling=false;Timeout=5";

            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(90);
            Exception? lastError = null;
            int consecutiveOk = 0;
            while (DateTimeOffset.UtcNow < deadline)
            {
                ct.ThrowIfCancellationRequested();
                try
                {
                    await using NpgsqlConnection conn = new(probeConnStr);
                    await conn.OpenAsync(ct).ConfigureAwait(false);
                    await using NpgsqlCommand cmd = new("SELECT 1;", conn);
                    _ = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                    consecutiveOk++;
                    if (consecutiveOk >= 2)
                    {
                        return (containerId, connStr);
                    }

                    await Task.Delay(200, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    consecutiveOk = 0;
                    lastError = ex;
                    await Task.Delay(250, ct).ConfigureAwait(false);
                }
            }

            throw new TimeoutException($"PostgreSQL container '{containerId}' on port {hostPort} did not become ready within 90s.", lastError);
        }
        catch
        {
            try
            {
                await RunDockerCliAsync(["rm", "-f", containerId]).ConfigureAwait(false);
            }
            catch
            {
            }

            throw;
        }
    }

    private static ProcessStartInfo CreateDockerProcessStartInfo(string[] args)
    {
        if (!OperatingSystem.IsWindows())
        {
            ProcessStartInfo unixPsi = new("docker")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            foreach (string arg in args)
            {
                unixPsi.ArgumentList.Add(arg);
            }

            return unixPsi;
        }

        string? dockerExe = FindExecutableOnPath("docker.exe");
        if (dockerExe is not null)
        {
            ProcessStartInfo exePsi = new(dockerExe)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            foreach (string arg in args)
            {
                exePsi.ArgumentList.Add(arg);
            }

            return exePsi;
        }

        if (FindExecutableOnPath("docker.cmd") is not null || FindExecutableOnPath("docker.bat") is not null)
        {
            ProcessStartInfo cmdPsi = new(Environment.GetEnvironmentVariable("ComSpec") ?? "cmd.exe")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            cmdPsi.ArgumentList.Add("/d");
            cmdPsi.ArgumentList.Add("/c");
            cmdPsi.ArgumentList.Add("docker");
            foreach (string arg in args)
            {
                cmdPsi.ArgumentList.Add(arg);
            }

            return cmdPsi;
        }

        ProcessStartInfo wslPsi = new("wsl.exe")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        wslPsi.ArgumentList.Add("--");
        wslPsi.ArgumentList.Add("docker");
        foreach (string arg in args)
        {
            wslPsi.ArgumentList.Add(arg);
        }

        return wslPsi;
    }

    private static string? FindExecutableOnPath(string fileName)
    {
        string? pathEnv = Environment.GetEnvironmentVariable("PATH");
        if (string.IsNullOrWhiteSpace(pathEnv))
        {
            return null;
        }

        foreach (string dir in pathEnv.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            try
            {
                string candidate = Path.Combine(dir.Trim('"'), fileName);
                if (File.Exists(candidate))
                {
                    return candidate;
                }
            }
            catch
            {
            }
        }

        return null;
    }

    private static async Task<string> RunDockerCliAsync(string[] args)
    {
        ProcessStartInfo psi = CreateDockerProcessStartInfo(args);

        using Process proc = Process.Start(psi)
            ?? throw new InvalidOperationException("Failed to start docker CLI process.");
        Task<string> stdoutTask = proc.StandardOutput.ReadToEndAsync();
        Task<string> stderrTask = proc.StandardError.ReadToEndAsync();
        await proc.WaitForExitAsync().ConfigureAwait(false);
        string stdout = await stdoutTask.ConfigureAwait(false);
        string stderr = await stderrTask.ConfigureAwait(false);
        if (proc.ExitCode != 0)
        {
            throw new InvalidOperationException($"docker {string.Join(' ', args)} failed ({proc.ExitCode}): {stderr.Trim()}");
        }

        return stdout;
    }
}

/// <summary>
/// xUnit v3 assembly fixture ensuring the shared ephemeral Docker PostgreSQL container is stopped and removed on assembly exit.
/// </summary>
public sealed class TestPostgresServerAssemblyFixture : IAsyncDisposable
{
    public ValueTask DisposeAsync() => TestPostgresServer.DisposeSharedContainerAsync();
}
