using Maguire.Abstractions.Ports;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Microsoft.Data.Sqlite;
using Npgsql;

namespace Maguire.Tests.Integration.Persistence;

public enum StoreBackend
{
    Sqlite = 0,
    PostgreSql = 1,
}

public sealed class FrontierStoreFixture : IAsyncDisposable
{
    private readonly StoreBackend _backend;
    private readonly string _connectionString;
    private readonly string? _sqliteTempDir;
    private readonly string? _pgAdminConnectionString;
    private readonly string? _pgDatabaseName;
    private SqliteFrontierStore? _sqliteStore;
    private PostgresFrontierStore? _postgresStore;
    private SqliteFrontierStoreOptions? _sqliteOptions;
    private PostgresFrontierStoreOptions? _postgresOptions;

    private FrontierStoreFixture(
        StoreBackend backend,
        string connectionString,
        string? sqliteTempDir,
        string? pgAdminConnectionString,
        string? pgDatabaseName)
    {
        _backend = backend;
        _connectionString = connectionString;
        _sqliteTempDir = sqliteTempDir;
        _pgAdminConnectionString = pgAdminConnectionString;
        _pgDatabaseName = pgDatabaseName;
    }

    public StoreBackend Backend => _backend;
    public string ConnectionString => _connectionString;

    public IFrontierStore FrontierStore => _backend == StoreBackend.Sqlite
        ? _sqliteStore!
        : _postgresStore!;

    public IRunStore RunStore => _backend == StoreBackend.Sqlite
        ? _sqliteStore!
        : _postgresStore!;

    public IIdBlockStore IdBlockStore => _backend == StoreBackend.Sqlite
        ? _sqliteStore!
        : _postgresStore!;

    public static async ValueTask<FrontierStoreFixture> CreateAsync(StoreBackend backend, CancellationToken ct = default)
    {
        if (backend == StoreBackend.Sqlite)
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_sqlite_{Guid.NewGuid():N}"[..27]);
            Directory.CreateDirectory(tempDir);
            string dbPath = Path.Combine(tempDir, "frontier.db");
            string connStr = $"Data Source={dbPath};Mode=ReadWriteCreate";

            FrontierStoreFixture fixture = new(backend, connStr, tempDir, null, null);
            await fixture.OpenStoreAsync(ct).ConfigureAwait(false);
            return fixture;
        }
        else
        {
            string adminConnRaw = await TestPostgresServer.GetAdminConnectionStringAsync(ct).ConfigureAwait(false);
            string adminConn = new NpgsqlConnectionStringBuilder(adminConnRaw) { Pooling = false }.ConnectionString;
            string dbName = $"maguire_test_{Guid.NewGuid():N}"[..25];

            await using (NpgsqlConnection admin = new(adminConn))
            {
                await admin.OpenAsync(ct).ConfigureAwait(false);
                await using NpgsqlCommand createDb = new($"""CREATE DATABASE "{dbName}";""", admin);
                await createDb.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            NpgsqlConnectionStringBuilder csb = new(adminConnRaw)
            {
                Database = dbName,
                MaxPoolSize = 8,
                ConnectionIdleLifetime = 15,
            };

            FrontierStoreFixture fixture = new(backend, csb.ConnectionString, null, adminConn, dbName);
            await fixture.OpenStoreAsync(ct).ConfigureAwait(false);
            return fixture;
        }
    }

    public async ValueTask OpenStoreAsync(CancellationToken ct = default)
    {
        if (_backend == StoreBackend.Sqlite)
        {
            _sqliteOptions = new SqliteFrontierStoreOptions();
            _sqliteStore = new SqliteFrontierStore(_connectionString, _sqliteOptions);
            await _sqliteStore.InitializeAsync(ct).ConfigureAwait(false);
        }
        else
        {
            _postgresOptions = new PostgresFrontierStoreOptions();
            _postgresStore = new PostgresFrontierStore(_connectionString, _postgresOptions);
            await _postgresStore.InitializeAsync(ct).ConfigureAwait(false);
        }
    }

    public async ValueTask ReopenAsync(CancellationToken ct = default)
    {
        if (_sqliteStore is not null)
        {
            await _sqliteStore.DisposeAsync().ConfigureAwait(false);
            _sqliteStore = null;
        }

        if (_postgresStore is not null)
        {
            await _postgresStore.DisposeAsync().ConfigureAwait(false);
            _postgresStore = null;
        }

        await OpenStoreAsync(ct).ConfigureAwait(false);
    }

    public void SetBeforeCommitHook(Func<string, ValueTask>? hook)
    {
        if (_backend == StoreBackend.Sqlite && _sqliteOptions is not null)
        {
            _sqliteOptions.BeforeCommitHook = hook;
        }
        else if (_backend == StoreBackend.PostgreSql && _postgresOptions is not null)
        {
            _postgresOptions.BeforeCommitHook = hook;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_sqliteStore is not null)
        {
            await _sqliteStore.DisposeAsync().ConfigureAwait(false);
            _sqliteStore = null;
        }

        if (_postgresStore is not null)
        {
            await _postgresStore.DisposeAsync().ConfigureAwait(false);
            _postgresStore = null;
        }

        if (_sqliteTempDir is not null && Directory.Exists(_sqliteTempDir))
        {
            using (SqliteConnection poolConn = new(_connectionString))
            {
                SqliteConnection.ClearPool(poolConn);
            }

            try
            {
                Directory.Delete(_sqliteTempDir, recursive: true);
            }
            catch
            {
            }
        }

        if (_pgAdminConnectionString is not null && _pgDatabaseName is not null)
        {
            await using NpgsqlConnection admin = new(_pgAdminConnectionString);
            await admin.OpenAsync().ConfigureAwait(false);
            await using NpgsqlCommand dropDb = new($"""DROP DATABASE IF EXISTS "{_pgDatabaseName}" WITH (FORCE);""", admin);
            await dropDb.ExecuteNonQueryAsync().ConfigureAwait(false);
        }
    }
}
