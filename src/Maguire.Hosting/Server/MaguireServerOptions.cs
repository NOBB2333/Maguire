namespace Maguire.Hosting.Server;

/// <summary>
/// Hosting role mode supported by <c>Maguire.Host</c> (<c>TECHNICAL-SPEC.md</c> §12.2, §13.1).
/// </summary>
public enum MaguireHostRole
{
    /// <summary>
    /// Runs API, Coordinator, and Worker together in a single process.
    /// </summary>
    All = 0,

    /// <summary>
    /// Runs only the stateless HTTP/REST/SSE/gRPC/Metrics control API.
    /// </summary>
    Api = 1,

    /// <summary>
    /// Runs only the background coordinator loops (Trigger Engine, lease recovery, quota expiry sweep, Outbox dispatcher).
    /// </summary>
    Coordinator = 2,

    /// <summary>
    /// Runs only the plugin execution worker pool and cluster heartbeats.
    /// </summary>
    Worker = 3,
}

/// <summary>
/// Authoritative storage backend provider selected by <c>Maguire.Host</c>.
/// </summary>
public enum MaguireStorageProvider
{
    /// <summary>
    /// Embedded SQLite WAL database.
    /// </summary>
    Sqlite = 0,

    /// <summary>
    /// Authoritative PostgreSQL 16 database.
    /// </summary>
    Postgres = 1,
}

/// <summary>
/// Runtime configuration for hosting the Maguire Open Control API, Coordinator, and Worker loops.
/// </summary>
public sealed class MaguireServerOptions
{
    /// <summary>
    /// Gets or sets the active server role (defaults to <see cref="MaguireHostRole.All"/>).
    /// </summary>
    public MaguireHostRole Role { get; init; } = MaguireHostRole.All;

    /// <summary>
    /// Gets or sets the active storage provider (defaults to <see cref="MaguireStorageProvider.Sqlite"/>).
    /// </summary>
    public MaguireStorageProvider Storage { get; init; } = MaguireStorageProvider.Sqlite;

    /// <summary>
    /// Gets or sets the filesystem staging directory for installed Spider packages.
    /// </summary>
    public string PackagesRoot { get; init; } = Path.Combine(Path.GetTempPath(), "maguire_packages");

    /// <summary>
    /// Gets or sets the local object-store root directory for CAS assets (defaults to a sibling <c>assets</c> folder next to <see cref="PackagesRoot"/>).
    /// </summary>
    public string? AssetsRoot { get; init; }

    /// <summary>
    /// Gets or sets the local segment-store root directory for L3 cold frontier segments (defaults to a sibling <c>segments</c> folder next to <see cref="PackagesRoot"/>).
    /// </summary>
    public string? SegmentsRoot { get; init; }

    /// <summary>
    /// Gets or sets the logical Worker identifier.
    /// </summary>
    public string WorkerId { get; init; } = "host-worker-1";

    /// <summary>
    /// Gets or sets the optional Worker zone/rack label reported during cluster registration.
    /// </summary>
    public string? WorkerZone { get; init; }

    /// <summary>
    /// Gets or sets the monotonic Worker process incarnation.
    /// </summary>
    public long WorkerIncarnation { get; init; } = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    /// <summary>
    /// Gets or sets the bounded worker concurrency slots.
    /// </summary>
    public int WorkerConcurrency { get; init; } = 8;

    /// <summary>
    /// Gets or sets the database claim batch size.
    /// </summary>
    public int ClaimBatchSize { get; init; } = 16;

    /// <summary>
    /// Gets or sets the virtual partition count polled by workers.
    /// </summary>
    public int PartitionCount { get; init; } = 1;

    /// <summary>
    /// Gets or sets the default synchronous wait budget (in milliseconds) for <c>POST .../invoke</c>.
    /// </summary>
    public int DefaultWaitTimeoutMs { get; init; } = 5000;

    /// <summary>
    /// Gets or sets the hard server ceiling (in milliseconds) for <c>POST .../invoke</c> synchronous waiting.
    /// </summary>
    public int MaxWaitTimeoutMs { get; init; } = 30_000;

    /// <summary>
    /// Gets or sets the maximum inline JSON payload size (in bytes) returned directly by <c>/invoke</c> and <c>/invocations/{id}</c>
    /// before switching to a result reference (<c>09-OPERATION-API.md</c> §1).
    /// </summary>
    public int MaxInlineResultBytes { get; init; } = 256 * 1024;

    /// <summary>
    /// Gets or sets the allowed loopback <c>host:port</c> authorities for HTTP transport SSRF validation.
    /// </summary>
    public IReadOnlyList<string> AllowedLoopbackAuthorities { get; init; } = Array.Empty<string>();

    /// <summary>
    /// Gets or sets whether loopback webhook endpoints are allowed in test/dev deployments.
    /// </summary>
    public bool AllowInsecureLoopbackWebhooks { get; init; }

    /// <summary>
    /// Gets or sets the worker lease duration (defaults to 60 seconds).
    /// </summary>
    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Gets or sets the worker idle poll interval (defaults to 15 milliseconds).
    /// </summary>
    public TimeSpan IdlePollInterval { get; init; } = TimeSpan.FromMilliseconds(15);

    /// <summary>
    /// Gets or sets the maximum worker idle poll interval under adaptive exponential backoff (defaults to 500 milliseconds).
    /// </summary>
    public TimeSpan MaxIdlePollInterval { get; init; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Gets or sets the coordinator sweep interval (defaults to 50 milliseconds).
    /// </summary>
    public TimeSpan CoordinatorSweepInterval { get; init; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Gets or sets the maximum coordinator idle sweep interval under adaptive exponential backoff (defaults to 1000 milliseconds).
    /// </summary>
    public TimeSpan MaxCoordinatorIdleSweepInterval { get; init; } = TimeSpan.FromMilliseconds(1000);

    /// <summary>
    /// Gets or sets the optional Base64-encoded 256-bit AES-GCM master key used to encrypt tenant secrets at rest.
    /// When omitted, <c>MAGUIRE_SECRET_MASTER_KEY</c> or an ephemeral per-host CSPRNG key is used.
    /// </summary>
    public string? SecretMasterKeyBase64 { get; init; }

    /// <summary>
    /// Gets or sets whether <see cref="Maguire.Hosting.Security.AesGcmTenantSecretVault"/> must fail closed when
    /// no persistent master key is configured (<c>WP09</c>). Defaults to <see langword="false"/> for ephemeral dev/test hosts.
    /// </summary>
    public bool RequirePersistentMasterKey { get; init; }

    /// <summary>
    /// Gets or sets optional allowed filesystem root directories for <c>POST /v1/spiders</c> <c>sourcePath</c> installs
    /// and remote dev-session path deployments (<c>WP09</c>). When non-empty, <c>sourcePath</c> must reside strictly
    /// within one of these roots (or <see cref="PackagesRoot"/>) with zero symlink/reparse-point traversal.
    /// </summary>
    public IReadOnlyList<string> AllowedArtifactRoots { get; init; } = Array.Empty<string>();

    /// <summary>
    /// Gets or sets whether streaming <c>.spider</c> uploads (<c>POST /v1/packages/uploads</c>) are enabled (<c>F06</c>).
    /// Defaults to <see langword="true"/> and can be disabled for clean rollback to <c>sourcePath</c>-only installation.
    /// </summary>
    public bool EnablePackageUploads { get; init; } = true;

    /// <summary>
    /// Gets or sets the maximum compressed upload size (in bytes) accepted by <c>POST /v1/packages/uploads</c> (defaults to 64 MiB).
    /// </summary>
    public long MaxPackageUploadBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>
    /// Gets or sets the interval for asynchronous worker activity telemetry reporting (<c>F04</c>, defaults to 3 seconds).
    /// </summary>
    public TimeSpan TelemetryReportInterval { get; init; } = TimeSpan.FromSeconds(3);

    /// <summary>
    /// Gets or sets the staleness threshold after which workers without a recent heartbeat are flagged <c>isStale = true</c> (<c>F04</c>, defaults to 30 seconds).
    /// </summary>
    public TimeSpan WorkerStaleThreshold { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the unified HTTP/HTTPS exchange capture options (Schema V13).
    /// Defaults to <see cref="Maguire.Abstractions.Ports.HttpTraceCaptureLevel.Full"/>, 2 MiB max body,
    /// 180-day retention, and <c>AutoPurgeEnabled = false</c>.
    /// </summary>
    public Maguire.Abstractions.Ports.HttpTraceOptions HttpTrace { get; init; } = new();
}
