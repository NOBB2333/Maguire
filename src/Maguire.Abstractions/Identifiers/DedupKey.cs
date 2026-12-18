namespace Maguire.Abstractions.Identifiers;

/// <summary>
/// Scope boundary for task deduplication.
/// </summary>
public enum DedupScopeKind
{
    /// <summary>
    /// Deduplication applies within a single Run.
    /// </summary>
    Run = 1,

    /// <summary>
    /// Deduplication applies across Runs of the same Spider within the tenant and authorization scope.
    /// </summary>
    Spider = 2,

    /// <summary>
    /// Deduplication applies within an explicit declared cross-run scope identifier.
    /// </summary>
    CrossRun = 3,
}

/// <summary>
/// Isolates deduplication keys by tenant, scope kind, scope identifier, data source, authorization scope, and task kind.
/// </summary>
public sealed record DedupScope
{
    /// <summary>
    /// Initializes a new <see cref="DedupScope"/>.
    /// </summary>
    /// <param name="tenantId">The owning tenant identifier.</param>
    /// <param name="kind">The deduplication scope kind.</param>
    /// <param name="scopeId">The concrete scope identifier (e.g., RunId or cross-run scope name).</param>
    /// <param name="sourceId">The target source identifier.</param>
    /// <param name="authorizationScope">The authorization/session isolation scope.</param>
    /// <param name="taskKind">The canonical task kind or operation/handler identifier.</param>
    public DedupScope(
        TenantId tenantId,
        DedupScopeKind kind,
        string scopeId,
        string sourceId,
        string authorizationScope,
        string taskKind)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be valid.", nameof(tenantId));
        }

        if (!Enum.IsDefined(kind))
        {
            throw new ArgumentOutOfRangeException(nameof(kind));
        }

        TenantId = tenantId;
        Kind = kind;
        ScopeId = ScopedStringIdHelper.ValidateAndTrim(scopeId, nameof(scopeId));
        SourceId = ScopedStringIdHelper.ValidateAndTrim(sourceId, nameof(sourceId));
        AuthorizationScope = ScopedStringIdHelper.ValidateAndTrim(authorizationScope, nameof(authorizationScope));
        TaskKind = ScopedStringIdHelper.ValidateAndTrim(taskKind, nameof(taskKind));
    }

    /// <summary>
    /// Gets the owning tenant identifier.
    /// </summary>
    public TenantId TenantId { get; }

    /// <summary>
    /// Gets the scope kind.
    /// </summary>
    public DedupScopeKind Kind { get; }

    /// <summary>
    /// Gets the scope identifier.
    /// </summary>
    public string ScopeId { get; }

    /// <summary>
    /// Gets the source identifier.
    /// </summary>
    public string SourceId { get; }

    /// <summary>
    /// Gets the authorization isolation scope.
    /// </summary>
    public string AuthorizationScope { get; }

    /// <summary>
    /// Gets the canonical task kind.
    /// </summary>
    public string TaskKind { get; }
}

/// <summary>
/// Exact semantic deduplication key combining <see cref="DedupScope"/>, canonical byte representation,
/// and a 128-bit routing fingerprint. Equality ALWAYS verifies full byte sequence equality (R10).
/// </summary>
public readonly struct DedupKey : IEquatable<DedupKey>
{
    /// <summary>
    /// Initializes a new <see cref="DedupKey"/>.
    /// </summary>
    /// <param name="scope">The deduplication scope.</param>
    /// <param name="canonicalKeyBytes">Non-empty canonical UTF-8/binary key bytes.</param>
    /// <param name="fingerprint">128-bit routing fingerprint.</param>
    public DedupKey(DedupScope scope, ReadOnlyMemory<byte> canonicalKeyBytes, UInt128 fingerprint)
    {
        ArgumentNullException.ThrowIfNull(scope);
        if (canonicalKeyBytes.IsEmpty)
        {
            throw new ArgumentException("Canonical key bytes cannot be empty.", nameof(canonicalKeyBytes));
        }

        Scope = scope;
        CanonicalKeyBytes = canonicalKeyBytes;
        Fingerprint = fingerprint;
    }

    /// <summary>
    /// Gets the deduplication scope.
    /// </summary>
    public DedupScope Scope { get; }

    /// <summary>
    /// Gets the canonical key bytes used for exact byte-level collision verification.
    /// </summary>
    public ReadOnlyMemory<byte> CanonicalKeyBytes { get; }

    /// <summary>
    /// Gets the 128-bit fingerprint used for bucket routing and filter acceleration.
    /// </summary>
    public UInt128 Fingerprint { get; }

    /// <summary>
    /// Compares two <see cref="DedupKey"/> instances for exact semantic equality.
    /// Never relies on <see cref="Fingerprint"/> alone.
    /// </summary>
    public bool Equals(DedupKey other)
    {
        if (Scope is null || other.Scope is null)
        {
            return Scope is null && other.Scope is null && CanonicalKeyBytes.Span.SequenceEqual(other.CanonicalKeyBytes.Span);
        }

        return Scope.Equals(other.Scope)
            && CanonicalKeyBytes.Span.SequenceEqual(other.CanonicalKeyBytes.Span);
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => obj is DedupKey other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        HashCode hash = new();
        hash.Add(Scope);
        hash.AddBytes(CanonicalKeyBytes.Span);
        return hash.ToHashCode();
    }

    /// <summary>
    /// Equality operator.
    /// </summary>
    public static bool operator ==(DedupKey left, DedupKey right) => left.Equals(right);

    /// <summary>
    /// Inequality operator.
    /// </summary>
    public static bool operator !=(DedupKey left, DedupKey right) => !left.Equals(right);
}
