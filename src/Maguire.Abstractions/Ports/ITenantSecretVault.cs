using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Encrypted-at-rest secret envelope persisted by <see cref="ITenantSecretStore"/>.
/// Plaintext secret values are NEVER persisted to PostgreSQL or SQLite (<c>P0-3</c>, <c>ADR-0010</c>).
/// </summary>
public sealed record EncryptedTenantSecretRecord(
    TenantId TenantId,
    string SecretRef,
    string KeyId,
    byte[] Nonce,
    byte[] Tag,
    byte[] Ciphertext,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Authoritative persistence port for tenant-scoped AES-GCM encrypted secret envelopes.
/// </summary>
public interface ITenantSecretStore
{
    /// <summary>
    /// Atomically inserts or updates an encrypted secret envelope scoped to <see cref="EncryptedTenantSecretRecord.TenantId"/>.
    /// </summary>
    ValueTask UpsertEncryptedSecretAsync(
        EncryptedTenantSecretRecord record,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves an encrypted secret envelope strictly scoped to <paramref name="tenantId"/> and <paramref name="secretRef"/>.
    /// </summary>
    ValueTask<EncryptedTenantSecretRecord?> GetEncryptedSecretAsync(
        TenantId tenantId,
        string secretRef,
        CancellationToken ct = default);
}

/// <summary>
/// Runtime tenant secret vault encrypting secrets at rest and resolving them strictly on demand
/// during authorized Worker execution (<c>P0-3</c>, <c>ADR-0010</c>).
/// </summary>
public interface ITenantSecretVault
{
    /// <summary>
    /// Encrypts and persists a tenant-scoped secret value under <paramref name="secretRef"/>.
    /// </summary>
    ValueTask UpsertSecretAsync(
        TenantId tenantId,
        string secretRef,
        string secretValue,
        CancellationToken ct = default);

    /// <summary>
    /// Decrypts and returns the secret value for <paramref name="tenantId"/> and <paramref name="secretRef"/>,
    /// or <see langword="null"/> if not found. Cross-tenant and environment-variable references are forbidden.
    /// </summary>
    ValueTask<string?> ResolveSecretAsync(
        TenantId tenantId,
        string secretRef,
        CancellationToken ct = default);
}
