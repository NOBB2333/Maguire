using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Microsoft.Extensions.Logging;

namespace Maguire.Hosting.Security;

/// <summary>
/// Thread-safe in-memory <see cref="ITenantSecretStore"/> fallback used in test hosts when no persistent
/// PostgreSQL or SQLite store is registered. Stores only AES-GCM encrypted envelopes.
/// </summary>
public sealed class InMemoryTenantSecretStore : ITenantSecretStore
{
    private readonly ConcurrentDictionary<(string TenantId, string SecretRef), EncryptedTenantSecretRecord> _records = new();

    /// <inheritdoc />
    public ValueTask UpsertEncryptedSecretAsync(EncryptedTenantSecretRecord record, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        _records[(record.TenantId.Value, record.SecretRef)] = record;
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<EncryptedTenantSecretRecord?> GetEncryptedSecretAsync(
        TenantId tenantId,
        string secretRef,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(secretRef);
        _records.TryGetValue((tenantId.Value, secretRef), out EncryptedTenantSecretRecord? record);
        return ValueTask.FromResult(record);
    }
}

/// <summary>
/// AES-256-GCM implementation of <see cref="ITenantSecretVault"/> encrypting tenant secrets at rest
/// with per-secret 96-bit CSPRNG nonces and tenant+ref Associated Authenticated Data (AAD) binding
/// (<c>P0-3</c>, <c>ADR-0010</c>).
/// </summary>
public sealed partial class AesGcmTenantSecretVault : ITenantSecretVault
{
    private const int NonceSizeBytes = 12;
    private const int TagSizeBytes = 16;

    private readonly ITenantSecretStore _store;
    private readonly byte[] _masterKey;
    private readonly string _keyId;

    /// <summary>
    /// Gets whether this vault is using a process-ephemeral CSPRNG key (secrets will be unreadable after restart).
    /// </summary>
    public bool IsEphemeralKey { get; }

    /// <summary>
    /// Initializes a new <see cref="AesGcmTenantSecretVault"/>.
    /// </summary>
    /// <param name="store">Authoritative encrypted envelope store.</param>
    /// <param name="masterKeyBase64">
    /// Optional Base64-encoded 256-bit master key (defaults to <c>MAGUIRE_SECRET_MASTER_KEY</c> or an
    /// ephemeral per-host CSPRNG key when unconfigured and <paramref name="requirePersistentMasterKey"/> is <see langword="false"/>).
    /// </param>
    /// <param name="requirePersistentMasterKey">
    /// When <see langword="true"/>, fails closed with <see cref="InvalidOperationException"/> if no persistent
    /// master key is configured via <paramref name="masterKeyBase64"/> or <c>MAGUIRE_SECRET_MASTER_KEY</c>.
    /// </param>
    /// <param name="logger">Optional logger receiving an explicit warning when running with an ephemeral key.</param>
    public AesGcmTenantSecretVault(
        ITenantSecretStore store,
        string? masterKeyBase64 = null,
        bool requirePersistentMasterKey = false,
        ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        if (requirePersistentMasterKey && store is InMemoryTenantSecretStore)
        {
            throw new InvalidOperationException(
                "A persistent ITenantSecretStore (PostgreSQL or SQLite) is required when RequirePersistentMasterKey is enabled; InMemoryTenantSecretStore cannot persist encrypted secrets across restarts.");
        }

        _store = store;

        string? effectiveKey = string.IsNullOrWhiteSpace(masterKeyBase64)
            ? Environment.GetEnvironmentVariable("MAGUIRE_SECRET_MASTER_KEY")
            : masterKeyBase64.Trim();

        if (!string.IsNullOrWhiteSpace(effectiveKey))
        {
            byte[] decoded;
            try
            {
                decoded = Convert.FromBase64String(effectiveKey);
            }
            catch (FormatException ex)
            {
                throw new InvalidOperationException("Configured secret master key is not valid Base64.", ex);
            }

            if (decoded.Length != 32)
            {
                throw new InvalidOperationException(
                    $"Configured secret master key must decode to exactly 32 bytes (256 bits), got {decoded.Length} bytes.");
            }

            _masterKey = decoded;
            _keyId = "configured-aes256-v1";
            IsEphemeralKey = false;
        }
        else
        {
            if (requirePersistentMasterKey)
            {
                throw new InvalidOperationException(
                    "A persistent 256-bit Base64 secret master key (--secret-master-key or MAGUIRE_SECRET_MASTER_KEY) is required when RequirePersistentMasterKey is enabled.");
            }

            _masterKey = RandomNumberGenerator.GetBytes(32);
            _keyId = "ephemeral-host-v1";
            IsEphemeralKey = true;
            logger?.LogWarning(
                "AesGcmTenantSecretVault initialized with an ephemeral per-host master key. Configure --secret-master-key or MAGUIRE_SECRET_MASTER_KEY for durable secret decryption across restarts.");
        }
    }

    /// <inheritdoc />
    public async ValueTask UpsertSecretAsync(
        TenantId tenantId,
        string secretRef,
        string secretValue,
        CancellationToken ct = default)
    {
        string normalizedRef = ValidateAndNormalizeSecretRef(secretRef);
        ArgumentException.ThrowIfNullOrEmpty(secretValue);

        byte[] plaintext = Encoding.UTF8.GetBytes(secretValue);
        byte[] nonce = RandomNumberGenerator.GetBytes(NonceSizeBytes);
        byte[] tag = new byte[TagSizeBytes];
        byte[] ciphertext = new byte[plaintext.Length];
        byte[] aad = BuildAssociatedData(tenantId, normalizedRef);

        try
        {
            using AesGcm aes = new(_masterKey, TagSizeBytes);
            aes.Encrypt(nonce, plaintext, ciphertext, tag, aad);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(plaintext);
        }

        EncryptedTenantSecretRecord record = new(
            tenantId,
            normalizedRef,
            _keyId,
            nonce,
            tag,
            ciphertext,
            DateTimeOffset.UtcNow);

        await _store.UpsertEncryptedSecretAsync(record, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<string?> ResolveSecretAsync(
        TenantId tenantId,
        string secretRef,
        CancellationToken ct = default)
    {
        string normalizedRef = ValidateAndNormalizeSecretRef(secretRef);

        EncryptedTenantSecretRecord? record = await _store
            .GetEncryptedSecretAsync(tenantId, normalizedRef, ct)
            .ConfigureAwait(false);
        if (record is null)
        {
            return null;
        }

        byte[] plaintext = new byte[record.Ciphertext.Length];
        byte[] aad = BuildAssociatedData(tenantId, normalizedRef);

        try
        {
            using AesGcm aes = new(_masterKey, TagSizeBytes);
            aes.Decrypt(record.Nonce, record.Ciphertext, record.Tag, plaintext, aad);
            return Encoding.UTF8.GetString(plaintext);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(plaintext);
        }
    }

    /// <summary>
    /// Validates and normalizes a tenant-scoped secret reference, forbidding environment variable (<c>env:</c>)
    /// and path/cross-tenant traversal forms.
    /// </summary>
    public static string ValidateAndNormalizeSecretRef(string secretRef)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(secretRef);
        string trimmed = secretRef.Trim();

        if (trimmed.Length > 128 ||
            trimmed.StartsWith("env:", StringComparison.OrdinalIgnoreCase) ||
            trimmed.Contains("..", StringComparison.Ordinal) ||
            !SecretRefPattern().IsMatch(trimmed))
        {
            throw new ArgumentException(
                "SecretRef must be 1..128 characters matching [A-Za-z0-9._:-] and cannot reference environment variables or paths.",
                nameof(secretRef));
        }

        return trimmed;
    }

    private static byte[] BuildAssociatedData(TenantId tenantId, string secretRef) =>
        Encoding.UTF8.GetBytes($"{tenantId.Value}\0{secretRef}");

    [GeneratedRegex("^[A-Za-z0-9._:-]+$", RegexOptions.CultureInvariant)]
    private static partial Regex SecretRefPattern();
}
