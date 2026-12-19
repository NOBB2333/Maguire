using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Storage.S3;

/// <summary>
/// Supported S3-compatible object storage provider profiles (<c>TECHNICAL-SPEC.md</c> §12.5.2, <c>A12</c>).
/// </summary>
public enum S3StorageProviderKind
{
    /// <summary>
    /// Standard Amazon S3 or fully S3-compatible cloud service.
    /// </summary>
    AwsS3 = 0,

    /// <summary>
    /// SeaweedFS S3 gateway with native small-object volume packing.
    /// </summary>
    SeaweedFs = 1,

    /// <summary>
    /// Single-namespace Means S3 deployment (never active-active round-robin across independent namespaces).
    /// </summary>
    MeansSingleNamespace = 2,

    /// <summary>
    /// Legacy MinIO comparison profile (archived upstream; requires explicit owner approval per <c>A12</c>).
    /// </summary>
    MinIoLegacyComparison = 3,
}

/// <summary>
/// Explicit storage provider profile advertising truthful <see cref="ObjectStoreCapabilities"/>,
/// tenant namespacing policy, and <c>A12</c> governance controls for <see cref="S3ObjectStore"/>.
/// </summary>
public sealed record S3StorageProfile
{
    /// <summary>
    /// Initializes a new <see cref="S3StorageProfile"/>.
    /// </summary>
    public S3StorageProfile(
        S3StorageProviderKind providerKind,
        string storeId,
        ObjectStoreCapabilities capabilities,
        string? serviceUrl = null,
        string regionSystemName = "us-east-1",
        bool forcePathStyle = false,
        bool enforceTenantNamespacing = true,
        TenantId? boundTenantId = null,
        bool ownerApprovalGranted = false,
        int maxErrorRetry = 2,
        bool useChunkedPayloadSigning = true)
    {
        if (!Enum.IsDefined(providerKind))
        {
            throw new ArgumentOutOfRangeException(nameof(providerKind));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentException.ThrowIfNullOrWhiteSpace(regionSystemName);
        ArgumentOutOfRangeException.ThrowIfNegative(maxErrorRetry);

        ProviderKind = providerKind;
        StoreId = storeId.Trim();
        Capabilities = capabilities;
        ServiceUrl = string.IsNullOrWhiteSpace(serviceUrl) ? null : serviceUrl.Trim();
        RegionSystemName = regionSystemName.Trim();
        ForcePathStyle = forcePathStyle;
        EnforceTenantNamespacing = enforceTenantNamespacing;
        BoundTenantId = boundTenantId;
        RequiresExplicitOwnerApproval = providerKind == S3StorageProviderKind.MinIoLegacyComparison;
        OwnerApprovalGranted = ownerApprovalGranted;
        MaxErrorRetry = maxErrorRetry;
        UseChunkedPayloadSigning = useChunkedPayloadSigning;
    }

    /// <summary>
    /// Gets the S3 provider family.
    /// </summary>
    public S3StorageProviderKind ProviderKind { get; }

    /// <summary>
    /// Gets the logical store identifier recorded in object manifests.
    /// </summary>
    public string StoreId { get; }

    /// <summary>
    /// Gets the truthful capability flags advertised by this provider profile.
    /// </summary>
    public ObjectStoreCapabilities Capabilities { get; }

    /// <summary>
    /// Gets the optional custom S3 endpoint URL.
    /// </summary>
    public string? ServiceUrl { get; }

    /// <summary>
    /// Gets the S3 signing region system name.
    /// </summary>
    public string RegionSystemName { get; }

    /// <summary>
    /// Gets a value indicating whether path-style S3 addressing is used.
    /// </summary>
    public bool ForcePathStyle { get; }

    /// <summary>
    /// Gets a value indicating whether object keys must carry an explicit non-empty tenant namespace prefix.
    /// </summary>
    public bool EnforceTenantNamespacing { get; }

    /// <summary>
    /// Gets an optional bound tenant identifier enforced on every object key.
    /// </summary>
    public TenantId? BoundTenantId { get; }

    /// <summary>
    /// Gets a value indicating whether this profile requires explicit owner approval under <c>A12</c> before production/runtime use.
    /// </summary>
    public bool RequiresExplicitOwnerApproval { get; }

    /// <summary>
    /// Gets a value indicating whether explicit owner approval has been recorded for legacy/restricted profiles.
    /// </summary>
    public bool OwnerApprovalGranted { get; }

    /// <summary>
    /// Gets the maximum SDK retry count for transient S3 errors (defaults to 2).
    /// </summary>
    public int MaxErrorRetry { get; }

    /// <summary>
    /// Gets a value indicating whether chunked SigV4 payload signing is enabled (defaults to <see langword="true"/>).
    /// </summary>
    public bool UseChunkedPayloadSigning { get; }

    /// <summary>
    /// Creates the standard Amazon S3 profile.
    /// </summary>
    public static S3StorageProfile AwsS3(
        string storeId = "s3-aws",
        string regionSystemName = "us-east-1",
        string? serviceUrl = null,
        TenantId? boundTenantId = null) =>
        new(
            S3StorageProviderKind.AwsS3,
            storeId,
            ObjectStoreCapabilities.ConditionalCreate |
            ObjectStoreCapabilities.ChecksumVerification |
            ObjectStoreCapabilities.Versioning |
            ObjectStoreCapabilities.RangeRead |
            ObjectStoreCapabilities.MultipartUpload |
            ObjectStoreCapabilities.ExplicitDurabilityClass,
            serviceUrl,
            regionSystemName,
            forcePathStyle: serviceUrl is not null,
            enforceTenantNamespacing: true,
            boundTenantId: boundTenantId);

    /// <summary>
    /// Creates the SeaweedFS S3 gateway profile.
    /// </summary>
    public static S3StorageProfile SeaweedFs(
        string storeId = "s3-seaweedfs",
        string serviceUrl = "http://127.0.0.1:8333",
        TenantId? boundTenantId = null) =>
        new(
            S3StorageProviderKind.SeaweedFs,
            storeId,
            ObjectStoreCapabilities.ChecksumVerification |
            ObjectStoreCapabilities.RangeRead |
            ObjectStoreCapabilities.MultipartUpload,
            serviceUrl,
            "us-east-1",
            forcePathStyle: true,
            enforceTenantNamespacing: true,
            boundTenantId: boundTenantId);

    /// <summary>
    /// Creates the Means single-namespace S3 profile (<c>TECHNICAL-SPEC.md</c> §12.5.2).
    /// </summary>
    public static S3StorageProfile MeansSingleNamespace(
        string storeId = "s3-means-ns1",
        string serviceUrl = "http://127.0.0.1:9001",
        TenantId? boundTenantId = null) =>
        new(
            S3StorageProviderKind.MeansSingleNamespace,
            storeId,
            ObjectStoreCapabilities.ChecksumVerification |
            ObjectStoreCapabilities.RangeRead,
            serviceUrl,
            "us-east-1",
            forcePathStyle: true,
            enforceTenantNamespacing: true,
            boundTenantId: boundTenantId);

    /// <summary>
    /// Creates the legacy MinIO comparison profile (<c>A12</c>: requires <paramref name="ownerApprovalGranted"/> to construct <see cref="S3ObjectStore"/>).
    /// </summary>
    public static S3StorageProfile MinIoLegacyComparison(
        string storeId = "s3-minio-legacy",
        string serviceUrl = "http://127.0.0.1:9000",
        bool ownerApprovalGranted = false,
        TenantId? boundTenantId = null) =>
        new(
            S3StorageProviderKind.MinIoLegacyComparison,
            storeId,
            ObjectStoreCapabilities.ChecksumVerification |
            ObjectStoreCapabilities.RangeRead |
            ObjectStoreCapabilities.MultipartUpload,
            serviceUrl,
            "us-east-1",
            forcePathStyle: true,
            enforceTenantNamespacing: true,
            boundTenantId: boundTenantId,
            ownerApprovalGranted: ownerApprovalGranted);
}
