using System.Collections.Concurrent;
using System.Net;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using Amazon.S3;
using Amazon.S3.Model;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Maguire.Assets;
using Maguire.Storage.Local;
using Maguire.Storage.S3;
using Xunit;

namespace Maguire.Tests.Unit.Storage;

public sealed class LocalAndS3ObjectStoreTests
{
    [Theory]
    [InlineData("bucket", "../escape.txt")]
    [InlineData("bucket", "sub/../../escape.txt")]
    [InlineData("bucket", "/etc/passwd")]
    [InlineData("bucket", "bad\0key")]
    [InlineData("../badbucket", "ok.txt")]
    [InlineData(".staging", "secret.part")]
    public async Task LocalObjectStore_Rejects_Path_Traversal_And_Jail_Escapes(string bucket, string key)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_jail_{Guid.NewGuid():N}");
        try
        {
            LocalObjectStore store = new(new LocalObjectStoreOptions { RootDirectory = tempDir });
            using MemoryStream ms = new([1, 2, 3]);

            await Assert.ThrowsAnyAsync<Exception>(() => store.PutAsync(bucket, key, ms, ct: ct).AsTask());
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task LocalObjectStore_Multipart_ConditionalCreate_DigestVerification_And_OrphanGC()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_local_{Guid.NewGuid():N}");
        try
        {
            DateTimeOffset fakeNow = new(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
            MutableTimeProvider clock = new(fakeNow);
            LocalObjectStore store = new(new LocalObjectStoreOptions
            {
                RootDirectory = tempDir,
                TimeProvider = clock,
            });

            // 1. Digest mismatch is rejected and leaves no committed object.
            byte[] data = Encoding.UTF8.GetBytes("hello-maguire-local-store");
            AssetId wrongDigest = AssetId.FromContent(Encoding.UTF8.GetBytes("wrong"));
            await Assert.ThrowsAsync<InvalidDataException>(() =>
                store.PutAsync("assets", "tenant-a/file1.bin", new MemoryStream(data), expectedDigest: wrongDigest, ct: ct).AsTask());
            Assert.Null(await store.HeadAsync("assets", "tenant-a/file1.bin", ct));

            // 2. ConditionalCreate succeeds once, fails on duplicate.
            ObjectMetadata meta = await store.PutIfAbsentAsync(
                "assets",
                "tenant-a/file1.bin",
                new MemoryStream(data),
                "application/octet-stream",
                AssetId.FromContent(data),
                ct);
            Assert.Equal(data.Length, meta.LengthBytes);
            await Assert.ThrowsAsync<IOException>(() =>
                store.PutIfAbsentAsync("assets", "tenant-a/file1.bin", new MemoryStream(data), ct: ct).AsTask());

            // 3. Multipart upload & Range read
            byte[] part1 = new byte[4096];
            byte[] part2 = new byte[2048];
            RandomNumberGenerator.Fill(part1);
            RandomNumberGenerator.Fill(part2);
            byte[] combined = [.. part1, .. part2];

            MultipartUploadHandle mp = await store.BeginMultipartAsync("assets", "tenant-a/multipart.bin", "application/octet-stream", ct);
            UploadedPart up1 = await store.UploadPartAsync(mp, 1, new MemoryStream(part1), ct);
            UploadedPart up2 = await store.UploadPartAsync(mp, 2, new MemoryStream(part2), ct);
            ObjectMetadata mpMeta = await store.CompleteMultipartAsync(mp, [up2, up1], ct); // out-of-order list verifies sorting!

            Assert.Equal(combined.Length, mpMeta.LengthBytes);
            Assert.Equal(AssetId.FromContent(combined), mpMeta.Digest);

            byte[] rangeBuf = new byte[512];
            int read = await store.GetRangeAsync("assets", "tenant-a/multipart.bin", 3900, rangeBuf, ct);
            Assert.Equal(512, read);
            Assert.True(combined.AsSpan(3900, 512).SequenceEqual(rangeBuf));

            // 4. Multipart abort & orphan staging GC
            MultipartUploadHandle aborted = await store.BeginMultipartAsync("assets", "tenant-a/aborted.bin", ct: ct);
            await store.UploadPartAsync(aborted, 1, new MemoryStream(part1), ct);
            await store.AbortMultipartAsync(aborted, ct);

            string orphanPart = Path.Combine(tempDir, ".staging", "orphan.part");
            await File.WriteAllBytesAsync(orphanPart, [9, 8, 7], ct);
            File.SetLastWriteTimeUtc(orphanPart, fakeNow.AddMinutes(-30).UtcDateTime);

            int cleaned = await store.CleanupOrphanStagingAsync(TimeSpan.FromMinutes(10), ct);
            Assert.Equal(1, cleaned);
            Assert.False(File.Exists(orphanPart));
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task LocalObjectStore_Enforces_Disk_Ceiling_Backpressure_Without_Corrupting_Committed_State()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_diskfull_{Guid.NewGuid():N}");
        try
        {
            LocalObjectStore store = new(new LocalObjectStoreOptions
            {
                RootDirectory = tempDir,
                MaxDiskUsageBytes = 8192,
            });

            byte[] okData = new byte[2048];
            Array.Fill(okData, (byte)'A');
            await store.PutAsync("assets", "tenant-a/ok.bin", new MemoryStream(okData), ct: ct);

            byte[] oversized = new byte[10_000];
            Array.Fill(oversized, (byte)'B');
            await Assert.ThrowsAsync<IOException>(() =>
                store.PutAsync("assets", "tenant-a/overflow.bin", new MemoryStream(oversized), ct: ct).AsTask());

            // Existing committed object remains intact and readable.
            byte[] readBack = new byte[2048];
            int n = await store.GetRangeAsync("assets", "tenant-a/ok.bin", 0, readBack, ct);
            Assert.Equal(2048, n);
            Assert.True(okData.AsSpan().SequenceEqual(readBack));

            // Concurrent write-cycle capacity reservation: two slow 4000-byte writes against 8192 ceiling (2048 used + 4000 + 4000 > 8192)
            // MUST reject the second writer before either finishes writing!
            TaskCompletionSource releaseSlowWriter = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource slowWriterStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
            using GatedChunkStream slowStream = new(4000, slowWriterStarted, releaseSlowWriter.Task);
            Task<ObjectMetadata> slowPut = store.PutAsync("assets", "tenant-a/slow-4k.bin", slowStream, ct: ct).AsTask();
            await slowWriterStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

            await Assert.ThrowsAsync<IOException>(() =>
                store.PutAsync("assets", "tenant-a/concurrent-4k.bin", new MemoryStream(new byte[4000]), ct: ct).AsTask());

            releaseSlowWriter.SetResult();
            ObjectMetadata slowMeta = await slowPut;
            Assert.Equal(4000, slowMeta.LengthBytes);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task L8_PublicationFailure_Preserves_Intact_V1_Across_Hook_Fault_DirConflict_And_Restart()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_pubfail_{Guid.NewGuid():N}");
        try
        {
            LocalObjectStore store = new(new LocalObjectStoreOptions { RootDirectory = tempDir });
            byte[] v1Bytes = "0123456789"u8.ToArray(); // 10 bytes
            byte[] v2Bytes = "ABCDEFGHIJKLMNOPQRSTUVWXY"u8.ToArray(); // 25 bytes
            AssetId v1Digest = AssetId.FromContent(v1Bytes);
            AssetId v2Digest = AssetId.FromContent(v2Bytes);

            ObjectMetadata v1Meta = await store.PutAsync("assets", "tenant-a/item.bin", new MemoryStream(v1Bytes), "application/octet-stream", v1Digest, ct);
            Assert.Equal(10, v1Meta.LengthBytes);
            Assert.Equal(v1Digest, v1Meta.Digest);

            // 1. Inject failure right before atomic metadata pointer File.Move
            store.BeforeMetadataPublishHook = _ => throw new IOException("Simulated sidecar metadata publish crash.");
            await Assert.ThrowsAsync<IOException>(() =>
                store.PutAsync("assets", "tenant-a/item.bin", new MemoryStream(v2Bytes), "application/octet-stream", v2Digest, ct).AsTask());
            store.BeforeMetadataPublishHook = null;

            // Verify immediately AND after fresh LocalObjectStore instance (simulating process restart)
            await AssertIntactObjectAsync(store, "assets", "tenant-a/item.bin", v1Bytes, v1Digest, ct);
            LocalObjectStore restarted1 = new(new LocalObjectStoreOptions { RootDirectory = tempDir });
            await AssertIntactObjectAsync(restarted1, "assets", "tenant-a/item.bin", v1Bytes, v1Digest, ct);

            // 2. Also test filesystem directory-conflict at metaPath during overwrite
            string finalPath = store.ResolveSafePath("assets", "tenant-a/item.bin");
            string metaPath = finalPath + ".maguire.meta.json";
            string backupMetaPath = metaPath + ".bak";
            File.Move(metaPath, backupMetaPath);
            Directory.CreateDirectory(metaPath);

            try
            {
                await Assert.ThrowsAnyAsync<IOException>(() =>
                    store.PutAsync("assets", "tenant-a/item.bin", new MemoryStream(v2Bytes), "application/octet-stream", v2Digest, ct).AsTask());
            }
            finally
            {
                Directory.Delete(metaPath, recursive: true);
                File.Move(backupMetaPath, metaPath);
            }

            LocalObjectStore restarted2 = new(new LocalObjectStoreOptions { RootDirectory = tempDir });
            await AssertIntactObjectAsync(restarted2, "assets", "tenant-a/item.bin", v1Bytes, v1Digest, ct);

            // 3. Clear fault and overwrite with v2 -> atomic transition + v1 blob cleaned up!
            ObjectMetadata v2Meta = await restarted2.PutAsync("assets", "tenant-a/item.bin", new MemoryStream(v2Bytes), "application/octet-stream", v2Digest, ct);
            Assert.Equal(25, v2Meta.LengthBytes);
            await AssertIntactObjectAsync(restarted2, "assets", "tenant-a/item.bin", v2Bytes, v2Digest, ct);

            string objectDir = Path.GetDirectoryName(finalPath)!;
            string[] liveBlobs = Directory.GetFiles(objectDir, "item.bin.v.*.blob");
            Assert.Single(liveBlobs);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    private static async Task AssertIntactObjectAsync(
        LocalObjectStore store,
        string bucket,
        string key,
        byte[] expectedBytes,
        AssetId expectedDigest,
        CancellationToken ct)
    {
        ObjectMetadata? head = await store.HeadAsync(bucket, key, ct);
        Assert.NotNull(head);
        Assert.Equal(expectedBytes.Length, head.LengthBytes);
        Assert.Equal(expectedDigest, head.Digest);

        byte[] fullBuf = new byte[expectedBytes.Length];
        int fullRead = await store.GetRangeAsync(bucket, key, 0, fullBuf, ct);
        Assert.Equal(expectedBytes.Length, fullRead);
        Assert.True(expectedBytes.AsSpan().SequenceEqual(fullBuf));

        byte[] prefixBuf = new byte[5];
        int prefixRead = await store.GetRangeAsync(bucket, key, 0, prefixBuf, ct);
        Assert.Equal(5, prefixRead);
        Assert.True(expectedBytes.AsSpan(0, 5).SequenceEqual(prefixBuf));
    }

    private sealed class GatedChunkStream(int totalBytes, TaskCompletionSource started, Task releaseTask) : Stream
    {
        private int _sent;
        public override bool CanRead => true;
        public override bool CanSeek => true;
        public override bool CanWrite => false;
        public override long Length => totalBytes;
        public override long Position { get => _sent; set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (_sent == 0)
            {
                started.TrySetResult();
                await releaseTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            int remaining = totalBytes - _sent;
            if (remaining <= 0)
            {
                return 0;
            }

            int toCopy = Math.Min(remaining, buffer.Length);
            buffer.Span[..toCopy].Fill((byte)'Z');
            _sent += toCopy;
            return toCopy;
        }
    }

    [Fact]
    public async Task AssetPack_Reads_Individual_Item_Via_Range_Without_Full_Pack_Decompression()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_pack_{Guid.NewGuid():N}");
        try
        {
            LocalObjectStore localStore = new(new LocalObjectStoreOptions { RootDirectory = tempDir });
            CountingObjectStoreWrapper countingStore = new(localStore);
            TenantId tenant = new("tenant-pack");

            await using AssetPackWriter writer = new(countingStore, tenant, "assets", "pack-001", packCeilingBytes: 64 * 1024 * 1024);
            List<(AssetPackItemEntry Entry, byte[] Payload)> items = [];

            for (int i = 0; i < 40; i++)
            {
                byte[] payload = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat($"item-{i:D3}-compressible-content|", 25)));
                (bool added, AssetPackItemEntry? entry) = await writer.TryAddAsync($"img-{i:D3}", payload, compressWithBrotli: true, ct);
                Assert.True(added);
                Assert.NotNull(entry);
                items.Add((entry!, payload));
            }

            AssetPackManifest manifest = await writer.SealAndUploadAsync(ct);
            Assert.Equal(40, manifest.Entries.Count);

            AssetPackReader reader = new(countingStore);
            countingStore.ResetRangeReadStats();

            AssetPackItemEntry targetEntry = items[23].Entry;
            byte[] expectedPayload = items[23].Payload;
            byte[] actualPayload = await reader.ReadItemAsync(targetEntry, ct);

            Assert.True(expectedPayload.AsSpan().SequenceEqual(actualPayload));
            Assert.Equal(1, countingStore.RangeReadCalls);
            Assert.Equal(targetEntry.StoredLength, countingStore.RangeBytesRead);
            Assert.True(targetEntry.StoredLength < manifest.PackMetadata.LengthBytes / 5);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task S3ObjectStore_Enforces_A12_MinIoApproval_TenantNamespacing_And_Full_Contract()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        IAmazonS3 fakeS3 = InMemoryAmazonS3Proxy.Create();

        // A12: MinIO legacy comparison requires explicit owner approval.
        S3StorageProfile unapprovedMinio = S3StorageProfile.MinIoLegacyComparison(ownerApprovalGranted: false);
        Assert.True(unapprovedMinio.RequiresExplicitOwnerApproval);
        Assert.Throws<InvalidOperationException>(() => new S3ObjectStore(fakeS3, unapprovedMinio));

        S3StorageProfile approvedMinio = S3StorageProfile.MinIoLegacyComparison(ownerApprovalGranted: true);
        using S3ObjectStore minioStore = new(fakeS3, approvedMinio);
        Assert.Equal(S3StorageProviderKind.MinIoLegacyComparison, minioStore.Profile.ProviderKind);

        // SeaweedFS & Means capability profiles advertise truthful flags.
        S3StorageProfile seaweed = S3StorageProfile.SeaweedFs();
        Assert.False(seaweed.Capabilities.HasFlag(ObjectStoreCapabilities.ConditionalCreate));
        Assert.True(seaweed.Capabilities.HasFlag(ObjectStoreCapabilities.MultipartUpload));

        S3StorageProfile means = S3StorageProfile.MeansSingleNamespace();
        Assert.False(means.Capabilities.HasFlag(ObjectStoreCapabilities.MultipartUpload));
        Assert.True(means.Capabilities.HasFlag(ObjectStoreCapabilities.RangeRead));

        // AWS S3 full contract against injectable IAmazonS3 proxy
        S3StorageProfile awsProfile = S3StorageProfile.AwsS3(boundTenantId: new TenantId("tenant-s3"));
        using S3ObjectStore s3Store = new(fakeS3, awsProfile);

        byte[] payload = Encoding.UTF8.GetBytes("s3-contract-payload-0123456789abcdef");
        AssetId digest = AssetId.FromContent(payload);

        // Reject missing or cross-tenant namespace
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            s3Store.PutAsync("bucket-1", "no-tenant-prefix.bin", new MemoryStream(payload), ct: ct).AsTask());
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            s3Store.PutAsync("bucket-1", "other-tenant/cas/item.bin", new MemoryStream(payload), ct: ct).AsTask());

        // Put + post-put Head verification + Range read
        ObjectMetadata meta = await s3Store.PutIfAbsentAsync(
            "bucket-1",
            $"tenant-s3/cas/{digest.Value}",
            new MemoryStream(payload),
            "application/octet-stream",
            digest,
            ct);
        Assert.Equal(payload.Length, meta.LengthBytes);
        Assert.Equal(digest, meta.Digest);

        // Duplicate PutIfAbsent fails ConditionalCreate
        await Assert.ThrowsAnyAsync<Exception>(() =>
            s3Store.PutIfAbsentAsync("bucket-1", $"tenant-s3/cas/{digest.Value}", new MemoryStream(payload), ct: ct).AsTask());

        byte[] slice = new byte[10];
        int read = await s3Store.GetRangeAsync("bucket-1", $"tenant-s3/cas/{digest.Value}", 3, slice, ct);
        Assert.Equal(10, read);
        Assert.True(payload.AsSpan(3, 10).SequenceEqual(slice));

        // Multipart upload & abort
        MultipartUploadHandle mp = await s3Store.BeginMultipartAsync("bucket-1", "tenant-s3/mp.bin", ct: ct);
        UploadedPart p1 = await s3Store.UploadPartAsync(mp, 1, new MemoryStream(payload[..16]), ct);
        UploadedPart p2 = await s3Store.UploadPartAsync(mp, 2, new MemoryStream(payload[16..]), ct);
        ObjectMetadata mpMeta = await s3Store.CompleteMultipartAsync(mp, [p1, p2], ct);
        Assert.Equal(payload.Length, mpMeta.LengthBytes);

        Assert.True(await s3Store.DeleteAsync("bucket-1", "tenant-s3/mp.bin", ct));
        Assert.Null(await s3Store.HeadAsync("bucket-1", "tenant-s3/mp.bin", ct));
    }

    [Fact]
    public async Task LocalObjectStore_Rejects_AbortMultipart_PathTraversal_NonDoubleCounted_Staging_And_Concurrent_Put()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_local_hard_{Guid.NewGuid():N}");
        string outsideDir = Path.Combine(Path.GetTempPath(), $"maguire_outside_{Guid.NewGuid():N}");
        Directory.CreateDirectory(outsideDir);
        string sentinelFile = Path.Combine(outsideDir, "keep.txt");
        await File.WriteAllTextAsync(sentinelFile, "do-not-delete", ct);

        try
        {
            LocalObjectStore store = new(new LocalObjectStoreOptions
            {
                RootDirectory = tempDir,
                MaxDiskUsageBytes = 8192,
            });

            // 1. AbortMultipartAsync MUST reject ../ traversal and NEVER delete files outside RootDirectory!
            string relativeEscape = $"../{Path.GetFileName(outsideDir)}";
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                store.AbortMultipartAsync(new MultipartUploadHandle(relativeEscape, "assets", "k"), ct).AsTask());
            Assert.True(File.Exists(sentinelFile));

            // 2. Non-seekable stream uploaded in chunks must NOT double-count .staging against MaxDiskUsageBytes.
            byte[] existing = new byte[2048];
            Array.Fill(existing, (byte)'A');
            await store.PutAsync("assets", "committed.bin", new MemoryStream(existing), ct: ct);

            byte[] chunkedPayload = new byte[5500]; // 2048 + 5500 = 7548 <= 8192 (if double-counted: 2048 + 5500 + 5500 > 8192!)
            Array.Fill(chunkedPayload, (byte)'B');
            using NonSeekableChunkStream nonSeekable = new(chunkedPayload, chunkSize: 1500);
            ObjectMetadata nonSeekMeta = await store.PutAsync("assets", "chunked.bin", nonSeekable, ct: ct);
            Assert.Equal(5500, nonSeekMeta.LengthBytes);

            // 3. Concurrent PutAsync on the same key must keep data + sidecar metadata 100% consistent.
            byte[] payloadA = Encoding.UTF8.GetBytes("PAYLOAD-ALPHA-111111111111111111");
            byte[] payloadB = Encoding.UTF8.GetBytes("PAYLOAD-BETA-222222222222222222222222");

            Task[] writers = Enumerable.Range(0, 16).Select(i => Task.Run(async () =>
            {
                byte[] p = (i % 2 == 0) ? payloadA : payloadB;
                await store.PutAsync("assets", "shared/hot.bin", new MemoryStream(p), "application/octet-stream", ct: ct);
            }, ct)).ToArray();
            await Task.WhenAll(writers);

            ObjectMetadata? head = await store.HeadAsync("assets", "shared/hot.bin", ct);
            Assert.NotNull(head);
            byte[] readBuf = new byte[head.LengthBytes];
            int n = await store.GetRangeAsync("assets", "shared/hot.bin", 0, readBuf, ct);
            Assert.Equal(head.LengthBytes, n);
            Assert.Equal(AssetId.FromContent(readBuf), head.Digest);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }

            if (Directory.Exists(outsideDir))
            {
                Directory.Delete(outsideDir, recursive: true);
            }
        }
    }

    private sealed class NonSeekableChunkStream(byte[] data, int chunkSize) : Stream
    {
        private int _pos;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count)
        {
            int toCopy = Math.Min(Math.Min(count, chunkSize), data.Length - _pos);
            if (toCopy <= 0)
            {
                return 0;
            }

            Buffer.BlockCopy(data, _pos, buffer, offset, toCopy);
            _pos += toCopy;
            return toCopy;
        }
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int toCopy = Math.Min(Math.Min(buffer.Length, chunkSize), data.Length - _pos);
            if (toCopy <= 0)
            {
                return ValueTask.FromResult(0);
            }

            data.AsSpan(_pos, toCopy).CopyTo(buffer.Span);
            _pos += toCopy;
            return ValueTask.FromResult(toCopy);
        }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private sealed class MutableTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class CountingObjectStoreWrapper(IObjectStore inner) : IObjectStore
    {
        public int RangeReadCalls { get; private set; }
        public long RangeBytesRead { get; private set; }

        public void ResetRangeReadStats()
        {
            RangeReadCalls = 0;
            RangeBytesRead = 0;
        }

        public ObjectStoreCapabilities Capabilities => inner.Capabilities;
        public ValueTask<ObjectMetadata> PutAsync(string bucket, string key, Stream content, string? contentType = null, AssetId? expectedDigest = null, CancellationToken ct = default) =>
            inner.PutAsync(bucket, key, content, contentType, expectedDigest, ct);

        public async ValueTask<int> GetRangeAsync(string bucket, string key, long offset, Memory<byte> destination, CancellationToken ct = default)
        {
            RangeReadCalls++;
            int read = await inner.GetRangeAsync(bucket, key, offset, destination, ct).ConfigureAwait(false);
            RangeBytesRead += read;
            return read;
        }

        public ValueTask<ObjectMetadata?> HeadAsync(string bucket, string key, CancellationToken ct = default) =>
            inner.HeadAsync(bucket, key, ct);
        public ValueTask<bool> DeleteAsync(string bucket, string key, CancellationToken ct = default) =>
            inner.DeleteAsync(bucket, key, ct);
        public ValueTask<MultipartUploadHandle> BeginMultipartAsync(string bucket, string key, string? contentType = null, CancellationToken ct = default) =>
            inner.BeginMultipartAsync(bucket, key, contentType, ct);
        public ValueTask<UploadedPart> UploadPartAsync(MultipartUploadHandle handle, int partNumber, Stream content, CancellationToken ct = default) =>
            inner.UploadPartAsync(handle, partNumber, content, ct);
        public ValueTask<ObjectMetadata> CompleteMultipartAsync(MultipartUploadHandle handle, IReadOnlyList<UploadedPart> parts, CancellationToken ct = default) =>
            inner.CompleteMultipartAsync(handle, parts, ct);
        public ValueTask AbortMultipartAsync(MultipartUploadHandle handle, CancellationToken ct = default) =>
            inner.AbortMultipartAsync(handle, ct);
    }

    private class InMemoryAmazonS3Proxy : DispatchProxy
    {
        private readonly ConcurrentDictionary<(string Bucket, string Key), StoredObj> _objects = new();
        private readonly ConcurrentDictionary<string, ConcurrentDictionary<int, byte[]>> _multiparts = new();

        public static IAmazonS3 Create() => Create<IAmazonS3, InMemoryAmazonS3Proxy>();

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            string name = targetMethod?.Name ?? string.Empty;
            switch (name)
            {
                case nameof(IAmazonS3.PutObjectAsync):
                {
                    PutObjectRequest req = (PutObjectRequest)args![0]!;
                    if (string.Equals(req.IfNoneMatch, "*", StringComparison.Ordinal) &&
                        _objects.ContainsKey((req.BucketName, req.Key)))
                    {
                        throw new AmazonS3Exception("PreconditionFailed") { StatusCode = HttpStatusCode.PreconditionFailed };
                    }

                    using MemoryStream ms = new();
                    req.InputStream.CopyTo(ms);
                    byte[] bytes = ms.ToArray();
                    string shaHex = Convert.ToHexStringLower(SHA256.HashData(bytes));
                    string etag = $"\"{shaHex}\"";
                    string shaBase64 = Convert.ToBase64String(SHA256.HashData(bytes));
                    _objects[(req.BucketName, req.Key)] = new StoredObj(bytes, etag, shaBase64, req.ContentType);

                    return Task.FromResult(new PutObjectResponse { ETag = etag, VersionId = "v1" });
                }
                case nameof(IAmazonS3.GetObjectMetadataAsync):
                {
                    GetObjectMetadataRequest req = (GetObjectMetadataRequest)args![0]!;
                    if (!_objects.TryGetValue((req.BucketName, req.Key), out StoredObj? obj))
                    {
                        throw new AmazonS3Exception("NotFound") { StatusCode = HttpStatusCode.NotFound };
                    }

                    GetObjectMetadataResponse resp = new()
                    {
                        ContentLength = obj.Bytes.Length,
                        ETag = obj.ETag,
                        VersionId = "v1",
                        ChecksumSHA256 = obj.ShaBase64,
                    };
                    resp.Headers.ContentType = obj.ContentType;
                    return Task.FromResult(resp);
                }
                case nameof(IAmazonS3.GetObjectAsync):
                {
                    GetObjectRequest req = (GetObjectRequest)args![0]!;
                    if (!_objects.TryGetValue((req.BucketName, req.Key), out StoredObj? obj))
                    {
                        throw new AmazonS3Exception("NotFound") { StatusCode = HttpStatusCode.NotFound };
                    }

                    int start = req.ByteRange is not null ? (int)req.ByteRange.Start : 0;
                    int end = req.ByteRange is not null ? Math.Min((int)req.ByteRange.End, obj.Bytes.Length - 1) : obj.Bytes.Length - 1;
                    int len = Math.Max(0, end - start + 1);
                    byte[] slice = obj.Bytes.AsSpan(start, len).ToArray();
                    return Task.FromResult(new GetObjectResponse
                    {
                        ResponseStream = new MemoryStream(slice),
                        ContentLength = slice.Length,
                        ETag = obj.ETag,
                    });
                }
                case nameof(IAmazonS3.DeleteObjectAsync):
                {
                    DeleteObjectRequest req = (DeleteObjectRequest)args![0]!;
                    _objects.TryRemove((req.BucketName, req.Key), out _);
                    return Task.FromResult(new DeleteObjectResponse());
                }
                case nameof(IAmazonS3.InitiateMultipartUploadAsync):
                {
                    string uploadId = Guid.NewGuid().ToString("N");
                    _multiparts[uploadId] = new ConcurrentDictionary<int, byte[]>();
                    return Task.FromResult(new InitiateMultipartUploadResponse { UploadId = uploadId });
                }
                case nameof(IAmazonS3.UploadPartAsync):
                {
                    UploadPartRequest req = (UploadPartRequest)args![0]!;
                    using MemoryStream ms = new();
                    req.InputStream.CopyTo(ms);
                    byte[] partBytes = ms.ToArray();
                    _multiparts[req.UploadId][req.PartNumber!.Value] = partBytes;
                    string etag = $"\"{Convert.ToHexStringLower(SHA256.HashData(partBytes))}\"";
                    return Task.FromResult(new UploadPartResponse { ETag = etag });
                }
                case nameof(IAmazonS3.CompleteMultipartUploadAsync):
                {
                    CompleteMultipartUploadRequest req = (CompleteMultipartUploadRequest)args![0]!;
                    ConcurrentDictionary<int, byte[]> parts = _multiparts[req.UploadId];
                    using MemoryStream combined = new();
                    foreach (PartETag p in req.PartETags.OrderBy(static x => x.PartNumber!.Value))
                    {
                        combined.Write(parts[p.PartNumber!.Value]);
                    }

                    byte[] bytes = combined.ToArray();
                    string etag = $"\"{Convert.ToHexStringLower(SHA256.HashData(bytes))}\"";
                    string shaBase64 = Convert.ToBase64String(SHA256.HashData(bytes));
                    _objects[(req.BucketName, req.Key)] = new StoredObj(bytes, etag, shaBase64, "application/octet-stream");
                    _multiparts.TryRemove(req.UploadId, out _);
                    return Task.FromResult(new CompleteMultipartUploadResponse { ETag = etag, VersionId = "v1" });
                }
                case nameof(IAmazonS3.AbortMultipartUploadAsync):
                {
                    AbortMultipartUploadRequest req = (AbortMultipartUploadRequest)args![0]!;
                    _multiparts.TryRemove(req.UploadId, out _);
                    return Task.FromResult(new AbortMultipartUploadResponse());
                }
                case nameof(IDisposable.Dispose):
                    return null;
                default:
                    throw new NotSupportedException($"S3 mock method '{name}' not implemented.");
            }
        }

        private sealed record StoredObj(byte[] Bytes, string ETag, string ShaBase64, string? ContentType);
    }
}
