# ADR-0003: WP05–WP06 Asset Catalog, L3 Immutable Segments, Binary Fuse Filter, and Schema V3

- **Status**: Accepted
- **Date**: 2026-12-17
- **Work Packages**: WP05, WP06
- **References**: `TECHNICAL-SPEC.md` §6.2–6.3, §7.1–7.5, §9.2, §11.2, §12.5, §15.6–15.9, §16; `docs/design/02-DOWNLOADER.md`; `docs/evidence/TECH-STACK-AUDIT.md` (A04, A06, A12)

## Context

WP05 introduces durable binary asset acquisition (`AssetEngine`, `AssetPackWriter`/`AssetPackReader`), hardened local and S3 object stores (`LocalObjectStore`, `LocalSegmentStore`, `S3ObjectStore`), and strictly quota-metered transport adapters (`MeteredMultipartDownloaderTransport`, `PlaywrightBrowserTransport`).

WP06 introduces the versioned immutable L3 cold segment format (`MGL3` v1), all four unified task block encodings (`ExplicitTask`, `TemplateBlock`, `RangeBlock`, `PackedSpecBlock`), read-only 16-bit Binary Fuse segment pre-filters (`MGBF` v1), durable L3 block registration/low-watermark expansion/ordinal overrides (`R11`, `R18`), and atomic manifest switching with reader-drain retirement (`R16`).

## Decision

1. **Public Ports (`src/Maguire.Abstractions/Ports`)**:
   - Add `IAssetCatalogStore` with `AssetObjectRecord`, `AssetReferenceRecord`, `AssetDownloadCheckpoint`, and `AssetCommitRequest` enforcing staging-before-DB-commit and durable flushed-byte checkpoints (`R09`).
   - Add `IL3BlockStore` and `IL3BlockTaskSource` with `L3TaskLayoutKind`, `BlockOverrideKind`, `SegmentLifecycleStatus`, `SegmentManifestRecord`, `FrontierBlockRecord`, `RegisterBlockRequest`, `BlockExpansionBatchResult`, `L3MaterializedTask`, `SwitchSegmentManifestRequest`, and `SegmentReadLeaseRecord`.
   - Keep existing `IObjectStore`, `ISegmentStore`, `IFrontierStore`, and `IReadOnlySegmentFilter` signatures 100% backwards-compatible.
2. **Authoritative Persistence Schema V3 (`PostgresDatabaseMigrator` & `SqliteDatabaseMigrator`)**:
   - Increment `CurrentSchemaVersion` from `2` to `3`.
   - Add `assets.object`, `assets.reference`, `assets.download_checkpoint`, `frontier.segment_manifest`, `frontier.segment_read_lease`, `frontier.segment_retirement`, `frontier.block`, and `frontier.block_override` (and SQLite WAL equivalents `assets_object`, `assets_reference`, `assets_download_checkpoint`, `frontier_segment_manifest`, `frontier_segment_read_lease`, `frontier_segment_retirement`, `frontier_block`, `frontier_block_override`).
   - Extend `runtime.task` / `runtime_task` idempotently with nullable `(block_id, block_ordinal)` and partial unique index `ux_runtime_task_block_ordinal` (`WHERE block_id IS NOT NULL`).
   - Update `GetRunProgressAsync` and `TryFinalizeRunAsync` in both PostgreSQL and SQLite stores to account for unexpanded L3 block tasks (`total_count - expanded_count`).
3. **Immutable Binary Formats**:
   - **L3 Segment v1 (`MGL3`)**: 64-byte fixed header, optional segment-level template metadata, independently framed/compressed pages (`MGLP`, 64 KiB–1 MiB target, `Raw` or `Brotli`, CRC32 payload checksum), sparse page offset directory, optional embedded filter section, and 80-byte SHA-256 + `MGLF` footer. Never persists raw CLR struct memory.
   - **Binary Fuse 16-bit Filter v1 (`MGBF`)**: 3-wise peeling Binary Fuse filter (~18 bits/key, 16-bit fingerprints) with CRC32 integrity verification and deterministic sorted-hash fallback for degenerate tiny sets (guaranteeing 0 false negatives).
   - **Asset Pack v1 (`MGPK`)**: Append-only pack recording per-item `(offset, storedLength, uncompressedLength, sha256, codec, keyId)` so single-item reads use `IObjectStore.GetRangeAsync` without full-pack decompression.
4. **A04 & A12 Enforcement**:
   - `MeteredMultipartDownloaderTransport` and `PlaywrightBrowserTransport` meter every physical HTTP request / sub-resource request through `IResourceGovernor.AcquireHttpPermitAsync` and validate origin/SSRF boundaries before wire execution.
   - `S3StorageProfile` explicitly distinguishes `AwsS3`, `SeaweedFs`, `MeansSingleNamespace`, and `MinIoLegacyComparison` (requiring `OwnerApprovalGranted = true` per `A12`).

## Consequences

- `Maguire.Abstractions` remains at zero external package dependencies and zero project references.
- All 22 production project dependency boundaries remain strictly unchanged.
- Existing WP01–WP04 contracts and tests remain backwards-compatible.
