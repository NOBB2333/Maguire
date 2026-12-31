using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Idempotent DDL schema migrator for the embedded SQLite WAL frontier store (<c>TECHNICAL-SPEC.md</c> §11.3, §13.2).
/// </summary>
public static class SqliteDatabaseMigrator
{
    /// <summary>
    /// Current schema migration version applied by this migrator.
    /// </summary>
    public const int CurrentSchemaVersion = 14;

    /// <summary>
    /// Normalizes file-backed SQLite WAL connection strings away from <c>Cache=Shared</c> (which degrades WAL MVCC
    /// into shared-cache table locks and causes <c>SQLITE_LOCKED</c> under <c>BEGIN IMMEDIATE</c>), while preserving
    /// <c>Cache=Shared</c> for in-memory databases.
    /// </summary>
    internal static string NormalizeWalConnectionString(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        SqliteConnectionStringBuilder builder = new(connectionString);
        bool isMemory = builder.Mode == SqliteOpenMode.Memory ||
                        string.Equals(builder.DataSource, ":memory:", StringComparison.OrdinalIgnoreCase);
        if (!isMemory && builder.Cache == SqliteCacheMode.Shared)
        {
            builder.Cache = SqliteCacheMode.Private;
            return builder.ConnectionString;
        }

        return connectionString;
    }

    /// <summary>
    /// Configures WAL + FULL synchronous pragmas and applies idempotent DDL migrations.
    /// </summary>
    public static async ValueTask MigrateAsync(string connectionString, CancellationToken ct = default)
    {
        string normalized = NormalizeWalConnectionString(connectionString);

        await using SqliteConnection connection = new(normalized);
        await connection.OpenAsync(ct).ConfigureAwait(false);
        await MigrateAsync(connection, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Configures WAL + FULL synchronous pragmas and applies idempotent DDL migrations on an open connection.
    /// </summary>
    public static async ValueTask MigrateAsync(SqliteConnection connection, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await ConfigureConnectionPragmasAsync(connection, ct).ConfigureAwait(false);

        const string ddl = """
            CREATE TABLE IF NOT EXISTS runtime_schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runtime_id_allocator (
                namespace TEXT PRIMARY KEY,
                next_id INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runtime_run (
                run_id INTEGER PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                solution_id TEXT NOT NULL,
                spider_id TEXT NOT NULL,
                package_id TEXT NOT NULL,
                spider_version TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                state INTEGER NOT NULL,
                pause_mode INTEGER NULL,
                generation INTEGER NOT NULL,
                command_revision INTEGER NOT NULL,
                is_input_sealed INTEGER NOT NULL,
                idempotency_key TEXT NULL,
                discovered_count INTEGER NOT NULL DEFAULT 0,
                duplicate_count INTEGER NOT NULL DEFAULT 0,
                created_at_utc TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_run_idempotency
                ON runtime_run (idempotency_key)
                WHERE idempotency_key IS NOT NULL;

            CREATE INDEX IF NOT EXISTS ix_runtime_run_state_updated
                ON runtime_run (state, updated_at_utc);

            CREATE TABLE IF NOT EXISTS runtime_task (
                task_id INTEGER PRIMARY KEY,
                partition_id INTEGER NOT NULL,
                run_id INTEGER NOT NULL REFERENCES runtime_run(run_id),
                parent_task_id INTEGER NULL,
                task_kind INTEGER NOT NULL,
                state INTEGER NOT NULL,
                priority_bucket INTEGER NOT NULL,
                available_at_unix_ms INTEGER NOT NULL,
                deadline_at_unix_ms INTEGER NULL,
                lease_owner TEXT NULL,
                lease_owner_incarnation INTEGER NULL,
                lease_epoch INTEGER NOT NULL DEFAULT 0,
                lease_until_unix_ms INTEGER NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL,
                business_key TEXT NULL,
                source_id TEXT NOT NULL,
                authorization_scope TEXT NOT NULL,
                session_affinity_key TEXT NULL,
                target_name TEXT NOT NULL,
                schema_id TEXT NOT NULL,
                spec_json BLOB NOT NULL,
                last_error_category TEXT NULL,
                last_error_message TEXT NULL,
                created_at_utc TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_task_ready
                ON runtime_task (partition_id, priority_bucket DESC, available_at_unix_ms, task_id)
                WHERE state = 1;

            CREATE INDEX IF NOT EXISTS ix_runtime_task_lease_expiry
                ON runtime_task (lease_until_unix_ms)
                WHERE state IN (2, 3);

            CREATE INDEX IF NOT EXISTS ix_runtime_task_retry_due
                ON runtime_task (available_at_unix_ms)
                WHERE state = 5;

            CREATE INDEX IF NOT EXISTS ix_runtime_task_run_state
                ON runtime_task (run_id, state);

            CREATE TABLE IF NOT EXISTS runtime_attempt (
                task_id INTEGER NOT NULL,
                lease_epoch INTEGER NOT NULL,
                run_id INTEGER NOT NULL,
                worker_id TEXT NOT NULL,
                worker_incarnation INTEGER NOT NULL,
                outcome INTEGER NULL,
                error_category TEXT NULL,
                error_message TEXT NULL,
                claimed_at_utc TEXT NOT NULL,
                completed_at_utc TEXT NULL,
                PRIMARY KEY (task_id, lease_epoch)
            );

            CREATE TABLE IF NOT EXISTS runtime_result (
                result_id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id INTEGER NOT NULL,
                task_id INTEGER NOT NULL,
                idempotency_key TEXT NOT NULL,
                business_key TEXT NULL,
                schema_id TEXT NOT NULL,
                payload_json BLOB NOT NULL,
                created_at_utc TEXT NOT NULL,
                UNIQUE (run_id, idempotency_key)
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_result_run_bk
                ON runtime_result (run_id, business_key);

            CREATE TABLE IF NOT EXISTS runtime_checkpoint (
                run_id INTEGER NOT NULL,
                task_id INTEGER NOT NULL,
                cursor_name TEXT NOT NULL,
                sequence_number INTEGER NOT NULL,
                state_json BLOB NOT NULL,
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (run_id, cursor_name)
            );

            CREATE TABLE IF NOT EXISTS frontier_key_index (
                scope_hash TEXT NOT NULL,
                fingerprint_hi INTEGER NOT NULL,
                fingerprint_lo INTEGER NOT NULL,
                collision_ordinal INTEGER NOT NULL,
                canonical_key BLOB NOT NULL,
                task_id INTEGER NOT NULL,
                created_at_utc TEXT NOT NULL,
                PRIMARY KEY (scope_hash, fingerprint_hi, fingerprint_lo, collision_ordinal)
            );

            CREATE TABLE IF NOT EXISTS events_outbox (
                event_id INTEGER PRIMARY KEY,
                run_id INTEGER NOT NULL,
                task_id INTEGER NOT NULL,
                tenant_id TEXT NULL,
                event_type TEXT NOT NULL,
                payload_json BLOB NOT NULL,
                delivery_state INTEGER NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0,
                available_at_utc TEXT NOT NULL,
                created_at_utc TEXT NOT NULL,
                claim_epoch INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS events_outbox_target (
                event_id INTEGER NOT NULL,
                subscription_id TEXT NOT NULL,
                delivery_state INTEGER NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0,
                available_at_utc TEXT NOT NULL,
                last_error TEXT NULL,
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (event_id, subscription_id)
            );

            CREATE TABLE IF NOT EXISTS cluster_worker (
                worker_id TEXT PRIMARY KEY,
                incarnation INTEGER NOT NULL,
                zone TEXT NULL,
                capabilities_json BLOB NOT NULL,
                plugin_versions_json BLOB NOT NULL,
                capacity_json BLOB NOT NULL,
                state INTEGER NOT NULL,
                last_seen_utc TEXT NOT NULL,
                telemetry_seq INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cluster_partition (
                partition_id INTEGER PRIMARY KEY,
                route_version INTEGER NOT NULL,
                shard_id TEXT NOT NULL,
                owner_id TEXT NULL,
                owner_incarnation INTEGER NOT NULL DEFAULT 0,
                owner_epoch INTEGER NOT NULL DEFAULT 0,
                lease_until_utc TEXT NULL,
                status TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cluster_quota_grant (
                grant_id TEXT PRIMARY KEY,
                resource_kind TEXT NOT NULL,
                scope_vector_ref TEXT NOT NULL,
                window_id TEXT NOT NULL,
                worker_id TEXT NOT NULL,
                worker_incarnation INTEGER NOT NULL,
                policy_revision INTEGER NOT NULL,
                quota_epoch INTEGER NOT NULL,
                granted INTEGER NOT NULL,
                consumed_or_returned INTEGER NOT NULL,
                expires_at_utc TEXT NOT NULL,
                safe_reclaim_state INTEGER NOT NULL,
                returned_unused INTEGER NOT NULL DEFAULT 0,
                completed INTEGER NOT NULL DEFAULT 0,
                scope_keys_json TEXT NOT NULL DEFAULT '[]'
            );

            CREATE TABLE IF NOT EXISTS cluster_resource_policy (
                scope_kind INTEGER NOT NULL,
                scope_id TEXT NOT NULL,
                policy_revision INTEGER NOT NULL,
                max_concurrency INTEGER NOT NULL,
                max_rps REAL NULL,
                max_buffered_bytes INTEGER NULL,
                enforcement_state INTEGER NOT NULL,
                active_concurrency INTEGER NOT NULL DEFAULT 0,
                frozen_concurrency INTEGER NOT NULL DEFAULT 0,
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (scope_kind, scope_id)
            );

            CREATE TABLE IF NOT EXISTS cluster_rate_bucket (
                scope_kind INTEGER NOT NULL,
                scope_id TEXT NOT NULL,
                available_tokens REAL NOT NULL,
                last_refill_at_utc TEXT NOT NULL,
                capacity REAL NOT NULL,
                refill_per_sec REAL NOT NULL,
                PRIMARY KEY (scope_kind, scope_id)
            );

            CREATE TABLE IF NOT EXISTS cluster_fenced_worker (
                worker_id TEXT PRIMARY KEY,
                max_fenced_incarnation INTEGER NOT NULL,
                fenced_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runtime_plan (
                plan_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                solution_id TEXT NOT NULL,
                spider_id TEXT NOT NULL,
                package_id TEXT NOT NULL,
                spider_version TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                cron_expression TEXT NULL,
                interval_ms INTEGER NULL,
                one_shot_at_unix_ms INTEGER NULL,
                timezone_id TEXT NOT NULL,
                enabled INTEGER NOT NULL,
                misfire_policy INTEGER NOT NULL,
                overlap_policy INTEGER NOT NULL,
                max_catchup_count INTEGER NOT NULL,
                excluded_dates_json TEXT NOT NULL DEFAULT '[]',
                schedule_revision INTEGER NOT NULL,
                idempotency_prefix TEXT NULL,
                next_fire_at_unix_ms INTEGER NULL,
                last_fire_at_unix_ms INTEGER NULL,
                active_run_id INTEGER NULL,
                updated_at_utc TEXT NOT NULL,
                root_max_attempts INTEGER NOT NULL DEFAULT 3
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_plan_due
                ON runtime_plan (next_fire_at_unix_ms)
                WHERE enabled = 1 AND next_fire_at_unix_ms IS NOT NULL;

            CREATE TABLE IF NOT EXISTS runtime_plan_occurrence (
                plan_id TEXT NOT NULL,
                scheduled_fire_unix_ms INTEGER NOT NULL,
                run_id INTEGER NULL,
                replaced_run_id INTEGER NULL,
                status TEXT NOT NULL,
                fired_at_utc TEXT NOT NULL,
                PRIMARY KEY (plan_id, scheduled_fire_unix_ms)
            );

            CREATE TABLE IF NOT EXISTS assets_object (
                tenant_id TEXT NOT NULL,
                sha256_digest TEXT NOT NULL,
                store_id TEXT NOT NULL,
                bucket TEXT NOT NULL,
                object_key TEXT NOT NULL,
                length_bytes INTEGER NOT NULL,
                content_type TEXT NULL,
                created_at_utc TEXT NOT NULL,
                PRIMARY KEY (tenant_id, sha256_digest)
            );

            CREATE TABLE IF NOT EXISTS assets_reference (
                reference_id INTEGER PRIMARY KEY AUTOINCREMENT,
                tenant_id TEXT NOT NULL,
                run_id INTEGER NULL,
                task_id INTEGER NULL,
                sha256_digest TEXT NOT NULL,
                source_uri TEXT NOT NULL,
                authorization_scope TEXT NOT NULL,
                etag TEXT NULL,
                created_at_utc TEXT NOT NULL,
                FOREIGN KEY (tenant_id, sha256_digest) REFERENCES assets_object(tenant_id, sha256_digest)
            );

            CREATE INDEX IF NOT EXISTS ix_assets_reference_task
                ON assets_reference (tenant_id, task_id);

            CREATE TABLE IF NOT EXISTS assets_download_checkpoint (
                tenant_id TEXT NOT NULL,
                asset_key TEXT NOT NULL,
                source_uri TEXT NOT NULL,
                authorization_scope TEXT NOT NULL,
                strong_etag TEXT NULL,
                total_length INTEGER NULL,
                flushed_bytes INTEGER NOT NULL,
                partial_chunk_hashes_json TEXT NOT NULL DEFAULT '[]',
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (tenant_id, asset_key)
            );

            CREATE TABLE IF NOT EXISTS frontier_segment_manifest (
                segment_id INTEGER PRIMARY KEY,
                partition_id INTEGER NOT NULL,
                store_id TEXT NOT NULL,
                object_key TEXT NOT NULL,
                manifest_generation INTEGER NOT NULL,
                format_version INTEGER NOT NULL,
                layout_kind INTEGER NOT NULL,
                record_count INTEGER NOT NULL,
                byte_length INTEGER NOT NULL,
                checksum_sha256 TEXT NOT NULL,
                status INTEGER NOT NULL,
                sealed_at_utc TEXT NOT NULL,
                retiring_at_utc TEXT NULL
            );

            CREATE TABLE IF NOT EXISTS frontier_segment_read_lease (
                lease_id INTEGER PRIMARY KEY AUTOINCREMENT,
                segment_id INTEGER NOT NULL,
                manifest_generation INTEGER NOT NULL,
                acquired_at_utc TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_frontier_segment_read_lease_seg_gen
                ON frontier_segment_read_lease (segment_id, manifest_generation);

            CREATE TABLE IF NOT EXISTS frontier_segment_retirement (
                retirement_id INTEGER PRIMARY KEY AUTOINCREMENT,
                segment_id INTEGER NOT NULL,
                manifest_generation INTEGER NOT NULL,
                store_id TEXT NOT NULL,
                object_key TEXT NOT NULL,
                retired_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS frontier_block (
                block_id INTEGER PRIMARY KEY,
                run_id INTEGER NOT NULL REFERENCES runtime_run(run_id),
                partition_id INTEGER NOT NULL,
                segment_id INTEGER NOT NULL REFERENCES frontier_segment_manifest(segment_id),
                manifest_generation INTEGER NOT NULL,
                layout_kind INTEGER NOT NULL,
                start_ordinal INTEGER NOT NULL,
                end_ordinal_exclusive INTEGER NOT NULL,
                cursor_ordinal INTEGER NOT NULL,
                total_count INTEGER NOT NULL,
                expanded_count INTEGER NOT NULL DEFAULT 0,
                cancelled_count INTEGER NOT NULL DEFAULT 0,
                priority INTEGER NOT NULL,
                due_at_unix_ms INTEGER NULL,
                block_digest TEXT NOT NULL,
                created_at_utc TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_frontier_block_run
                ON frontier_block (run_id);

            CREATE TABLE IF NOT EXISTS frontier_block_override (
                block_id INTEGER NOT NULL REFERENCES frontier_block(block_id),
                local_ordinal INTEGER NOT NULL,
                override_kind INTEGER NOT NULL,
                new_priority INTEGER NULL,
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (block_id, local_ordinal)
            );

            CREATE TABLE IF NOT EXISTS runtime_http_validator_cache (
                tenant_id TEXT NOT NULL,
                source_id TEXT NOT NULL,
                authorization_scope TEXT NOT NULL,
                representation_key TEXT NOT NULL,
                vary_signature TEXT NOT NULL,
                parser_schema_version INTEGER NOT NULL,
                etag TEXT NULL,
                last_modified_at_utc TEXT NULL,
                content_sha256 TEXT NOT NULL,
                cached_payload_json BLOB NULL,
                business_hash TEXT NULL,
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (tenant_id, source_id, authorization_scope, representation_key, vary_signature, parser_schema_version)
            );

            CREATE TABLE IF NOT EXISTS runtime_entity_state (
                tenant_id TEXT NOT NULL,
                source_id TEXT NOT NULL,
                entity_type TEXT NOT NULL,
                entity_key TEXT NOT NULL,
                entity_version INTEGER NOT NULL,
                business_hash TEXT NOT NULL,
                parser_schema_version INTEGER NOT NULL,
                payload_json BLOB NOT NULL,
                last_checked_at_utc TEXT NOT NULL,
                last_changed_at_utc TEXT NOT NULL,
                PRIMARY KEY (tenant_id, source_id, entity_type, entity_key)
            );

            CREATE TABLE IF NOT EXISTS runtime_entity_history (
                history_id INTEGER PRIMARY KEY AUTOINCREMENT,
                tenant_id TEXT NOT NULL,
                source_id TEXT NOT NULL,
                entity_type TEXT NOT NULL,
                entity_key TEXT NOT NULL,
                entity_version INTEGER NOT NULL,
                business_hash TEXT NOT NULL,
                parser_schema_version INTEGER NOT NULL,
                payload_json BLOB NOT NULL,
                run_id INTEGER NOT NULL,
                task_id INTEGER NOT NULL,
                changed_at_utc TEXT NOT NULL,
                UNIQUE (tenant_id, source_id, entity_type, entity_key, entity_version)
            );

            CREATE TABLE IF NOT EXISTS events_inbox (
                consumer_id TEXT NOT NULL,
                event_id INTEGER NOT NULL,
                processed_at_utc TEXT NOT NULL,
                PRIMARY KEY (consumer_id, event_id)
            );

            CREATE TABLE IF NOT EXISTS events_subscription (
                subscription_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                kind INTEGER NOT NULL,
                destination TEXT NOT NULL,
                secret_ref TEXT NULL,
                event_type_filter TEXT NULL,
                is_active INTEGER NOT NULL,
                created_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS events_delivery (
                delivery_id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id INTEGER NOT NULL,
                subscription_id TEXT NOT NULL,
                attempt_number INTEGER NOT NULL,
                status INTEGER NOT NULL,
                next_retry_at_utc TEXT NULL,
                error_message TEXT NULL,
                attempted_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cluster_rebalance (
                operation_id TEXT PRIMARY KEY,
                partition_id INTEGER NOT NULL,
                old_owner TEXT NULL,
                new_owner TEXT NOT NULL,
                old_epoch INTEGER NOT NULL,
                new_epoch INTEGER NOT NULL,
                phase INTEGER NOT NULL,
                checkpoint_json TEXT NULL,
                updated_at_utc TEXT NOT NULL,
                source_incarnation INTEGER NOT NULL DEFAULT 0,
                source_epoch INTEGER NOT NULL DEFAULT 0,
                target_incarnation INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS cluster_route_manifest (
                route_revision INTEGER PRIMARY KEY,
                virtual_bucket_count INTEGER NOT NULL,
                manifest_json TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS frontier_shard_transfer (
                transfer_id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id INTEGER NOT NULL,
                source_task_id INTEGER NOT NULL,
                source_shard_id TEXT NOT NULL,
                target_shard_id TEXT NOT NULL,
                target_partition_id INTEGER NOT NULL,
                dedup_scope_json TEXT NOT NULL,
                canonical_key BLOB NOT NULL,
                fingerprint_hi INTEGER NOT NULL,
                fingerprint_lo INTEGER NOT NULL,
                spec_json BLOB NOT NULL,
                status INTEGER NOT NULL DEFAULT 0,
                created_at_utc TEXT NOT NULL,
                acknowledged_at_utc TEXT NULL
            );

            CREATE TABLE IF NOT EXISTS frontier_shard_transfer_inbox (
                source_shard_id TEXT NOT NULL,
                transfer_id INTEGER NOT NULL,
                target_task_id INTEGER NOT NULL,
                accepted_at_utc TEXT NOT NULL,
                PRIMARY KEY (source_shard_id, transfer_id)
            );

            CREATE TABLE IF NOT EXISTS runtime_plugin_version (
                package_id TEXT NOT NULL,
                version TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                sdk_version TEXT NOT NULL,
                entry_assembly TEXT NOT NULL,
                entry_type TEXT NOT NULL,
                manifest_json TEXT NOT NULL,
                spider_ids_json TEXT NOT NULL DEFAULT '[]',
                artifact_path TEXT NOT NULL,
                lifecycle_state INTEGER NOT NULL,
                is_default_active INTEGER NOT NULL DEFAULT 0,
                is_dev_session INTEGER NOT NULL DEFAULT 0,
                dev_session_id TEXT NULL,
                expires_at_unix_ms INTEGER NULL,
                failure_reason TEXT NULL,
                revision INTEGER NOT NULL DEFAULT 1,
                updated_at_utc TEXT NOT NULL,
                operations_metadata_json TEXT NULL,
                PRIMARY KEY (package_id, version, content_hash)
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_plugin_version_prod
                ON runtime_plugin_version (package_id, version)
                WHERE is_dev_session = 0;

            CREATE INDEX IF NOT EXISTS ix_runtime_plugin_version_default
                ON runtime_plugin_version (is_default_active, is_dev_session, lifecycle_state);

            CREATE INDEX IF NOT EXISTS ix_runtime_plugin_version_dev_expires
                ON runtime_plugin_version (is_dev_session, expires_at_unix_ms)
                WHERE is_dev_session = 1;

            CREATE TABLE IF NOT EXISTS runtime_invocation (
                invocation_id INTEGER PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                solution_id TEXT NOT NULL,
                spider_id TEXT NOT NULL,
                operation_id TEXT NOT NULL,
                run_id INTEGER NOT NULL REFERENCES runtime_run(run_id),
                root_task_id INTEGER NOT NULL REFERENCES runtime_task(task_id),
                business_key TEXT NULL,
                idempotency_key TEXT NOT NULL,
                request_body_sha256 TEXT NOT NULL,
                created_at_utc TEXT NOT NULL
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_invocation_tenant_idem
                ON runtime_invocation (tenant_id, idempotency_key);

            CREATE INDEX IF NOT EXISTS ix_runtime_invocation_run
                ON runtime_invocation (run_id);

            CREATE TABLE IF NOT EXISTS runtime_control_operation (
                operation_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                operation_kind TEXT NOT NULL,
                target_id TEXT NOT NULL,
                idempotency_key TEXT NULL,
                request_body_sha256 TEXT NOT NULL,
                status INTEGER NOT NULL,
                target_state TEXT NOT NULL,
                applied_revision INTEGER NULL,
                detail_json TEXT NOT NULL DEFAULT '{}',
                created_at_utc TEXT NOT NULL,
                completed_at_utc TEXT NULL
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_control_operation_idem
                ON runtime_control_operation (tenant_id, operation_kind, target_id, idempotency_key)
                WHERE idempotency_key IS NOT NULL;

            CREATE TABLE IF NOT EXISTS runtime_run_event (
                event_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id INTEGER NOT NULL REFERENCES runtime_run(run_id),
                tenant_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload_json BLOB NOT NULL,
                occurred_at_utc TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_run_event_run_seq
                ON runtime_run_event (run_id, event_seq);

            CREATE TABLE IF NOT EXISTS runtime_tenant_fairness (
                tenant_id TEXT PRIMARY KEY,
                last_claim_seq INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS runtime_tenant_secret (
                tenant_id TEXT NOT NULL,
                secret_ref TEXT NOT NULL,
                key_id TEXT NOT NULL,
                nonce BLOB NOT NULL,
                tag BLOB NOT NULL,
                ciphertext BLOB NOT NULL,
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (tenant_id, secret_ref)
            );

            CREATE TABLE IF NOT EXISTS runtime_task_failure_event (
                failure_event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                tenant_id TEXT NOT NULL,
                run_id INTEGER NOT NULL,
                spider_id TEXT NOT NULL,
                spider_version TEXT NOT NULL,
                task_id INTEGER NOT NULL,
                attempt_epoch INTEGER NOT NULL,
                event_kind TEXT NOT NULL,
                worker_id TEXT NULL,
                worker_incarnation INTEGER NULL,
                business_key TEXT NULL,
                error_category TEXT NULL,
                error_message TEXT NULL,
                occurred_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cluster_placement_reservation (
                reservation_id TEXT PRIMARY KEY,
                operation_id TEXT NOT NULL UNIQUE,
                worker_id TEXT NOT NULL,
                worker_incarnation INTEGER NOT NULL,
                reserved_slots INTEGER NOT NULL,
                expires_at_utc TEXT NOT NULL,
                is_bound INTEGER NOT NULL DEFAULT 0,
                updated_at_utc TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_cluster_placement_reservation_worker
                ON cluster_placement_reservation (worker_id, worker_incarnation, is_bound, expires_at_utc);

            CREATE TABLE IF NOT EXISTS runtime_plan_ownership (
                plan_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                created_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS events_subscription_ownership (
                subscription_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                created_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runtime_dataset_registry (
                tenant_id TEXT NOT NULL,
                schema_id TEXT NOT NULL,
                table_name TEXT NOT NULL,
                spider_id TEXT NULL,
                display_name TEXT NOT NULL,
                columns_json TEXT NOT NULL DEFAULT '[]',
                row_count INTEGER NOT NULL DEFAULT 0,
                latest_run_id INTEGER NULL,
                latest_collected_at_utc TEXT NULL,
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (tenant_id, schema_id)
            );

            CREATE TABLE IF NOT EXISTS runtime_http_exchange (
                exchange_id INTEGER PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                run_id INTEGER NOT NULL,
                task_id INTEGER NOT NULL,
                attempt_epoch INTEGER NOT NULL,
                hop_index INTEGER NOT NULL DEFAULT 0,
                worker_id TEXT NOT NULL,
                worker_incarnation INTEGER NOT NULL,
                worker_host TEXT NOT NULL,
                worker_ip TEXT NULL,
                partition_id INTEGER NOT NULL DEFAULT 0,
                scheme TEXT NOT NULL,
                method TEXT NOT NULL,
                url TEXT NOT NULL,
                origin_host TEXT NOT NULL,
                final_url TEXT NULL,
                remote_ip TEXT NULL,
                protocol_version TEXT NULL,
                request_headers_json TEXT NOT NULL,
                request_content_type TEXT NULL,
                request_bytes INTEGER NOT NULL DEFAULT 0,
                request_body TEXT NULL,
                request_body_truncated INTEGER NOT NULL DEFAULT 0,
                status_code INTEGER NULL,
                response_headers_json TEXT NULL,
                response_content_type TEXT NULL,
                response_bytes INTEGER NOT NULL DEFAULT 0,
                response_body TEXT NULL,
                response_body_truncated INTEGER NOT NULL DEFAULT 0,
                started_at_utc TEXT NOT NULL,
                completed_at_utc TEXT NOT NULL,
                admission_wait_ms REAL NULL,
                connect_headers_ms REAL NULL,
                body_read_ms REAL NULL,
                duration_ms REAL NOT NULL,
                error_category TEXT NULL,
                error_message TEXT NULL,
                expires_at_utc TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_http_exchange_run_started
                ON runtime_http_exchange (run_id, started_at_utc DESC, exchange_id DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_http_exchange_task_attempt_hop
                ON runtime_http_exchange (task_id, attempt_epoch, hop_index);

            CREATE INDEX IF NOT EXISTS ix_runtime_http_exchange_tenant_status_started
                ON runtime_http_exchange (tenant_id, status_code, started_at_utc DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_http_exchange_worker_started
                ON runtime_http_exchange (worker_id, started_at_utc DESC);

            INSERT OR IGNORE INTO runtime_schema_migrations (version, applied_at_utc)
            VALUES (1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (2, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (3, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (4, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (5, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (6, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (7, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (8, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (9, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (10, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (11, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (12, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (13, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                   (14, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));
            """;

        await using SqliteCommand cmd = connection.CreateCommand();
        cmd.CommandText = ddl;
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

        await EnsureColumnExistsAsync(connection, "cluster_partition", "owner_incarnation", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "cluster_quota_grant", "returned_unused", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "cluster_quota_grant", "completed", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "cluster_quota_grant", "scope_keys_json", "TEXT NOT NULL DEFAULT '[]'", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_task", "block_id", "INTEGER NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_task", "block_ordinal", "INTEGER NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "events_outbox", "last_error", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "events_outbox", "updated_at_utc", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "events_outbox", "tenant_id", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "events_outbox", "claim_epoch", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_plan", "target_operation", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_plan", "input_json", "BLOB NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_plan", "source_id", "TEXT NOT NULL DEFAULT 'scheduled'", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_plan", "authorization_scope", "TEXT NOT NULL DEFAULT 'default'", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_plan", "seal_input", "INTEGER NOT NULL DEFAULT 1", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_plan", "root_max_attempts", "INTEGER NOT NULL DEFAULT 3", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "assets_reference", "business_key", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "assets_reference", "file_name", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "assets_reference", "idempotency_key", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "cluster_rebalance", "source_incarnation", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "cluster_rebalance", "source_epoch", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "cluster_rebalance", "target_incarnation", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_plugin_version", "operations_metadata_json", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_run", "started_at", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_run", "terminal_at", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_run", "source_kind", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_run", "plan_id", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_run", "routing_policy_json", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_plan_occurrence", "fire_id", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_plan_occurrence", "reason", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "cluster_worker", "activity_json", "BLOB NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "cluster_worker", "telemetry_updated_at", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "commit_idempotency_key", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "resulting_state", "INTEGER NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "queue_wait_ms", "REAL NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "quota_wait_ms", "REAL NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "http_ms", "REAL NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "playwright_ms", "REAL NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "download_ms", "REAL NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "parse_ms", "REAL NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "commit_ms", "REAL NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "http_status_code", "INTEGER NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_attempt", "response_bytes", "INTEGER NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "cluster_resource_policy", "is_inherited_default", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "assets_download_checkpoint", "version", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "frontier_segment_read_lease", "lease_until_utc", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "events_inbox", "status", "INTEGER NOT NULL DEFAULT 1", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "events_inbox", "processing_epoch", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "events_inbox", "lease_until_utc", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_result", "spider_id", "TEXT NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_result", "attempt_epoch", "INTEGER NULL", ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(connection, "runtime_result", "primary_exchange_id", "INTEGER NULL", ct).ConfigureAwait(false);

        await using SqliteCommand idxCmd = connection.CreateCommand();
        idxCmd.CommandText = """
            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_task_block_ordinal
                ON runtime_task (block_id, block_ordinal)
                WHERE block_id IS NOT NULL;

            CREATE UNIQUE INDEX IF NOT EXISTS ux_assets_reference_run_idem
                ON assets_reference (tenant_id, run_id, idempotency_key)
                WHERE run_id IS NOT NULL AND idempotency_key IS NOT NULL;

            CREATE INDEX IF NOT EXISTS ix_events_outbox_due_v10
                ON events_outbox (available_at_utc, event_id)
                WHERE delivery_state IN (0, 2, 4);

            CREATE INDEX IF NOT EXISTS ix_runtime_run_tenant_created
                ON runtime_run (tenant_id, created_at_utc DESC, run_id DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_run_state_created
                ON runtime_run (state, created_at_utc DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_plan_occurrence_plan_fire
                ON runtime_plan_occurrence (plan_id, scheduled_fire_unix_ms DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_task_failure_event_tenant_occurred
                ON runtime_task_failure_event (tenant_id, occurred_at DESC, failure_event_id DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_task_failure_event_run_occurred
                ON runtime_task_failure_event (run_id, occurred_at DESC, failure_event_id DESC);

            CREATE INDEX IF NOT EXISTS ix_assets_reference_run
                ON assets_reference (tenant_id, run_id, reference_id)
                WHERE run_id IS NOT NULL;

            CREATE INDEX IF NOT EXISTS ix_frontier_segment_read_lease_seg_gen_until
                ON frontier_segment_read_lease (segment_id, manifest_generation, lease_until_utc);

            UPDATE events_outbox
            SET tenant_id = (
                SELECT r.tenant_id
                FROM runtime_run r
                WHERE r.run_id = events_outbox.run_id
            )
            WHERE tenant_id IS NULL;

            INSERT OR IGNORE INTO runtime_plan_ownership (plan_id, tenant_id, created_at_utc)
            SELECT plan_id, tenant_id, updated_at_utc
            FROM runtime_plan;

            INSERT OR IGNORE INTO events_subscription_ownership (subscription_id, tenant_id, created_at_utc)
            SELECT subscription_id, tenant_id, created_at_utc
            FROM events_subscription;
            """;
        await idxCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask EnsureColumnExistsAsync(
        SqliteConnection connection,
        string tableName,
        string columnName,
        string columnDefinition,
        CancellationToken ct)
    {
        await using SqliteCommand check = connection.CreateCommand();
        check.CommandText = $"PRAGMA table_info({tableName});";
        await using SqliteDataReader reader = await check.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            if (string.Equals(reader.GetString(1), columnName, StringComparison.OrdinalIgnoreCase))
            {
                return;
            }
        }

        await reader.CloseAsync().ConfigureAwait(false);
        await using SqliteCommand alter = connection.CreateCommand();
        alter.CommandText = $"ALTER TABLE {tableName} ADD COLUMN {columnName} {columnDefinition};";
        await alter.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    internal static async ValueTask ConfigureConnectionPragmasAsync(SqliteConnection connection, CancellationToken ct)
    {
        await using SqliteCommand pragma = connection.CreateCommand();
        pragma.CommandText = """
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = FULL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;
            """;
        await pragma.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }
}
