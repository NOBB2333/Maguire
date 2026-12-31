using Npgsql;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Idempotent multi-schema DDL migrator for the production PostgreSQL frontier store
/// (<c>TECHNICAL-SPEC.md</c> §13.2). Creates <c>runtime</c>, <c>frontier</c>, <c>cluster</c>,
/// <c>assets</c>, and <c>events</c> schemas and all authoritative tables/partial indexes.
/// </summary>
public static class PostgresDatabaseMigrator
{
    /// <summary>
    /// Current schema migration version applied by this migrator.
    /// </summary>
    public const int CurrentSchemaVersion = 14;

    /// <summary>
    /// Applies idempotent multi-schema DDL migrations using <paramref name="connectionString"/>.
    /// </summary>
    public static async ValueTask MigrateAsync(string connectionString, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        await using NpgsqlDataSource dataSource = NpgsqlDataSource.Create(connectionString);
        await MigrateAsync(dataSource, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Applies idempotent multi-schema DDL migrations using an existing <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public static async ValueTask MigrateAsync(NpgsqlDataSource dataSource, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);

        await using NpgsqlConnection conn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        // Lock-free fast path: when all current V11 tables and additive columns are already present,
        // skip executing ALTER TABLE ... ADD COLUMN IF NOT EXISTS (which acquires ACCESS EXCLUSIVE
        // locks in PostgreSQL even as a no-op and can deadlock with live workers/coordinators).
        if (await IsSchemaUpToDateAsync(conn, tx: null, ct).ConfigureAwait(false))
        {
            return;
        }

        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Serialize concurrent cold-start migrations across processes.
        await using (NpgsqlCommand lockCmd = new("SELECT pg_advisory_xact_lock(hashtext('maguire.schema.migrate'));", conn, tx))
        {
            _ = await lockCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        }

        if (await IsSchemaUpToDateAsync(conn, tx, ct).ConfigureAwait(false))
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return;
        }

        const string ddl = """
            CREATE SCHEMA IF NOT EXISTS runtime;
            CREATE SCHEMA IF NOT EXISTS frontier;
            CREATE SCHEMA IF NOT EXISTS cluster;
            CREATE SCHEMA IF NOT EXISTS assets;
            CREATE SCHEMA IF NOT EXISTS events;

            CREATE TABLE IF NOT EXISTS runtime.schema_migrations (
                version INT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
            );

            CREATE TABLE IF NOT EXISTS runtime.id_allocator (
                namespace TEXT PRIMARY KEY,
                next_id BIGINT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runtime.run (
                run_id BIGINT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                solution_id TEXT NOT NULL,
                spider_id TEXT NOT NULL,
                package_id TEXT NOT NULL,
                spider_version TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                state INT NOT NULL,
                pause_mode INT NULL,
                generation BIGINT NOT NULL,
                command_revision BIGINT NOT NULL,
                is_input_sealed BOOLEAN NOT NULL DEFAULT FALSE,
                idempotency_key TEXT NULL,
                discovered_count BIGINT NOT NULL DEFAULT 0,
                duplicate_count BIGINT NOT NULL DEFAULT 0,
                created_at TIMESTAMPTZ NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_run_idempotency
                ON runtime.run (idempotency_key)
                WHERE idempotency_key IS NOT NULL;

            CREATE INDEX IF NOT EXISTS ix_runtime_run_state_updated
                ON runtime.run (state, updated_at);

            CREATE TABLE IF NOT EXISTS runtime.task (
                task_id BIGINT PRIMARY KEY,
                partition_id INT NOT NULL,
                run_id BIGINT NOT NULL REFERENCES runtime.run(run_id),
                parent_task_id BIGINT NULL,
                task_kind INT NOT NULL,
                state INT NOT NULL,
                priority_bucket INT NOT NULL,
                available_at TIMESTAMPTZ NOT NULL,
                deadline_at TIMESTAMPTZ NULL,
                lease_owner TEXT NULL,
                lease_owner_incarnation BIGINT NULL,
                lease_partition_epoch BIGINT NOT NULL DEFAULT 0,
                lease_epoch BIGINT NOT NULL DEFAULT 0,
                lease_until TIMESTAMPTZ NULL,
                attempt_count INT NOT NULL DEFAULT 0,
                max_attempts INT NOT NULL,
                business_key TEXT NULL,
                source_id TEXT NOT NULL,
                authorization_scope TEXT NOT NULL,
                session_affinity_key TEXT NULL,
                target_name TEXT NOT NULL,
                schema_id TEXT NOT NULL,
                spec_json BYTEA NOT NULL,
                last_error_category TEXT NULL,
                last_error_message TEXT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_task_ready
                ON runtime.task (partition_id, priority_bucket DESC, available_at, task_id)
                WHERE state = 1;

            CREATE INDEX IF NOT EXISTS ix_runtime_task_lease_expiry
                ON runtime.task (lease_until)
                WHERE state IN (2, 3);

            CREATE INDEX IF NOT EXISTS ix_runtime_task_retry_due
                ON runtime.task (partition_id, available_at)
                WHERE state = 5;

            CREATE INDEX IF NOT EXISTS ix_runtime_task_run_state
                ON runtime.task (run_id, state);

            CREATE TABLE IF NOT EXISTS runtime.attempt (
                task_id BIGINT NOT NULL,
                lease_epoch BIGINT NOT NULL,
                run_id BIGINT NOT NULL,
                worker_id TEXT NOT NULL,
                worker_incarnation BIGINT NOT NULL,
                outcome INT NULL,
                error_category TEXT NULL,
                error_message TEXT NULL,
                claimed_at TIMESTAMPTZ NOT NULL,
                completed_at TIMESTAMPTZ NULL,
                PRIMARY KEY (task_id, lease_epoch)
            );

            CREATE TABLE IF NOT EXISTS runtime.result (
                result_id BIGSERIAL PRIMARY KEY,
                run_id BIGINT NOT NULL,
                task_id BIGINT NOT NULL,
                idempotency_key TEXT NOT NULL,
                business_key TEXT NULL,
                schema_id TEXT NOT NULL,
                payload_json BYTEA NOT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                UNIQUE (run_id, idempotency_key)
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_result_run_bk
                ON runtime.result (run_id, business_key);

            CREATE TABLE IF NOT EXISTS runtime.checkpoint (
                run_id BIGINT NOT NULL,
                task_id BIGINT NOT NULL,
                cursor_name TEXT NOT NULL,
                sequence_number BIGINT NOT NULL,
                state_json BYTEA NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (run_id, cursor_name)
            );

            CREATE TABLE IF NOT EXISTS frontier.key_index (
                scope_key TEXT NOT NULL,
                fingerprint_hi BIGINT NOT NULL,
                fingerprint_lo BIGINT NOT NULL,
                collision_ordinal INT NOT NULL,
                canonical_key BYTEA NOT NULL,
                task_id BIGINT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (scope_key, fingerprint_hi, fingerprint_lo, collision_ordinal)
            );

            CREATE TABLE IF NOT EXISTS events.outbox (
                event_id BIGINT PRIMARY KEY,
                run_id BIGINT NOT NULL,
                task_id BIGINT NOT NULL,
                event_type TEXT NOT NULL,
                payload_json BYTEA NOT NULL,
                delivery_state INT NOT NULL DEFAULT 0,
                attempts INT NOT NULL DEFAULT 0,
                available_at TIMESTAMPTZ NOT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                claim_epoch BIGINT NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS cluster.worker (
                worker_id TEXT PRIMARY KEY,
                incarnation BIGINT NOT NULL,
                zone TEXT NULL,
                capabilities_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                plugin_versions_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                capacity_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                state INT NOT NULL,
                last_seen TIMESTAMPTZ NOT NULL,
                telemetry_seq BIGINT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cluster.partition (
                partition_id INT PRIMARY KEY,
                route_version BIGINT NOT NULL,
                shard_id TEXT NOT NULL,
                owner_id TEXT NULL,
                owner_incarnation BIGINT NOT NULL DEFAULT 0,
                owner_epoch BIGINT NOT NULL DEFAULT 0,
                lease_until TIMESTAMPTZ NULL,
                status TEXT NOT NULL
            );

            ALTER TABLE cluster.partition
                ADD COLUMN IF NOT EXISTS owner_incarnation BIGINT NOT NULL DEFAULT 0;

            CREATE TABLE IF NOT EXISTS cluster.quota_grant (
                grant_id TEXT PRIMARY KEY,
                resource_kind TEXT NOT NULL,
                scope_vector_ref TEXT NOT NULL,
                window_id TEXT NOT NULL,
                worker_id TEXT NOT NULL,
                worker_incarnation BIGINT NOT NULL,
                policy_revision BIGINT NOT NULL,
                quota_epoch BIGINT NOT NULL,
                granted BIGINT NOT NULL,
                consumed_or_returned BIGINT NOT NULL,
                expires_at TIMESTAMPTZ NOT NULL,
                safe_reclaim_state INT NOT NULL,
                returned_unused BIGINT NOT NULL DEFAULT 0,
                completed BIGINT NOT NULL DEFAULT 0,
                scope_keys_json TEXT NOT NULL DEFAULT '[]'
            );

            ALTER TABLE cluster.quota_grant
                ADD COLUMN IF NOT EXISTS returned_unused BIGINT NOT NULL DEFAULT 0;
            ALTER TABLE cluster.quota_grant
                ADD COLUMN IF NOT EXISTS completed BIGINT NOT NULL DEFAULT 0;
            ALTER TABLE cluster.quota_grant
                ADD COLUMN IF NOT EXISTS scope_keys_json TEXT NOT NULL DEFAULT '[]';

            CREATE INDEX IF NOT EXISTS ix_cluster_quota_grant_active_expiry
                ON cluster.quota_grant (expires_at)
                WHERE safe_reclaim_state = 0;

            CREATE INDEX IF NOT EXISTS ix_cluster_quota_grant_worker_active
                ON cluster.quota_grant (worker_id, worker_incarnation)
                WHERE safe_reclaim_state IN (0, 2);

            CREATE TABLE IF NOT EXISTS cluster.resource_policy (
                scope_kind INT NOT NULL,
                scope_id TEXT NOT NULL,
                policy_revision BIGINT NOT NULL,
                max_concurrency INT NOT NULL,
                max_rps DOUBLE PRECISION NULL,
                max_buffered_bytes BIGINT NULL,
                enforcement_state INT NOT NULL,
                active_concurrency INT NOT NULL DEFAULT 0,
                frozen_concurrency INT NOT NULL DEFAULT 0,
                updated_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (scope_kind, scope_id)
            );

            CREATE TABLE IF NOT EXISTS cluster.rate_bucket (
                scope_kind INT NOT NULL,
                scope_id TEXT NOT NULL,
                available_tokens DOUBLE PRECISION NOT NULL,
                last_refill_at TIMESTAMPTZ NOT NULL,
                capacity DOUBLE PRECISION NOT NULL,
                refill_per_sec DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (scope_kind, scope_id)
            );

            CREATE TABLE IF NOT EXISTS cluster.fenced_worker (
                worker_id TEXT PRIMARY KEY,
                max_fenced_incarnation BIGINT NOT NULL,
                fenced_at TIMESTAMPTZ NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runtime.plan (
                plan_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                solution_id TEXT NOT NULL,
                spider_id TEXT NOT NULL,
                package_id TEXT NOT NULL,
                spider_version TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                cron_expression TEXT NULL,
                interval_ms BIGINT NULL,
                one_shot_at TIMESTAMPTZ NULL,
                timezone_id TEXT NOT NULL,
                enabled BOOLEAN NOT NULL,
                misfire_policy INT NOT NULL,
                overlap_policy INT NOT NULL,
                max_catchup_count INT NOT NULL,
                excluded_dates_json TEXT NOT NULL DEFAULT '[]',
                schedule_revision BIGINT NOT NULL,
                idempotency_prefix TEXT NULL,
                next_fire_at TIMESTAMPTZ NULL,
                last_fire_at TIMESTAMPTZ NULL,
                active_run_id BIGINT NULL,
                updated_at TIMESTAMPTZ NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_plan_due
                ON runtime.plan (next_fire_at)
                WHERE enabled = TRUE AND next_fire_at IS NOT NULL;

            CREATE TABLE IF NOT EXISTS runtime.plan_occurrence (
                plan_id TEXT NOT NULL,
                scheduled_fire_utc TIMESTAMPTZ NOT NULL,
                run_id BIGINT NULL,
                replaced_run_id BIGINT NULL,
                status TEXT NOT NULL,
                fired_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (plan_id, scheduled_fire_utc)
            );

            ALTER TABLE runtime.task
                ADD COLUMN IF NOT EXISTS block_id BIGINT NULL;
            ALTER TABLE runtime.task
                ADD COLUMN IF NOT EXISTS block_ordinal BIGINT NULL;
            ALTER TABLE runtime.task
                ADD COLUMN IF NOT EXISTS lease_partition_epoch BIGINT NOT NULL DEFAULT 0;

            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_task_block_ordinal
                ON runtime.task (block_id, block_ordinal)
                WHERE block_id IS NOT NULL;

            CREATE TABLE IF NOT EXISTS assets.object (
                tenant_id TEXT NOT NULL,
                sha256_digest TEXT NOT NULL,
                store_id TEXT NOT NULL,
                bucket TEXT NOT NULL,
                object_key TEXT NOT NULL,
                length_bytes BIGINT NOT NULL,
                content_type TEXT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (tenant_id, sha256_digest)
            );

            CREATE TABLE IF NOT EXISTS assets.reference (
                reference_id BIGSERIAL PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                run_id BIGINT NULL,
                task_id BIGINT NULL,
                sha256_digest TEXT NOT NULL,
                source_uri TEXT NOT NULL,
                authorization_scope TEXT NOT NULL,
                etag TEXT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                FOREIGN KEY (tenant_id, sha256_digest) REFERENCES assets.object(tenant_id, sha256_digest)
            );

            CREATE INDEX IF NOT EXISTS ix_assets_reference_task
                ON assets.reference (tenant_id, task_id);

            CREATE TABLE IF NOT EXISTS assets.download_checkpoint (
                tenant_id TEXT NOT NULL,
                asset_key TEXT NOT NULL,
                source_uri TEXT NOT NULL,
                authorization_scope TEXT NOT NULL,
                strong_etag TEXT NULL,
                total_length BIGINT NULL,
                flushed_bytes BIGINT NOT NULL,
                partial_chunk_hashes_json TEXT NOT NULL DEFAULT '[]',
                updated_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (tenant_id, asset_key)
            );

            CREATE TABLE IF NOT EXISTS frontier.segment_manifest (
                segment_id BIGINT PRIMARY KEY,
                partition_id INT NOT NULL,
                store_id TEXT NOT NULL,
                object_key TEXT NOT NULL,
                manifest_generation BIGINT NOT NULL,
                format_version INT NOT NULL,
                layout_kind INT NOT NULL,
                record_count BIGINT NOT NULL,
                byte_length BIGINT NOT NULL,
                checksum_sha256 TEXT NOT NULL,
                status INT NOT NULL,
                sealed_at TIMESTAMPTZ NOT NULL,
                retiring_at TIMESTAMPTZ NULL
            );

            CREATE TABLE IF NOT EXISTS frontier.segment_read_lease (
                lease_id BIGSERIAL PRIMARY KEY,
                segment_id BIGINT NOT NULL,
                manifest_generation BIGINT NOT NULL,
                acquired_at TIMESTAMPTZ NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_frontier_segment_read_lease_seg_gen
                ON frontier.segment_read_lease (segment_id, manifest_generation);

            CREATE TABLE IF NOT EXISTS frontier.segment_retirement (
                retirement_id BIGSERIAL PRIMARY KEY,
                segment_id BIGINT NOT NULL,
                manifest_generation BIGINT NOT NULL,
                store_id TEXT NOT NULL,
                object_key TEXT NOT NULL,
                retired_at TIMESTAMPTZ NOT NULL
            );

            CREATE TABLE IF NOT EXISTS frontier.block (
                block_id BIGINT PRIMARY KEY,
                run_id BIGINT NOT NULL REFERENCES runtime.run(run_id),
                partition_id INT NOT NULL,
                segment_id BIGINT NOT NULL REFERENCES frontier.segment_manifest(segment_id),
                manifest_generation BIGINT NOT NULL,
                layout_kind INT NOT NULL,
                start_ordinal BIGINT NOT NULL,
                end_ordinal_exclusive BIGINT NOT NULL,
                cursor_ordinal BIGINT NOT NULL,
                total_count BIGINT NOT NULL,
                expanded_count BIGINT NOT NULL DEFAULT 0,
                cancelled_count BIGINT NOT NULL DEFAULT 0,
                priority INT NOT NULL,
                due_at TIMESTAMPTZ NULL,
                block_digest TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_frontier_block_run
                ON frontier.block (run_id);

            CREATE TABLE IF NOT EXISTS frontier.block_override (
                block_id BIGINT NOT NULL REFERENCES frontier.block(block_id),
                local_ordinal BIGINT NOT NULL,
                override_kind INT NOT NULL,
                new_priority INT NULL,
                updated_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (block_id, local_ordinal)
            );

            CREATE TABLE IF NOT EXISTS runtime.http_validator_cache (
                tenant_id TEXT NOT NULL,
                source_id TEXT NOT NULL,
                authorization_scope TEXT NOT NULL,
                representation_key TEXT NOT NULL,
                vary_signature TEXT NOT NULL,
                parser_schema_version INT NOT NULL,
                etag TEXT NULL,
                last_modified_at TIMESTAMPTZ NULL,
                content_sha256 TEXT NOT NULL,
                cached_payload_json BYTEA NULL,
                business_hash TEXT NULL,
                updated_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (tenant_id, source_id, authorization_scope, representation_key, vary_signature, parser_schema_version)
            );

            CREATE TABLE IF NOT EXISTS runtime.entity_state (
                tenant_id TEXT NOT NULL,
                source_id TEXT NOT NULL,
                entity_type TEXT NOT NULL,
                entity_key TEXT NOT NULL,
                entity_version BIGINT NOT NULL,
                business_hash TEXT NOT NULL,
                parser_schema_version INT NOT NULL,
                payload_json BYTEA NOT NULL,
                last_checked_at TIMESTAMPTZ NOT NULL,
                last_changed_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (tenant_id, source_id, entity_type, entity_key)
            );

            CREATE TABLE IF NOT EXISTS runtime.entity_history (
                history_id BIGSERIAL PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                source_id TEXT NOT NULL,
                entity_type TEXT NOT NULL,
                entity_key TEXT NOT NULL,
                entity_version BIGINT NOT NULL,
                business_hash TEXT NOT NULL,
                parser_schema_version INT NOT NULL,
                payload_json BYTEA NOT NULL,
                run_id BIGINT NOT NULL,
                task_id BIGINT NOT NULL,
                changed_at TIMESTAMPTZ NOT NULL,
                UNIQUE (tenant_id, source_id, entity_type, entity_key, entity_version)
            );

            ALTER TABLE events.outbox
                ADD COLUMN IF NOT EXISTS last_error TEXT NULL;
            ALTER TABLE events.outbox
                ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NULL;
            ALTER TABLE events.outbox
                ADD COLUMN IF NOT EXISTS tenant_id TEXT NULL;
            ALTER TABLE events.outbox
                ADD COLUMN IF NOT EXISTS claim_epoch BIGINT NOT NULL DEFAULT 0;

            UPDATE events.outbox o
            SET tenant_id = r.tenant_id
            FROM runtime.run r
            WHERE r.run_id = o.run_id
              AND o.tenant_id IS NULL;

            CREATE INDEX IF NOT EXISTS ix_events_outbox_due
                ON events.outbox (available_at, event_id)
                WHERE delivery_state IN (0, 2);

            CREATE INDEX IF NOT EXISTS ix_events_outbox_due_v10
                ON events.outbox (available_at, event_id)
                WHERE delivery_state IN (0, 2, 4);

            CREATE TABLE IF NOT EXISTS events.outbox_target (
                event_id BIGINT NOT NULL,
                subscription_id TEXT NOT NULL,
                delivery_state INT NOT NULL DEFAULT 0,
                attempts INT NOT NULL DEFAULT 0,
                available_at TIMESTAMPTZ NOT NULL,
                last_error TEXT NULL,
                updated_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (event_id, subscription_id)
            );

            CREATE TABLE IF NOT EXISTS events.inbox (
                consumer_id TEXT NOT NULL,
                event_id BIGINT NOT NULL,
                processed_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (consumer_id, event_id)
            );

            CREATE TABLE IF NOT EXISTS events.subscription (
                subscription_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                kind INT NOT NULL,
                destination TEXT NOT NULL,
                secret_ref TEXT NULL,
                event_type_filter TEXT NULL,
                is_active BOOLEAN NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            );

            CREATE TABLE IF NOT EXISTS events.delivery (
                delivery_id BIGSERIAL PRIMARY KEY,
                event_id BIGINT NOT NULL,
                subscription_id TEXT NOT NULL,
                attempt_number INT NOT NULL,
                status INT NOT NULL,
                next_retry_at TIMESTAMPTZ NULL,
                error_message TEXT NULL,
                attempted_at TIMESTAMPTZ NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_events_delivery_event
                ON events.delivery (event_id, attempt_number);

            CREATE TABLE IF NOT EXISTS cluster.rebalance (
                operation_id TEXT PRIMARY KEY,
                partition_id INT NOT NULL,
                old_owner TEXT NULL,
                new_owner TEXT NOT NULL,
                old_epoch BIGINT NOT NULL,
                new_epoch BIGINT NOT NULL,
                phase INT NOT NULL,
                checkpoint_json TEXT NULL,
                updated_at TIMESTAMPTZ NOT NULL,
                source_incarnation BIGINT NOT NULL DEFAULT 0,
                source_epoch BIGINT NOT NULL DEFAULT 0,
                target_incarnation BIGINT NOT NULL DEFAULT 0
            );

            ALTER TABLE cluster.rebalance
                ADD COLUMN IF NOT EXISTS source_incarnation BIGINT NOT NULL DEFAULT 0;
            ALTER TABLE cluster.rebalance
                ADD COLUMN IF NOT EXISTS source_epoch BIGINT NOT NULL DEFAULT 0;
            ALTER TABLE cluster.rebalance
                ADD COLUMN IF NOT EXISTS target_incarnation BIGINT NOT NULL DEFAULT 0;

            CREATE INDEX IF NOT EXISTS ix_cluster_rebalance_phase
                ON cluster.rebalance (phase, updated_at);

            CREATE TABLE IF NOT EXISTS cluster.route_manifest (
                route_revision BIGINT PRIMARY KEY,
                virtual_bucket_count INT NOT NULL,
                manifest_json TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL
            );

            CREATE TABLE IF NOT EXISTS frontier.shard_transfer (
                transfer_id BIGSERIAL PRIMARY KEY,
                run_id BIGINT NOT NULL,
                source_task_id BIGINT NOT NULL,
                source_shard_id TEXT NOT NULL,
                target_shard_id TEXT NOT NULL,
                target_partition_id INT NOT NULL,
                dedup_scope_json TEXT NOT NULL,
                canonical_key BYTEA NOT NULL,
                fingerprint_hi BIGINT NOT NULL,
                fingerprint_lo BIGINT NOT NULL,
                spec_json BYTEA NOT NULL,
                status INT NOT NULL DEFAULT 0,
                created_at TIMESTAMPTZ NOT NULL,
                acknowledged_at TIMESTAMPTZ NULL,
                claimed_until TIMESTAMPTZ NULL
            );

            ALTER TABLE frontier.shard_transfer
                ADD COLUMN IF NOT EXISTS claimed_until TIMESTAMPTZ NULL;

            CREATE INDEX IF NOT EXISTS ix_frontier_shard_transfer_run_pending
                ON frontier.shard_transfer (run_id, status)
                WHERE status = 0;

            CREATE INDEX IF NOT EXISTS ix_frontier_shard_transfer_claimable_v10
                ON frontier.shard_transfer (transfer_id)
                WHERE status = 0;

            CREATE TABLE IF NOT EXISTS frontier.shard_transfer_inbox (
                source_shard_id TEXT NOT NULL,
                transfer_id BIGINT NOT NULL,
                target_task_id BIGINT NOT NULL,
                accepted_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (source_shard_id, transfer_id)
            );

            CREATE TABLE IF NOT EXISTS runtime.plugin_version (
                package_id TEXT NOT NULL,
                version TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                sdk_version TEXT NOT NULL,
                entry_assembly TEXT NOT NULL,
                entry_type TEXT NOT NULL,
                manifest_json TEXT NOT NULL,
                spider_ids_json TEXT NOT NULL DEFAULT '[]',
                artifact_path TEXT NOT NULL,
                lifecycle_state INT NOT NULL,
                is_default_active BOOLEAN NOT NULL DEFAULT FALSE,
                is_dev_session BOOLEAN NOT NULL DEFAULT FALSE,
                dev_session_id TEXT NULL,
                expires_at TIMESTAMPTZ NULL,
                failure_reason TEXT NULL,
                revision BIGINT NOT NULL DEFAULT 1,
                updated_at TIMESTAMPTZ NOT NULL,
                operations_metadata_json TEXT NULL,
                PRIMARY KEY (package_id, version, content_hash)
            );

            ALTER TABLE runtime.plugin_version
                ADD COLUMN IF NOT EXISTS operations_metadata_json TEXT NULL;

            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_plugin_version_prod
                ON runtime.plugin_version (package_id, version)
                WHERE is_dev_session = FALSE;

            CREATE INDEX IF NOT EXISTS ix_runtime_plugin_version_default
                ON runtime.plugin_version (is_default_active, is_dev_session, lifecycle_state);

            CREATE INDEX IF NOT EXISTS ix_runtime_plugin_version_dev_expires
                ON runtime.plugin_version (is_dev_session, expires_at)
                WHERE is_dev_session = TRUE;

            CREATE TABLE IF NOT EXISTS runtime.invocation (
                invocation_id BIGINT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                solution_id TEXT NOT NULL,
                spider_id TEXT NOT NULL,
                operation_id TEXT NOT NULL,
                run_id BIGINT NOT NULL REFERENCES runtime.run(run_id),
                root_task_id BIGINT NOT NULL REFERENCES runtime.task(task_id),
                business_key TEXT NULL,
                idempotency_key TEXT NOT NULL,
                request_body_sha256 TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_invocation_tenant_idem
                ON runtime.invocation (tenant_id, idempotency_key);

            CREATE INDEX IF NOT EXISTS ix_runtime_invocation_run
                ON runtime.invocation (run_id);

            CREATE TABLE IF NOT EXISTS runtime.control_operation (
                operation_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                operation_kind TEXT NOT NULL,
                target_id TEXT NOT NULL,
                idempotency_key TEXT NULL,
                request_body_sha256 TEXT NOT NULL,
                status INT NOT NULL,
                target_state TEXT NOT NULL,
                applied_revision BIGINT NULL,
                detail_json TEXT NOT NULL DEFAULT '{}',
                created_at TIMESTAMPTZ NOT NULL,
                completed_at TIMESTAMPTZ NULL
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_control_operation_idem
                ON runtime.control_operation (tenant_id, operation_kind, target_id, idempotency_key)
                WHERE idempotency_key IS NOT NULL;

            CREATE TABLE IF NOT EXISTS runtime.run_event (
                event_seq BIGSERIAL PRIMARY KEY,
                run_id BIGINT NOT NULL REFERENCES runtime.run(run_id),
                tenant_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload_json BYTEA NOT NULL,
                occurred_at TIMESTAMPTZ NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_run_event_run_seq
                ON runtime.run_event (run_id, event_seq);

            ALTER TABLE runtime.plan
                ADD COLUMN IF NOT EXISTS target_operation TEXT NULL;
            ALTER TABLE runtime.plan
                ADD COLUMN IF NOT EXISTS input_json BYTEA NULL;
            ALTER TABLE runtime.plan
                ADD COLUMN IF NOT EXISTS source_id TEXT NOT NULL DEFAULT 'scheduled';
            ALTER TABLE runtime.plan
                ADD COLUMN IF NOT EXISTS authorization_scope TEXT NOT NULL DEFAULT 'default';
            ALTER TABLE runtime.plan
                ADD COLUMN IF NOT EXISTS seal_input BOOLEAN NOT NULL DEFAULT TRUE;
            ALTER TABLE runtime.plan
                ADD COLUMN IF NOT EXISTS root_max_attempts INT NOT NULL DEFAULT 3;

            CREATE TABLE IF NOT EXISTS runtime.tenant_fairness (
                tenant_id TEXT PRIMARY KEY,
                last_claim_seq BIGINT NOT NULL DEFAULT 0
            );

            CREATE SEQUENCE IF NOT EXISTS runtime.tenant_fairness_seq START 1;

            CREATE TABLE IF NOT EXISTS runtime.tenant_secret (
                tenant_id TEXT NOT NULL,
                secret_ref TEXT NOT NULL,
                key_id TEXT NOT NULL,
                nonce BYTEA NOT NULL,
                tag BYTEA NOT NULL,
                ciphertext BYTEA NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (tenant_id, secret_ref)
            );

            ALTER TABLE assets.reference
                ADD COLUMN IF NOT EXISTS business_key TEXT NULL;
            ALTER TABLE assets.reference
                ADD COLUMN IF NOT EXISTS file_name TEXT NULL;
            ALTER TABLE assets.reference
                ADD COLUMN IF NOT EXISTS idempotency_key TEXT NULL;

            CREATE UNIQUE INDEX IF NOT EXISTS ux_assets_reference_run_idem
                ON assets.reference (tenant_id, run_id, idempotency_key)
                WHERE run_id IS NOT NULL AND idempotency_key IS NOT NULL;

            -- Schema V11: additive lifecycle attribution, plan execution decisions, durable failure facts, run asset index, and worker activity columns.
            ALTER TABLE runtime.run
                ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ NULL;
            ALTER TABLE runtime.run
                ADD COLUMN IF NOT EXISTS terminal_at TIMESTAMPTZ NULL;
            ALTER TABLE runtime.run
                ADD COLUMN IF NOT EXISTS source_kind TEXT NULL;
            ALTER TABLE runtime.run
                ADD COLUMN IF NOT EXISTS plan_id TEXT NULL;

            CREATE INDEX IF NOT EXISTS ix_runtime_run_tenant_created
                ON runtime.run (tenant_id, created_at DESC, run_id DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_run_state_created
                ON runtime.run (state, created_at DESC);

            ALTER TABLE runtime.plan_occurrence
                ADD COLUMN IF NOT EXISTS fire_id TEXT NULL;
            ALTER TABLE runtime.plan_occurrence
                ADD COLUMN IF NOT EXISTS reason TEXT NULL;

            CREATE INDEX IF NOT EXISTS ix_runtime_plan_occurrence_plan_fire
                ON runtime.plan_occurrence (plan_id, scheduled_fire_utc DESC);

            CREATE TABLE IF NOT EXISTS runtime.task_failure_event (
                failure_event_id BIGSERIAL PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                run_id BIGINT NOT NULL,
                spider_id TEXT NOT NULL,
                spider_version TEXT NOT NULL,
                task_id BIGINT NOT NULL,
                attempt_epoch BIGINT NOT NULL,
                event_kind TEXT NOT NULL,
                worker_id TEXT NULL,
                worker_incarnation BIGINT NULL,
                business_key TEXT NULL,
                error_category TEXT NULL,
                error_message TEXT NULL,
                occurred_at TIMESTAMPTZ NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_task_failure_event_tenant_occurred
                ON runtime.task_failure_event (tenant_id, occurred_at DESC, failure_event_id DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_task_failure_event_run_occurred
                ON runtime.task_failure_event (run_id, occurred_at DESC, failure_event_id DESC);

            CREATE INDEX IF NOT EXISTS ix_assets_reference_run
                ON assets.reference (tenant_id, run_id, reference_id)
                WHERE run_id IS NOT NULL;

            ALTER TABLE cluster.worker
                ADD COLUMN IF NOT EXISTS activity_json JSONB NULL;
            ALTER TABLE cluster.worker
                ADD COLUMN IF NOT EXISTS telemetry_updated_at TIMESTAMPTZ NULL;

            -- Additive V11 hardening: attempt commit idempotency replay, non-serializing per-partition run counters,
            -- per-run ready index for bounded multi-tenant SKIP LOCKED claims, and wildcard policy inheritance flag.
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS commit_idempotency_key TEXT NULL;
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS resulting_state INT NULL;

            CREATE TABLE IF NOT EXISTS runtime.run_partition_counters (
                run_id BIGINT NOT NULL REFERENCES runtime.run(run_id) ON DELETE CASCADE,
                partition_id INT NOT NULL,
                discovered_count BIGINT NOT NULL DEFAULT 0,
                duplicate_count BIGINT NOT NULL DEFAULT 0,
                updated_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (run_id, partition_id)
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_task_ready_run
                ON runtime.task (partition_id, run_id, priority_bucket DESC, available_at, task_id)
                WHERE state = 1;

            ALTER TABLE cluster.resource_policy
                ADD COLUMN IF NOT EXISTS is_inherited_default BOOLEAN NOT NULL DEFAULT FALSE;

            -- Additive V11 Wave U3 hardening: monotonic asset checkpoint CAS version, L3 segment read lease TTL,
            -- and two-phase inbox Processing lease + ProcessingEpoch crash recovery.
            ALTER TABLE assets.download_checkpoint
                ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;

            ALTER TABLE frontier.segment_read_lease
                ADD COLUMN IF NOT EXISTS lease_until_utc TIMESTAMPTZ NULL;

            CREATE INDEX IF NOT EXISTS ix_frontier_segment_read_lease_seg_gen_until
                ON frontier.segment_read_lease (segment_id, manifest_generation, lease_until_utc);

            ALTER TABLE events.inbox
                ADD COLUMN IF NOT EXISTS status INT NOT NULL DEFAULT 1;
            ALTER TABLE events.inbox
                ADD COLUMN IF NOT EXISTS processing_epoch BIGINT NOT NULL DEFAULT 0;
            ALTER TABLE events.inbox
                ADD COLUMN IF NOT EXISTS lease_until_utc TIMESTAMPTZ NULL;

            -- Additive V11 Wave U4 hardening: durable multi-coordinator worker capacity reservations.
            CREATE TABLE IF NOT EXISTS cluster.placement_reservation (
                reservation_id TEXT PRIMARY KEY,
                operation_id TEXT NOT NULL UNIQUE,
                worker_id TEXT NOT NULL,
                worker_incarnation BIGINT NOT NULL,
                reserved_slots INT NOT NULL,
                expires_at_utc TIMESTAMPTZ NOT NULL,
                is_bound BOOLEAN NOT NULL DEFAULT FALSE,
                updated_at_utc TIMESTAMPTZ NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_cluster_placement_reservation_worker
                ON cluster.placement_reservation (worker_id, worker_incarnation, is_bound, expires_at_utc);

            -- Additive Schema V12: per-attempt phase timings and HTTP response telemetry.
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS queue_wait_ms DOUBLE PRECISION NULL;
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS quota_wait_ms DOUBLE PRECISION NULL;
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS http_ms DOUBLE PRECISION NULL;
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS playwright_ms DOUBLE PRECISION NULL;
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS download_ms DOUBLE PRECISION NULL;
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS parse_ms DOUBLE PRECISION NULL;
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS commit_ms DOUBLE PRECISION NULL;
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS http_status_code INT NULL;
            ALTER TABLE runtime.attempt
                ADD COLUMN IF NOT EXISTS response_bytes BIGINT NULL;

            -- Additive Schema V12 ownership registry: permanently bind plan_id and subscription_id to the
            -- creating tenant so deleting a plan or subscription never allows cross-tenant history reuse.
            CREATE TABLE IF NOT EXISTS runtime.plan_ownership (
                plan_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            );

            CREATE TABLE IF NOT EXISTS events.subscription_ownership (
                subscription_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            );

            INSERT INTO runtime.plan_ownership (plan_id, tenant_id, created_at)
            SELECT plan_id, tenant_id, updated_at
            FROM runtime.plan
            ON CONFLICT (plan_id) DO NOTHING;

            INSERT INTO events.subscription_ownership (subscription_id, tenant_id, created_at)
            SELECT subscription_id, tenant_id, created_at
            FROM events.subscription
            ON CONFLICT (subscription_id) DO NOTHING;

            INSERT INTO runtime.schema_migrations (version)
            VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12), (13), (14)
            ON CONFLICT (version) DO NOTHING;

            -- Schema V14: Run-level distributed worker routing policy (AutoBalanced / Zone / PinnedWorkers).
            ALTER TABLE runtime.run
                ADD COLUMN IF NOT EXISTS routing_policy_json TEXT NULL;

            -- Schema V13: per-schema physical dataset tables (`datasets` schema), dataset registry,
            -- result provenance columns, and unified full HTTP/HTTPS exchange trace table.
            CREATE SCHEMA IF NOT EXISTS datasets;

            ALTER TABLE runtime.result
                ADD COLUMN IF NOT EXISTS spider_id TEXT NULL;
            ALTER TABLE runtime.result
                ADD COLUMN IF NOT EXISTS attempt_epoch BIGINT NULL;
            ALTER TABLE runtime.result
                ADD COLUMN IF NOT EXISTS primary_exchange_id BIGINT NULL;

            CREATE TABLE IF NOT EXISTS runtime.dataset_registry (
                tenant_id TEXT NOT NULL,
                schema_id TEXT NOT NULL,
                table_name TEXT NOT NULL,
                spider_id TEXT NULL,
                display_name TEXT NOT NULL,
                columns_json JSONB NOT NULL DEFAULT '[]'::jsonb,
                row_count BIGINT NOT NULL DEFAULT 0,
                latest_run_id BIGINT NULL,
                latest_collected_at_utc TIMESTAMPTZ NULL,
                updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (tenant_id, schema_id)
            );

            CREATE TABLE IF NOT EXISTS runtime.http_exchange (
                exchange_id BIGINT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                run_id BIGINT NOT NULL,
                task_id BIGINT NOT NULL,
                attempt_epoch BIGINT NOT NULL,
                hop_index SMALLINT NOT NULL DEFAULT 0,
                worker_id TEXT NOT NULL,
                worker_incarnation BIGINT NOT NULL,
                worker_host TEXT NOT NULL,
                worker_ip TEXT NULL,
                partition_id INT NOT NULL DEFAULT 0,
                scheme TEXT NOT NULL,
                method TEXT NOT NULL,
                url TEXT NOT NULL,
                origin_host TEXT NOT NULL,
                final_url TEXT NULL,
                remote_ip TEXT NULL,
                protocol_version TEXT NULL,
                request_headers_json TEXT NOT NULL,
                request_content_type TEXT NULL,
                request_bytes BIGINT NOT NULL DEFAULT 0,
                request_body TEXT NULL,
                request_body_truncated BOOLEAN NOT NULL DEFAULT FALSE,
                status_code INT NULL,
                response_headers_json TEXT NULL,
                response_content_type TEXT NULL,
                response_bytes BIGINT NOT NULL DEFAULT 0,
                response_body TEXT NULL,
                response_body_truncated BOOLEAN NOT NULL DEFAULT FALSE,
                started_at_utc TIMESTAMPTZ NOT NULL,
                completed_at_utc TIMESTAMPTZ NOT NULL,
                admission_wait_ms DOUBLE PRECISION NULL,
                connect_headers_ms DOUBLE PRECISION NULL,
                body_read_ms DOUBLE PRECISION NULL,
                duration_ms DOUBLE PRECISION NOT NULL,
                error_category TEXT NULL,
                error_message TEXT NULL,
                expires_at_utc TIMESTAMPTZ NOT NULL
            );

            CREATE INDEX IF NOT EXISTS ix_runtime_http_exchange_run_started
                ON runtime.http_exchange (run_id, started_at_utc DESC, exchange_id DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_http_exchange_task_attempt_hop
                ON runtime.http_exchange (task_id, attempt_epoch, hop_index);

            CREATE INDEX IF NOT EXISTS ix_runtime_http_exchange_tenant_status_started
                ON runtime.http_exchange (tenant_id, status_code, started_at_utc DESC);

            CREATE INDEX IF NOT EXISTS ix_runtime_http_exchange_worker_started
                ON runtime.http_exchange (worker_id, started_at_utc DESC);
            """;

        await using NpgsqlCommand cmd = new(ddl, conn, tx);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<bool> IsSchemaUpToDateAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        CancellationToken ct)
    {
        const string probeSql = """
            SELECT
                to_regclass('runtime.schema_migrations') IS NOT NULL
                AND to_regclass('cluster.placement_reservation') IS NOT NULL
                AND to_regclass('runtime.run_partition_counters') IS NOT NULL
                AND to_regclass('runtime.plan_ownership') IS NOT NULL
                AND to_regclass('events.subscription_ownership') IS NOT NULL
                AND to_regclass('runtime.dataset_registry') IS NOT NULL
                AND to_regclass('runtime.http_exchange') IS NOT NULL
                AND to_regnamespace('datasets') IS NOT NULL
                AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('runtime.result')
                      AND attname = 'primary_exchange_id' AND NOT attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('assets.download_checkpoint')
                      AND attname = 'version' AND NOT attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('frontier.segment_read_lease')
                      AND attname = 'lease_until_utc' AND NOT attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('events.inbox')
                      AND attname = 'processing_epoch' AND NOT attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('runtime.attempt')
                      AND attname = 'commit_idempotency_key' AND NOT attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('runtime.attempt')
                      AND attname = 'queue_wait_ms' AND NOT attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('runtime.attempt')
                      AND attname = 'response_bytes' AND NOT attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('cluster.resource_policy')
                      AND attname = 'is_inherited_default' AND NOT attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('runtime.run')
                      AND attname = 'routing_policy_json' AND NOT attisdropped
                );
            """;

        await using (NpgsqlCommand probeCmd = new(probeSql, conn, tx))
        {
            object? probeObj = await probeCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (probeObj is not true)
            {
                return false;
            }
        }

        await using NpgsqlCommand verCmd = new(
            "SELECT EXISTS (SELECT 1 FROM runtime.schema_migrations WHERE version = @v);",
            conn,
            tx);
        verCmd.Parameters.AddWithValue("v", CurrentSchemaVersion);
        object? verObj = await verCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return verObj is true;
    }
}
