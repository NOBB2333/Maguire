using System.Globalization;
using System.Net;
using Maguire.Abstractions.Ports;

namespace Maguire.Runtime.Incremental;

/// <summary>
/// Result of evaluating a Layer 2 HTTP conditional response (<c>304 Not Modified</c> vs <c>200 OK</c>).
/// </summary>
/// <param name="UsedCachedPayload"><see langword="true"/> when a <c>304 Not Modified</c> reused a valid schema-matched cached payload.</param>
/// <param name="RequiresFullReparse"><see langword="true"/> when cached state is missing or parser schema version changed.</param>
/// <param name="EffectivePayloadUtf8Json">Cached or newly fetched UTF-8 JSON payload, if available.</param>
/// <param name="Entry">Updated or reused <see cref="HttpValidatorEntry"/>.</param>
public sealed record ConditionalResponseEvaluation(
    bool UsedCachedPayload,
    bool RequiresFullReparse,
    ReadOnlyMemory<byte>? EffectivePayloadUtf8Json,
    HttpValidatorEntry? Entry);

/// <summary>
/// Layer 2 scoped HTTP conditional validator cache (<c>ETag</c>, <c>Last-Modified</c>, <c>304 Not Modified</c>)
/// keyed by <see cref="HttpValidatorCacheKey"/> (<c>TECHNICAL-SPEC.md</c> §11.1 #2).
/// </summary>
public sealed class HttpValidatorCache
{
    private readonly IIncrementalStateStore _store;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new <see cref="HttpValidatorCache"/>.
    /// </summary>
    public HttpValidatorCache(IIncrementalStateStore store, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        _store = store;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Looks up cached validator state for <paramref name="key"/> and builds conditional request headers
    /// ONLY if a confirmed cached payload exists at the exact same <see cref="HttpValidatorCacheKey.ParserSchemaVersion"/>.
    /// </summary>
    public async ValueTask<(HttpValidatorEntry? CachedEntry, IReadOnlyDictionary<string, string> Headers)> PrepareConditionalHeadersAsync(
        HttpValidatorCacheKey key,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        HttpValidatorEntry? cached = await _store.GetHttpValidatorAsync(key, ct).ConfigureAwait(false);
        Dictionary<string, string> headers = new(StringComparer.OrdinalIgnoreCase);

        if (cached is null ||
            cached.Key.ParserSchemaVersion != key.ParserSchemaVersion ||
            !cached.CachedPayloadUtf8Json.HasValue ||
            string.IsNullOrWhiteSpace(cached.ContentSha256))
        {
            return (null, headers);
        }

        if (!string.IsNullOrWhiteSpace(cached.ETag))
        {
            headers["If-None-Match"] = cached.ETag;
        }

        if (cached.LastModifiedUtc.HasValue)
        {
            headers["If-Modified-Since"] = cached.LastModifiedUtc.Value.UtcDateTime.ToString("R", CultureInfo.InvariantCulture);
        }

        return (cached, headers);
    }

    /// <summary>
    /// Evaluates an HTTP response against the cached validator entry.
    /// On <c>304 Not Modified</c>, reuses cached payload ONLY when <see cref="HttpValidatorCacheKey.ParserSchemaVersion"/>
    /// matches and confirmed cached payload exists; otherwise signals <c>RequiresFullReparse = true</c>.
    /// </summary>
    public async ValueTask<ConditionalResponseEvaluation> EvaluateAndRecordAsync(
        HttpValidatorCacheKey key,
        HttpStatusCode statusCode,
        HttpValidatorEntry? priorEntry,
        string? responseETag,
        DateTimeOffset? responseLastModifiedUtc,
        ReadOnlyMemory<byte>? responseBodyBytes,
        ReadOnlyMemory<byte>? parsedPayloadUtf8Json,
        string? businessHash,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        if (statusCode == HttpStatusCode.NotModified)
        {
            if (priorEntry is not null &&
                priorEntry.Key.ParserSchemaVersion == key.ParserSchemaVersion &&
                priorEntry.CachedPayloadUtf8Json.HasValue &&
                !string.IsNullOrWhiteSpace(priorEntry.ContentSha256))
            {
                HttpValidatorEntry refreshed = priorEntry with
                {
                    ETag = string.IsNullOrWhiteSpace(responseETag) ? priorEntry.ETag : responseETag,
                    LastModifiedUtc = responseLastModifiedUtc ?? priorEntry.LastModifiedUtc,
                    UpdatedAtUtc = _timeProvider.GetUtcNow().ToUniversalTime(),
                };
                await _store.UpsertHttpValidatorAsync(refreshed, ct).ConfigureAwait(false);

                return new ConditionalResponseEvaluation(
                    UsedCachedPayload: true,
                    RequiresFullReparse: false,
                    EffectivePayloadUtf8Json: priorEntry.CachedPayloadUtf8Json,
                    Entry: refreshed);
            }

            return new ConditionalResponseEvaluation(
                UsedCachedPayload: false,
                RequiresFullReparse: true,
                EffectivePayloadUtf8Json: null,
                Entry: null);
        }

        if (!responseBodyBytes.HasValue)
        {
            return new ConditionalResponseEvaluation(
                UsedCachedPayload: false,
                RequiresFullReparse: true,
                EffectivePayloadUtf8Json: null,
                Entry: null);
        }

        ContentDigestResult digest = ContentStreamHasher.HashMemory(responseBodyBytes.Value.Span, key.ParserSchemaVersion);
        HttpValidatorEntry updated = new(
            key,
            string.IsNullOrWhiteSpace(responseETag) ? null : responseETag.Trim(),
            responseLastModifiedUtc?.ToUniversalTime(),
            digest.Sha256LowerHex,
            parsedPayloadUtf8Json,
            businessHash,
            _timeProvider.GetUtcNow().ToUniversalTime());

        await _store.UpsertHttpValidatorAsync(updated, ct).ConfigureAwait(false);
        return new ConditionalResponseEvaluation(
            UsedCachedPayload: false,
            RequiresFullReparse: false,
            EffectivePayloadUtf8Json: parsedPayloadUtf8Json,
            Entry: updated);
    }
}
