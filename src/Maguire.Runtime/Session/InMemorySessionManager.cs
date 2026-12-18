using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Globalization;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Runtime.Session;

/// <summary>
/// Thread-safe, in-memory <see cref="ISessionManager"/> strictly isolating cookies and session headers
/// by <c>(TenantId, AuthorizationScope, SessionId)</c> (<c>02-DOWNLOADER.md</c> §4, <c>03-EXECUTION-AND-STATE.md</c> §2).
/// </summary>
public sealed class InMemorySessionManager : ISessionManager
{
    private readonly ConcurrentDictionary<SessionScopeKey, InMemorySessionHandle> _sessions = new();
    private readonly ConcurrentDictionary<long, ConcurrentDictionary<SessionScopeKey, byte>> _runSessions = new();
    private readonly TimeSpan _defaultTtl;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new <see cref="InMemorySessionManager"/>.
    /// </summary>
    public InMemorySessionManager(TimeSpan? defaultTtl = null, TimeProvider? timeProvider = null)
    {
        _defaultTtl = defaultTtl ?? TimeSpan.FromMinutes(30);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(_defaultTtl, TimeSpan.Zero);
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public ValueTask<ISessionHandle> GetOrCreateAsync(
        TenantId tenantId,
        string authorizationScope,
        string sessionId,
        TimeSpan? ttl = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        SessionScopeKey key = CreateKey(tenantId, authorizationScope, sessionId);
        TimeSpan effectiveTtl = ttl ?? _defaultTtl;
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(effectiveTtl, TimeSpan.Zero);

        while (true)
        {
            DateTimeOffset now = _timeProvider.GetUtcNow();
            if (_sessions.TryGetValue(key, out InMemorySessionHandle? existing) &&
                !existing.IsInvalidated &&
                existing.ExpiresAtUtc > now)
            {
                return ValueTask.FromResult<ISessionHandle>(existing);
            }

            InMemorySessionHandle replacement = new(
                key.SessionId,
                tenantId,
                key.AuthorizationScope,
                now.Add(effectiveTtl),
                _timeProvider);

            if (existing is null)
            {
                if (_sessions.TryAdd(key, replacement))
                {
                    return ValueTask.FromResult<ISessionHandle>(replacement);
                }
            }
            else if (_sessions.TryUpdate(key, replacement, existing))
            {
                return ValueTask.FromResult<ISessionHandle>(replacement);
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<ISessionHandle?> TryGetAsync(
        TenantId tenantId,
        string authorizationScope,
        string sessionId,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        SessionScopeKey key = CreateKey(tenantId, authorizationScope, sessionId);
        DateTimeOffset now = _timeProvider.GetUtcNow();

        if (_sessions.TryGetValue(key, out InMemorySessionHandle? existing))
        {
            if (!existing.IsInvalidated && existing.ExpiresAtUtc > now)
            {
                return ValueTask.FromResult<ISessionHandle?>(existing);
            }

            _sessions.TryRemove(new KeyValuePair<SessionScopeKey, InMemorySessionHandle>(key, existing));
        }

        return ValueTask.FromResult<ISessionHandle?>(null);
    }

    /// <inheritdoc />
    public async ValueTask InvalidateAsync(
        TenantId tenantId,
        string authorizationScope,
        string sessionId,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        SessionScopeKey key = CreateKey(tenantId, authorizationScope, sessionId);
        if (_sessions.TryRemove(key, out InMemorySessionHandle? existing))
        {
            await existing.InvalidateAsync(ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Associates a session key with a specific <see cref="RunId"/> so run-scoped sessions are evicted upon completion.
    /// </summary>
    public void TrackRunSession(RunId runId, TenantId tenantId, string authorizationScope, string sessionId)
    {
        if (runId.Value <= 0 || !tenantId.IsValid || string.IsNullOrWhiteSpace(authorizationScope) || string.IsNullOrWhiteSpace(sessionId))
        {
            return;
        }

        SessionScopeKey key = CreateKey(tenantId, authorizationScope, sessionId);
        ConcurrentDictionary<SessionScopeKey, byte> bag = _runSessions.GetOrAdd(
            runId.Value,
            static _ => new ConcurrentDictionary<SessionScopeKey, byte>());
        bag.TryAdd(key, 0);
    }

    /// <summary>
    /// Evicts run-scoped and expired in-memory sessions when <paramref name="runId"/> reaches a terminal state (<c>Q11</c>).
    /// </summary>
    public int EvictRunSessions(RunId runId)
    {
        int removed = 0;
        string defaultRunSession = $"run:{runId.Value.ToString(CultureInfo.InvariantCulture)}";
        string runPrefix = defaultRunSession + ":";

        if (_runSessions.TryRemove(runId.Value, out ConcurrentDictionary<SessionScopeKey, byte>? tracked))
        {
            foreach (SessionScopeKey key in tracked.Keys)
            {
                if (key.SessionId.Equals(defaultRunSession, StringComparison.Ordinal) ||
                    key.SessionId.StartsWith(runPrefix, StringComparison.Ordinal))
                {
                    if (_sessions.TryRemove(key, out InMemorySessionHandle? handle))
                    {
                        _ = handle.InvalidateAsync();
                        removed++;
                    }
                }
            }
        }

        DateTimeOffset now = _timeProvider.GetUtcNow();
        foreach (KeyValuePair<SessionScopeKey, InMemorySessionHandle> kv in _sessions)
        {
            if (kv.Key.SessionId.Equals(defaultRunSession, StringComparison.Ordinal) ||
                kv.Key.SessionId.StartsWith(runPrefix, StringComparison.Ordinal) ||
                kv.Value.IsInvalidated ||
                kv.Value.ExpiresAtUtc <= now)
            {
                if (_sessions.TryRemove(kv.Key, out InMemorySessionHandle? handle))
                {
                    _ = handle.InvalidateAsync();
                    removed++;
                }
            }
        }

        return removed;
    }

    private static SessionScopeKey CreateKey(TenantId tenantId, string authorizationScope, string sessionId)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be valid.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(authorizationScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        return new SessionScopeKey(tenantId.Value, authorizationScope.Trim(), sessionId.Trim());
    }

    private readonly record struct SessionScopeKey(string TenantId, string AuthorizationScope, string SessionId);

    private sealed class InMemorySessionHandle : ISessionHandle
    {
        private readonly ConcurrentDictionary<string, string> _cookies = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, string> _headers = new(StringComparer.OrdinalIgnoreCase);
        private readonly TimeProvider _timeProvider;
        private int _invalidated;

        public InMemorySessionHandle(
            string sessionId,
            TenantId tenantId,
            string authorizationScope,
            DateTimeOffset expiresAtUtc,
            TimeProvider timeProvider)
        {
            SessionId = sessionId;
            TenantId = tenantId;
            AuthorizationScope = authorizationScope;
            ExpiresAtUtc = expiresAtUtc;
            _timeProvider = timeProvider;
        }

        public string SessionId { get; }

        public TenantId TenantId { get; }

        public string AuthorizationScope { get; }

        public DateTimeOffset ExpiresAtUtc { get; }

        public bool IsInvalidated => Volatile.Read(ref _invalidated) != 0;

        public IReadOnlyDictionary<string, string> Headers =>
            new ReadOnlyDictionary<string, string>(new Dictionary<string, string>(_headers, StringComparer.OrdinalIgnoreCase));

        public IReadOnlyDictionary<string, string> Cookies =>
            new ReadOnlyDictionary<string, string>(new Dictionary<string, string>(_cookies, StringComparer.Ordinal));

        public ValueTask<string?> GetCookieAsync(string name, CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            if (IsInvalidated || _timeProvider.GetUtcNow() >= ExpiresAtUtc)
            {
                return ValueTask.FromResult<string?>(null);
            }

            return ValueTask.FromResult(_cookies.TryGetValue(name.Trim(), out string? value) ? value : null);
        }

        public ValueTask SetCookieAsync(string name, string value, CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            ArgumentNullException.ThrowIfNull(value);
            EnsureActive();
            _cookies[name.Trim()] = value;
            return ValueTask.CompletedTask;
        }

        public ValueTask SetHeaderAsync(string name, string value, CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            ArgumentNullException.ThrowIfNull(value);
            EnsureActive();
            _headers[name.Trim()] = value;
            return ValueTask.CompletedTask;
        }

        public ValueTask ApplySetCookieHeadersAsync(IEnumerable<string> setCookieHeaders, CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            ArgumentNullException.ThrowIfNull(setCookieHeaders);
            if (IsInvalidated || _timeProvider.GetUtcNow() >= ExpiresAtUtc)
            {
                return ValueTask.CompletedTask;
            }

            DateTimeOffset now = _timeProvider.GetUtcNow();
            foreach (string rawHeader in setCookieHeaders)
            {
                if (string.IsNullOrWhiteSpace(rawHeader))
                {
                    continue;
                }

                ReadOnlySpan<char> span = rawHeader.AsSpan();
                int firstSemi = span.IndexOf(';');
                ReadOnlySpan<char> nameValuePart = firstSemi >= 0 ? span[..firstSemi] : span;
                int eqIndex = nameValuePart.IndexOf('=');
                if (eqIndex <= 0)
                {
                    continue;
                }

                string cookieName = nameValuePart[..eqIndex].Trim().ToString();
                string cookieValue = nameValuePart[(eqIndex + 1)..].Trim().ToString();

                bool shouldDelete = false;
                if (firstSemi >= 0)
                {
                    string remainder = span[(firstSemi + 1)..].ToString();
                    foreach (string attr in remainder.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                    {
                        if (attr.StartsWith("Max-Age=", StringComparison.OrdinalIgnoreCase) &&
                            long.TryParse(attr.AsSpan(8), NumberStyles.Integer, CultureInfo.InvariantCulture, out long maxAge) &&
                            maxAge <= 0)
                        {
                            shouldDelete = true;
                            break;
                        }

                        if (attr.StartsWith("Expires=", StringComparison.OrdinalIgnoreCase) &&
                            DateTimeOffset.TryParse(attr.AsSpan(8), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out DateTimeOffset expires) &&
                            expires <= now)
                        {
                            shouldDelete = true;
                            break;
                        }
                    }
                }

                if (shouldDelete)
                {
                    _cookies.TryRemove(cookieName, out _);
                }
                else
                {
                    _cookies[cookieName] = cookieValue;
                }
            }

            return ValueTask.CompletedTask;
        }

        public ValueTask InvalidateAsync(CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            if (Interlocked.Exchange(ref _invalidated, 1) == 0)
            {
                _cookies.Clear();
                _headers.Clear();
            }

            return ValueTask.CompletedTask;
        }

        private void EnsureActive()
        {
            if (IsInvalidated)
            {
                throw new InvalidOperationException($"Session '{SessionId}' has been invalidated.");
            }
        }
    }
}
