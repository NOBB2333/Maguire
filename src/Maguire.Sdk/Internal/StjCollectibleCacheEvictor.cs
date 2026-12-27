using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.Loader;
using System.Text.Json;

namespace Maguire.Sdk.Internal;

/// <summary>
/// Performs surgical, lock-free eviction of ONLY a specific unloading collectible <see cref="AssemblyLoadContext"/>'s
/// entries from <c>System.Text.Json</c>'s internal <c>ReflectionEmitCachingMemberAccessor</c>
/// <see cref="ConcurrentDictionary{TKey, TValue}"/>.
/// Never invokes global <c>JsonSerializerOptionsUpdateHandler.ClearCache(null)</c>, preserving all host and
/// active sibling plugin <see cref="JsonSerializerOptions"/> caches untouched under multi-threaded load.
/// </summary>
internal static class StjCollectibleCacheEvictor
{
    private static readonly Lock InitGate = new();
    private static Action<AssemblyLoadContext>? _targetedEvictor;
    private static Action? _fallbackMemberAccessorClear;
    private static long _fallbackClearCount;
    private static int _fallbackWarningEmitted;
    private static bool _initialized;

    /// <summary>
    /// Gets whether targeted per-ALC dictionary eviction was successfully bound via reflection.
    /// </summary>
    internal static bool IsUsingTargetedEviction => Volatile.Read(ref _initialized) && _targetedEvictor is not null;

    /// <summary>
    /// Gets whether initialization fell back to global <c>MemberAccessor.Clear()</c> because STJ internals changed.
    /// </summary>
    internal static bool IsUsingFallbackClear => Volatile.Read(ref _initialized) && _targetedEvictor is null;

    /// <summary>
    /// Gets the number of times eviction fell back to global <c>MemberAccessor.Clear()</c>.
    /// </summary>
    internal static long FallbackClearCount => Volatile.Read(ref _fallbackClearCount);

    /// <summary>
    /// Optional diagnostic callback invoked whenever reflection lookup falls back to global cache clear.
    /// </summary>
    internal static Action<string>? DiagnosticSink { get; set; }

    public static void EvictUnloadedContextEntries(AssemblyLoadContext unloadedContext)
    {
        ArgumentNullException.ThrowIfNull(unloadedContext);

        EnsureInitialized();

        if (_targetedEvictor is { } evict)
        {
            evict(unloadedContext);
            return;
        }

        // Safe fallback only if a future .NET runtime alters private ReflectionEmitCachingMemberAccessor field layout.
        if (_fallbackMemberAccessorClear is { } clear)
        {
            long count = Interlocked.Increment(ref _fallbackClearCount);
            EmitFallbackDiagnosticOnce(
                $"StjCollectibleCacheEvictor fell back to global MemberAccessor.Clear() during ALC unload (invocations={count}).");
            clear();
        }
    }

    private static void EnsureInitialized()
    {
        if (Volatile.Read(ref _initialized))
        {
            return;
        }

        lock (InitGate)
        {
            if (_initialized)
            {
                return;
            }

            Assembly stjAsm = typeof(JsonSerializerOptions).Assembly;
            Type? memberAccessorType = stjAsm.GetType("System.Text.Json.Serialization.Metadata.MemberAccessor", throwOnError: false);
            FieldInfo? instanceField = memberAccessorType?.GetField("s_instance", BindingFlags.Static | BindingFlags.NonPublic);
            object? memberAccessorInstance = instanceField?.GetValue(null);

            // MemberAccessor.s_instance is lazily initialized on the first reflection serialization call.
            // If STJ reflection has never run yet, nothing is cached yet—defer initialization until an instance exists.
            if (memberAccessorInstance is null)
            {
                return;
            }

            MethodInfo? clearMethod = memberAccessorInstance.GetType().GetMethod(
                "Clear",
                BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
                binder: null,
                types: Type.EmptyTypes,
                modifiers: null);
            if (clearMethod is not null)
            {
                _fallbackMemberAccessorClear = clearMethod.CreateDelegate<Action>(memberAccessorInstance);
            }

            _targetedEvictor = TryBuildTargetedConcurrentDictionaryEvictor(memberAccessorInstance);
            Volatile.Write(ref _initialized, true);
            if (_targetedEvictor is null)
            {
                EmitFallbackDiagnosticOnce(
                    "StjCollectibleCacheEvictor could not locate System.Text.Json MemberAccessor._cache._cache ConcurrentDictionary; falling back to global MemberAccessor.Clear() on plugin ALC unload.");
            }
        }
    }

    private static void EmitFallbackDiagnosticOnce(string message)
    {
        if (Interlocked.CompareExchange(ref _fallbackWarningEmitted, 1, 0) == 0)
        {
            Trace.TraceWarning(message);
            DiagnosticSink?.Invoke(message);
        }
    }

    private static Action<AssemblyLoadContext>? TryBuildTargetedConcurrentDictionaryEvictor(object memberAccessorInstance)
    {
        Type accessorType = memberAccessorInstance.GetType();
        FieldInfo? outerCacheField = accessorType.GetField("_cache", BindingFlags.Instance | BindingFlags.NonPublic);
        object? outerCache = outerCacheField?.GetValue(memberAccessorInstance);
        if (outerCache is null)
        {
            return null;
        }

        FieldInfo? innerDictField = outerCache.GetType().GetField("_cache", BindingFlags.Instance | BindingFlags.NonPublic);
        object? innerDict = innerDictField?.GetValue(outerCache);
        if (innerDict is null)
        {
            return null;
        }

        Type dictType = innerDict.GetType();
        if (!dictType.IsGenericType ||
            dictType.GetGenericTypeDefinition() != typeof(ConcurrentDictionary<,>))
        {
            return null;
        }

        Type[] genericArgs = dictType.GetGenericArguments();
        if (genericArgs.Length != 2 || genericArgs[0] != typeof((string, Type, MemberInfo)))
        {
            return null;
        }

        MethodInfo? builderMethod = typeof(StjCollectibleCacheEvictor).GetMethod(
            nameof(CreateTypedEvictor),
            BindingFlags.Static | BindingFlags.NonPublic);
        if (builderMethod is null)
        {
            return null;
        }

        MethodInfo typedBuilder = builderMethod.MakeGenericMethod(genericArgs[1]);
        return typedBuilder.Invoke(null, [innerDict]) as Action<AssemblyLoadContext>;
    }

    private static Action<AssemblyLoadContext> CreateTypedEvictor<TValue>(
        ConcurrentDictionary<(string, Type, MemberInfo), TValue> cache) =>
        unloadedContext =>
        {
            foreach (KeyValuePair<(string, Type, MemberInfo), TValue> pair in cache)
            {
                (string, Type, MemberInfo) key = pair.Key;
                if (ReferencesLoadContext(key.Item2, unloadedContext) ||
                    MemberReferencesLoadContext(key.Item3, unloadedContext))
                {
                    cache.TryRemove(key, out _);
                }
            }
        };

    private static bool MemberReferencesLoadContext(MemberInfo? member, AssemblyLoadContext targetContext)
    {
        if (member is null)
        {
            return false;
        }

        if (ReferencesLoadContext(member.DeclaringType, targetContext) ||
            ReferencesLoadContext(member.ReflectedType, targetContext))
        {
            return true;
        }

        if (member is MethodBase { IsGenericMethod: true } method)
        {
            Type[] methodArgs = method.GetGenericArguments();
            for (int i = 0; i < methodArgs.Length; i++)
            {
                if (ReferencesLoadContext(methodArgs[i], targetContext))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static bool ReferencesLoadContext(Type? type, AssemblyLoadContext targetContext)
    {
        if (type is null || !type.IsCollectible)
        {
            return false;
        }

        if (ReferenceEquals(AssemblyLoadContext.GetLoadContext(type.Assembly), targetContext))
        {
            return true;
        }

        if (type.HasElementType && ReferencesLoadContext(type.GetElementType(), targetContext))
        {
            return true;
        }

        if (type.IsGenericType)
        {
            Type[] args = type.GetGenericArguments();
            for (int i = 0; i < args.Length; i++)
            {
                if (ReferencesLoadContext(args[i], targetContext))
                {
                    return true;
                }
            }
        }

        return false;
    }
}
