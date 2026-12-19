using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Collections.ObjectModel;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.Loader;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Maguire.Sdk.Internal;

namespace Maguire.Sdk;

/// <summary>
/// Canonical <see cref="JsonSerializerOptions"/> used by the Maguire SDK and generated dispatchers.
/// Automatically isolates <see cref="JsonSerializerOptions"/> metadata caches per collectible
/// <see cref="AssemblyLoadContext"/> and detaches them on <see cref="AssemblyLoadContext.Unloading"/>
/// (for direct, generic, array/element, polymorphic runtime, and nested polymorphic container types)
/// so plugin DTOs never pin collectible plugin assemblies in host caches (<c>06-PLUGIN-RUNTIME.md</c> §2).
/// </summary>
public static class SpiderJsonDefaults
{
    private const int MaxRuntimeScanDepth = 16;
    private const int MaxRuntimeScanNodes = 4096;

    private static readonly ConditionalWeakTable<AssemblyLoadContext, JsonSerializerOptions> AlcOptions = new();
    private static readonly ConditionalWeakTable<AssemblyLoadContext, object> EvictionRegisteredAlcs = new();
    private static readonly ConditionalWeakTable<Type, StrongBox<bool>> PolymorphicTypeCache = new();
    private static readonly ConditionalWeakTable<Type, PropertyInfo[]> InspectablePropertiesCache = new();
    private static readonly object EvictionSentinel = new();

    /// <summary>
    /// Gets the shared immutable <see cref="JsonSerializerOptions"/> configured with web defaults for host/default types.
    /// </summary>
    public static JsonSerializerOptions Options { get; } = CreateOptions();

    /// <summary>
    /// Returns a <see cref="JsonSerializerOptions"/> safe for <typeparamref name="T"/> without pinning
    /// collectible plugin <see cref="AssemblyLoadContext"/> instances in static host caches (<c>06-PLUGIN-RUNTIME.md</c> §2).
    /// </summary>
    /// <typeparam name="T">The DTO type being serialized or deserialized.</typeparam>
    /// <returns>The host <see cref="Options"/> for default-context types, or a weakly-keyed per-ALC instance for collectible plugins.</returns>
    public static JsonSerializerOptions ForType<T>() =>
        !typeof(T).IsCollectible
            ? Options
            : ResolveOptionsForType(typeof(T));

    /// <summary>
    /// Returns a <see cref="JsonSerializerOptions"/> safe for <paramref name="type"/> (including closed generic types
    /// such as <c>List&lt;PluginDto&gt;</c>, <c>Dictionary&lt;string, PluginDto&gt;</c>, and array/element types such as
    /// <c>PluginDto[]</c>) without pinning collectible plugin <see cref="AssemblyLoadContext"/> instances in host caches.
    /// </summary>
    /// <param name="type">The runtime or declared DTO <see cref="Type"/>.</param>
    /// <returns>The host <see cref="Options"/> for non-collectible types, or an isolated per-ALC instance for collectible plugins.</returns>
    public static JsonSerializerOptions ForType(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return !type.IsCollectible
            ? Options
            : ResolveOptionsForType(type);
    }

    /// <summary>
    /// Returns a <see cref="JsonSerializerOptions"/> safe for serializing <paramref name="value"/>, inspecting its
    /// runtime type and any polymorphic nested elements (e.g. <c>Dictionary&lt;string, object&gt;</c>,
    /// <c>List&lt;object&gt;</c>, <c>object[]</c>, or host wrappers containing collectible plugin objects)
    /// so plugin DTOs never populate host <see cref="Options"/> caches.
    /// </summary>
    public static JsonSerializerOptions ForValue<T>(T value)
    {
        if (value is null)
        {
            return ForType<T>();
        }

        Type declaredType = typeof(T);
        Type runtimeType = value.GetType();

        // Fast path: non-collectible, sealed/value pure-data declared type with matching runtime type.
        if (!declaredType.IsCollectible &&
            runtimeType == declaredType &&
            !CanContainPolymorphicRuntimeTypes(declaredType))
        {
            return Options;
        }

        return ResolveOptionsForValue(value, declaredType, runtimeType);
    }

    /// <summary>
    /// Serializes <paramref name="value"/> to UTF-8 JSON bytes using ALC-safe serializer options for statically typed
    /// collectible DTOs (including generic/array/dictionary closures), polymorphic runtime plugin implementations behind
    /// host interfaces or <see cref="object"/>, and polymorphic containers (<c>Dictionary&lt;string, object&gt;</c>,
    /// <c>List&lt;object&gt;</c>, <c>object[]</c>) holding collectible plugin values.
    /// </summary>
    public static byte[] SerializeToUtf8Bytes<T>(T value, JsonSerializerOptions? jsonOptions = null)
    {
        if (jsonOptions is not null)
        {
            if (value is not null && typeof(T) == typeof(object))
            {
                return JsonSerializer.SerializeToUtf8Bytes(value, value.GetType(), jsonOptions);
            }

            return JsonSerializer.SerializeToUtf8Bytes(value, jsonOptions);
        }

        if (value is null)
        {
            return JsonSerializer.SerializeToUtf8Bytes(value, ForType<T>());
        }

        Type declaredType = typeof(T);
        Type runtimeType = value.GetType();
        JsonSerializerOptions effectiveOptions =
            !declaredType.IsCollectible &&
            runtimeType == declaredType &&
            !CanContainPolymorphicRuntimeTypes(declaredType)
                ? Options
                : ResolveOptionsForValue(value, declaredType, runtimeType);

        if (declaredType == typeof(object))
        {
            return JsonSerializer.SerializeToUtf8Bytes(value, runtimeType, effectiveOptions);
        }

        return JsonSerializer.SerializeToUtf8Bytes(value, effectiveOptions);
    }

    /// <summary>
    /// Explicitly removes any cached <see cref="JsonSerializerOptions"/> associated with <paramref name="context"/>
    /// and evicts its entries from <see cref="System.Text.Json"/>'s internal reflection accessor cache.
    /// Also invoked automatically when <see cref="AssemblyLoadContext.Unloading"/> fires.
    /// </summary>
    public static void ReleaseCollectibleContext(AssemblyLoadContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        AlcOptions.Remove(context);
        StjCollectibleCacheEvictor.EvictUnloadedContextEntries(context);
    }

    private static JsonSerializerOptions ResolveOptionsForType(Type type)
    {
        if (!type.IsCollectible)
        {
            return Options;
        }

        // Zero-allocation O(1) fast path for non-generic, non-element collectible plugin types.
        if (!type.IsGenericType && !type.HasElementType)
        {
            AssemblyLoadContext? directAlc = AssemblyLoadContext.GetLoadContext(type.Assembly);
            return directAlc is { IsCollectible: true }
                ? GetOrCreateCollectibleOptions(directAlc)
                : CreateOptions();
        }

        // Generic or element closure (e.g., List<PluginDto>, Dictionary<string, PluginDto>, PluginDto[]):
        // walk ALL generic/element types so Unloading eviction is registered on EVERY collectible ALC even in cross-ALC closures!
        AssemblyLoadContext? singleAlc = null;
        bool multipleAlcs = false;
        FindCollectibleContexts(type, ref singleAlc, ref multipleAlcs);

        if (!multipleAlcs && singleAlc is not null)
        {
            return GetOrCreateCollectibleOptions(singleAlc);
        }

        // Cross-ALC generic closure (spans >1 collectible ALCs): avoid cross-pinning via isolated uncached options.
        return CreateOptions();
    }

    private static JsonSerializerOptions ResolveOptionsForValue(object value, Type declaredType, Type runtimeType)
    {
        AssemblyLoadContext? singleAlc = null;
        bool multipleAlcs = false;

        if (declaredType.IsCollectible)
        {
            FindCollectibleContexts(declaredType, ref singleAlc, ref multipleAlcs);
        }

        if (runtimeType != declaredType && runtimeType.IsCollectible)
        {
            FindCollectibleContexts(runtimeType, ref singleAlc, ref multipleAlcs);
        }

        bool exceededScanBudget = false;
        if (CanContainPolymorphicRuntimeTypes(runtimeType))
        {
            int scannedNodes = 0;
            HashSet<object>? visited = null;
            ScanRuntimeCollectibleContexts(
                value,
                depth: 0,
                ref scannedNodes,
                ref visited,
                ref singleAlc,
                ref multipleAlcs,
                ref exceededScanBudget);
        }

        if (exceededScanBudget || multipleAlcs)
        {
            // Conservative: never risk pinning host Options when cross-ALC or huge polymorphic graph is encountered.
            return CreateOptions();
        }

        if (singleAlc is not null)
        {
            return GetOrCreateCollectibleOptions(singleAlc);
        }

        return Options;
    }

    private static void ScanRuntimeCollectibleContexts(
        object value,
        int depth,
        ref int scannedNodes,
        ref HashSet<object>? visited,
        ref AssemblyLoadContext? singleAlc,
        ref bool multipleAlcs,
        ref bool exceededBudget)
    {
        if (depth > MaxRuntimeScanDepth || scannedNodes >= MaxRuntimeScanNodes)
        {
            exceededBudget = true;
            return;
        }

        Type runtimeType = value.GetType();
        if (IsScalarNonPolymorphicType(runtimeType))
        {
            return;
        }

        scannedNodes++;

        if (runtimeType.IsCollectible)
        {
            FindCollectibleContexts(runtimeType, ref singleAlc, ref multipleAlcs);
        }

        if (!CanContainPolymorphicRuntimeTypes(runtimeType))
        {
            return;
        }

        if (!runtimeType.IsValueType)
        {
            visited ??= new HashSet<object>(ReferenceEqualityComparer.Instance);
            if (!visited.Add(value))
            {
                return;
            }
        }

        if (value is IDictionary dict)
        {
            IDictionaryEnumerator enumerator = dict.GetEnumerator();
            try
            {
                while (enumerator.MoveNext())
                {
                    if (enumerator.Key is { } keyObj)
                    {
                        ScanRuntimeCollectibleContexts(keyObj, depth + 1, ref scannedNodes, ref visited, ref singleAlc, ref multipleAlcs, ref exceededBudget);
                        if (exceededBudget)
                        {
                            return;
                        }
                    }

                    if (enumerator.Value is { } valObj)
                    {
                        ScanRuntimeCollectibleContexts(valObj, depth + 1, ref scannedNodes, ref visited, ref singleAlc, ref multipleAlcs, ref exceededBudget);
                        if (exceededBudget)
                        {
                            return;
                        }
                    }
                }
            }
            finally
            {
                (enumerator as IDisposable)?.Dispose();
            }

            return;
        }

        if (value is IEnumerable enumerable)
        {
            foreach (object? elem in enumerable)
            {
                if (elem is not null)
                {
                    ScanRuntimeCollectibleContexts(elem, depth + 1, ref scannedNodes, ref visited, ref singleAlc, ref multipleAlcs, ref exceededBudget);
                    if (exceededBudget)
                    {
                        return;
                    }
                }
            }

            return;
        }

        PropertyInfo[] props = InspectablePropertiesCache.GetValue(runtimeType, static t => BuildInspectableProperties(t));
        for (int i = 0; i < props.Length; i++)
        {
            object? propVal;
            try
            {
                propVal = props[i].GetValue(value);
            }
            catch
            {
                continue;
            }

            if (propVal is not null)
            {
                ScanRuntimeCollectibleContexts(propVal, depth + 1, ref scannedNodes, ref visited, ref singleAlc, ref multipleAlcs, ref exceededBudget);
                if (exceededBudget)
                {
                    return;
                }
            }
        }
    }

    private static PropertyInfo[] BuildInspectableProperties(Type type)
    {
        PropertyInfo[] all = type.GetProperties(BindingFlags.Instance | BindingFlags.Public);
        List<PropertyInfo>? list = null;
        for (int i = 0; i < all.Length; i++)
        {
            PropertyInfo prop = all[i];
            if (!prop.CanRead || prop.GetIndexParameters().Length != 0)
            {
                continue;
            }

            if (prop.PropertyType.IsCollectible || CanContainPolymorphicRuntimeTypes(prop.PropertyType))
            {
                list ??= [];
                list.Add(prop);
            }
        }

        return list is null ? Array.Empty<PropertyInfo>() : list.ToArray();
    }

    private static bool CanContainPolymorphicRuntimeTypes(Type type)
    {
        if (IsScalarNonPolymorphicType(type))
        {
            return false;
        }

        return PolymorphicTypeCache.GetValue(type, static t => new StrongBox<bool>(ComputeCanContainPolymorphic(t, 0, []))).Value;
    }

    private static bool ComputeCanContainPolymorphic(Type type, int depth, HashSet<Type> visiting)
    {
        if (depth > 8)
        {
            return true;
        }

        Type effective = Nullable.GetUnderlyingType(type) ?? type;
        if (IsScalarNonPolymorphicType(effective))
        {
            return false;
        }

        if (effective == typeof(object) || effective.IsInterface || effective.IsAbstract)
        {
            return true;
        }

        if (effective.IsArray)
        {
            Type? elem = effective.GetElementType();
            return elem is null || ComputeCanContainPolymorphic(elem, depth + 1, visiting);
        }

        if (effective.IsGenericType)
        {
            Type[] args = effective.GetGenericArguments();
            for (int i = 0; i < args.Length; i++)
            {
                if (ComputeCanContainPolymorphic(args[i], depth + 1, visiting))
                {
                    return true;
                }
            }

            // ONLY exact BCL generic collections / tuples / KeyValuePair whose type arguments are all non-polymorphic
            // may short-circuit here. User-defined sealed generic classes/structs (e.g. HostGenericEnvelope<string>
            // with an `object? Payload` property) MUST fall through and inspect all readable public properties!
            if (IsExactBclNonPolymorphicGenericContainer(effective))
            {
                return false;
            }
        }

        if (!effective.IsValueType && !effective.IsSealed)
        {
            return true;
        }

        if (!visiting.Add(effective))
        {
            return false;
        }

        try
        {
            PropertyInfo[] props = effective.GetProperties(BindingFlags.Instance | BindingFlags.Public);
            for (int i = 0; i < props.Length; i++)
            {
                PropertyInfo p = props[i];
                if (p.CanRead && p.GetIndexParameters().Length == 0 && ComputeCanContainPolymorphic(p.PropertyType, depth + 1, visiting))
                {
                    return true;
                }
            }

            return false;
        }
        finally
        {
            visiting.Remove(effective);
        }
    }

    private static bool IsExactBclNonPolymorphicGenericContainer(Type effective)
    {
        Type genericDef = effective.GetGenericTypeDefinition();
        if (genericDef == typeof(KeyValuePair<,>) ||
            genericDef == typeof(ValueTuple<>) ||
            genericDef == typeof(ValueTuple<,>) ||
            genericDef == typeof(ValueTuple<,,>) ||
            genericDef == typeof(ValueTuple<,,,>) ||
            genericDef == typeof(ValueTuple<,,,,>) ||
            genericDef == typeof(ValueTuple<,,,,,>) ||
            genericDef == typeof(ValueTuple<,,,,,,>) ||
            genericDef == typeof(ValueTuple<,,,,,,,>) ||
            genericDef == typeof(Tuple<>) ||
            genericDef == typeof(Tuple<,>) ||
            genericDef == typeof(Tuple<,,>) ||
            genericDef == typeof(Tuple<,,,>) ||
            genericDef == typeof(Tuple<,,,,>) ||
            genericDef == typeof(Tuple<,,,,,>) ||
            genericDef == typeof(Tuple<,,,,,,>) ||
            genericDef == typeof(Tuple<,,,,,,,>))
        {
            return true;
        }

        if (!typeof(IEnumerable).IsAssignableFrom(effective))
        {
            return false;
        }

        Assembly asm = effective.Assembly;
        return asm == typeof(object).Assembly ||
               asm == typeof(ImmutableArray<>).Assembly ||
               asm == typeof(ConcurrentDictionary<,>).Assembly ||
               asm == typeof(ReadOnlyCollection<>).Assembly;
    }

    private static bool IsScalarNonPolymorphicType(Type type)
    {
        Type effective = Nullable.GetUnderlyingType(type) ?? type;
        return effective.IsPrimitive
            || effective.IsEnum
            || effective == typeof(string)
            || effective == typeof(decimal)
            || effective == typeof(DateTime)
            || effective == typeof(DateTimeOffset)
            || effective == typeof(TimeSpan)
            || effective == typeof(DateOnly)
            || effective == typeof(TimeOnly)
            || effective == typeof(Guid)
            || effective == typeof(Uri)
            || effective == typeof(byte[])
            || effective == typeof(ReadOnlyMemory<byte>)
            || effective == typeof(Memory<byte>);
    }

    private static JsonSerializerOptions GetOrCreateCollectibleOptions(AssemblyLoadContext alc)
    {
        EnsureUnloadEvictionRegistered(alc);
        return AlcOptions.GetValue(alc, static _ => CreateOptions());
    }

    private static void EnsureUnloadEvictionRegistered(AssemblyLoadContext alc)
    {
        EvictionRegisteredAlcs.GetValue(alc, static ctx =>
        {
            // Automatically drop the CWT entry and surgically evict STJ's internal MemberAccessor entries
            // on Unloading — registered for EVERY collectible ALC, including cross-ALC closures!
            ctx.Unloading += static unloadingCtx =>
            {
                AlcOptions.Remove(unloadingCtx);
                StjCollectibleCacheEvictor.EvictUnloadedContextEntries(unloadingCtx);
            };
            return EvictionSentinel;
        });
    }

    private static void FindCollectibleContexts(
        Type type,
        ref AssemblyLoadContext? singleAlc,
        ref bool multipleAlcs)
    {
        AssemblyLoadContext? alc = AssemblyLoadContext.GetLoadContext(type.Assembly);
        if (alc is { IsCollectible: true })
        {
            // Always register Unloading eviction on every discovered collectible ALC even in cross-ALC closures.
            EnsureUnloadEvictionRegistered(alc);

            if (singleAlc is null)
            {
                singleAlc = alc;
            }
            else if (!ReferenceEquals(singleAlc, alc))
            {
                multipleAlcs = true;
            }
        }

        if (type.HasElementType && type.GetElementType() is { } elementType)
        {
            FindCollectibleContexts(elementType, ref singleAlc, ref multipleAlcs);
        }

        if (type.IsGenericType)
        {
            Type[] args = type.GetGenericArguments();
            for (int i = 0; i < args.Length; i++)
            {
                FindCollectibleContexts(args[i], ref singleAlc, ref multipleAlcs);
            }
        }
    }

    private static JsonSerializerOptions CreateOptions()
    {
        JsonSerializerOptions options = new(JsonSerializerDefaults.Web)
        {
            // CRITICAL: Always allocate a distinct DefaultJsonTypeInfoResolver instance.
            // MakeReadOnly(populateMissingResolver: true) uses STJ's singleton DefaultInstance, which causes
            // STJ to share one _cachingContext across host Options, sibling collectible ALCs, and ephemeral options!
            TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
        };
        options.MakeReadOnly();
        return options;
    }
}
