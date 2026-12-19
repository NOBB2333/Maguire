using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Collections.ObjectModel;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Result of validating a type or object graph against Maguire's durable persistence contract (D01).
/// </summary>
/// <param name="IsValid"><see langword="true"/> if no non-durable CLR runtime types or closures were detected.</param>
/// <param name="Violations">Descriptive violation messages when invalid.</param>
public sealed record PersistenceValidationResult(bool IsValid, IReadOnlyList<string> Violations);

/// <summary>
/// Static validator ensuring durable task inputs and DTOs do not retain non-serializable CLR runtime types,
/// delegates, closures, network clients, or cancellation tokens (D01).
/// Uses a <see cref="ConditionalWeakTable{TKey, TValue}"/> per-<see cref="Type"/> validation plan cache so
/// hot-path validation of verified pure-data types incurs zero reflection and zero allocations without ever
/// pinning collectible plugin <see cref="System.Runtime.Loader.AssemblyLoadContext"/> instances.
/// </summary>
public static class PersistenceContractValidator
{
    private const int MaxTraversalDepth = 16;

    private static readonly PersistenceValidationResult ValidResult =
        new(true, Array.Empty<string>());

    private static readonly ConditionalWeakTable<Type, TypeValidationPlan> PlanCache = new();

    /// <summary>
    /// Validates a CLR <see cref="Type"/> against the durable persistence contract.
    /// </summary>
    /// <param name="type">The type to inspect.</param>
    /// <returns>The validation result.</returns>
    public static PersistenceValidationResult ValidateType(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        if (IsSafeScalarType(type))
        {
            return ValidResult;
        }

        TypeValidationPlan plan = GetOrCreatePlan(type);
        return plan.StaticResult;
    }

    /// <summary>
    /// Validates a runtime object instance graph against the durable persistence contract.
    /// </summary>
    /// <param name="value">The object graph to inspect (<see langword="null"/> is valid).</param>
    /// <returns>The validation result.</returns>
    public static PersistenceValidationResult ValidateObject(object? value)
    {
        if (value is null)
        {
            return ValidResult;
        }

        Type runtimeType = value.GetType();
        if (IsSafeScalarType(runtimeType))
        {
            return ValidResult;
        }

        TypeValidationPlan plan = GetOrCreatePlan(runtimeType);
        if (plan.IsDeeplySafe)
        {
            return ValidResult;
        }

        List<string>? violations = null;
        HashSet<object>? visitedObjects = null;
        InspectObject(value, plan, runtimeType.Name, 0, ref visitedObjects, ref violations);
        return violations is null || violations.Count == 0
            ? ValidResult
            : new PersistenceValidationResult(false, violations);
    }

    /// <summary>
    /// Validates a CLR <see cref="Type"/> and throws <see cref="InvalidOperationException"/> if invalid.
    /// </summary>
    /// <param name="type">The type to validate.</param>
    public static void ValidateTypeOrThrow(Type type)
    {
        PersistenceValidationResult result = ValidateType(type);
        if (!result.IsValid)
        {
            throw new InvalidOperationException(
                $"Type '{type.FullName}' violates durable persistence contract: {string.Join("; ", result.Violations)}");
        }
    }

    /// <summary>
    /// Validates a runtime object instance and throws <see cref="InvalidOperationException"/> if invalid.
    /// </summary>
    /// <param name="value">The value to validate.</param>
    public static void ValidateOrThrow(object? value)
    {
        PersistenceValidationResult result = ValidateObject(value);
        if (!result.IsValid)
        {
            throw new InvalidOperationException(
                $"Object violates durable persistence contract: {string.Join("; ", result.Violations)}");
        }
    }

    private static TypeValidationPlan GetOrCreatePlan(Type type) =>
        PlanCache.GetValue(type, static t => BuildPlan(t));

    private static TypeValidationPlan BuildPlan(Type type)
    {
        Type effective = Nullable.GetUnderlyingType(type) ?? type;

        if (IsSafeScalarType(effective))
        {
            return TypeValidationPlan.DeeplySafe;
        }

        if (IsForbiddenLeafType(effective, out string leafReason))
        {
            string[] leafViolations = [$"{effective.Name}: {leafReason}"];
            return new TypeValidationPlan(
                isDeeplySafe: false,
                isForbiddenLeaf: true,
                forbiddenLeafReason: leafReason,
                isEnumerable: false,
                comparerProperties: Array.Empty<PropertyInfo>(),
                staticViolations: leafViolations,
                staticResult: new PersistenceValidationResult(false, leafViolations),
                dynamicFields: Array.Empty<FieldInfo>(),
                dynamicProperties: Array.Empty<PropertyInfo>());
        }

        List<string> staticViolations = [];
        HashSet<Type> visitedStatic = [];
        InspectType(effective, effective.Name, 0, visitedStatic, staticViolations);

        string[] frozenViolations = staticViolations.Count == 0
            ? Array.Empty<string>()
            : staticViolations.ToArray();
        PersistenceValidationResult staticResult = frozenViolations.Length == 0
            ? ValidResult
            : new PersistenceValidationResult(false, frozenViolations);

        bool isEnumerable = typeof(IEnumerable).IsAssignableFrom(effective);

        if (frozenViolations.Length > 0)
        {
            return new TypeValidationPlan(
                isDeeplySafe: false,
                isForbiddenLeaf: false,
                forbiddenLeafReason: null,
                isEnumerable: isEnumerable,
                comparerProperties: Array.Empty<PropertyInfo>(),
                staticViolations: frozenViolations,
                staticResult: staticResult,
                dynamicFields: Array.Empty<FieldInfo>(),
                dynamicProperties: Array.Empty<PropertyInfo>());
        }

        HashSet<Type> safetyVisited = [];
        bool deeplySafe = ComputeIsDeeplySafe(effective, 0, safetyVisited);
        if (deeplySafe)
        {
            return TypeValidationPlan.DeeplySafe;
        }

        // Exact BCL collections (e.g. List<T>, Dictionary<K,V>, HashSet<T>, ImmutableHashSet<T>, ImmutableDictionary<K,V>, T[]):
        // iterate elements and validate Comparer / KeyComparer / ValueComparer properties, skipping internal BCL storage buffers.
        // Note: ReadOnlyCollection<> and ReadOnlyDictionary<,> are intentionally NOT in IsExactTrustedBclCollection so their
        // wrapped backing IList<T> / IDictionary<K,V> fields are traversed via DynamicFields.
        if (effective.IsArray || IsExactTrustedBclCollection(effective))
        {
            PropertyInfo[] comparerProps = GetComparerProperties(effective);
            return new TypeValidationPlan(
                isDeeplySafe: false,
                isForbiddenLeaf: false,
                forbiddenLeafReason: null,
                isEnumerable: true,
                comparerProperties: comparerProps,
                staticViolations: frozenViolations,
                staticResult: staticResult,
                dynamicFields: Array.Empty<FieldInfo>(),
                dynamicProperties: Array.Empty<PropertyInfo>());
        }

        // Non-BCL types (including ReadOnlyCollection<>/ReadOnlyDictionary<,> and user IEnumerable subclasses):
        // walk the FULL inheritance chain with DeclaredOnly so base-class private fields are never skipped.
        List<FieldInfo> allFields = GetAllInstanceFields(effective, skipTrustedBclCollectionBase: isEnumerable);
        List<FieldInfo>? dynamicFields = null;
        for (int i = 0; i < allFields.Count; i++)
        {
            FieldInfo field = allFields[i];
            if (IsSafeScalarType(field.FieldType) || IsTypeKnownDeeplySafe(field.FieldType))
            {
                continue;
            }

            dynamicFields ??= [];
            dynamicFields.Add(field);
        }

        List<PropertyInfo> allProps = GetAllPublicReadableProperties(effective, skipTrustedBclCollectionBase: isEnumerable);
        List<PropertyInfo>? dynamicProperties = null;
        for (int i = 0; i < allProps.Count; i++)
        {
            PropertyInfo prop = allProps[i];
            if (IsSafeScalarType(prop.PropertyType) || IsTypeKnownDeeplySafe(prop.PropertyType))
            {
                continue;
            }

            dynamicProperties ??= [];
            dynamicProperties.Add(prop);
        }

        return new TypeValidationPlan(
            isDeeplySafe: false,
            isForbiddenLeaf: false,
            forbiddenLeafReason: null,
            isEnumerable: isEnumerable,
            comparerProperties: isEnumerable ? GetComparerProperties(effective) : Array.Empty<PropertyInfo>(),
            staticViolations: frozenViolations,
            staticResult: staticResult,
            dynamicFields: dynamicFields is null ? Array.Empty<FieldInfo>() : dynamicFields.ToArray(),
            dynamicProperties: dynamicProperties is null ? Array.Empty<PropertyInfo>() : dynamicProperties.ToArray());
    }

    private static bool IsTypeKnownDeeplySafe(Type type)
    {
        Type effective = Nullable.GetUnderlyingType(type) ?? type;
        if (IsSafeScalarType(effective))
        {
            return true;
        }

        // Only sealed classes or value types can guarantee no polymorphic subclass hiding a forbidden runtime member.
        if (!effective.IsValueType && !effective.IsSealed)
        {
            return false;
        }

        return ComputeIsDeeplySafe(effective, 0, []);
    }

    private static bool ComputeIsDeeplySafe(Type type, int depth, HashSet<Type> visiting)
    {
        if (depth > MaxTraversalDepth)
        {
            return false;
        }

        Type effective = Nullable.GetUnderlyingType(type) ?? type;
        if (IsSafeScalarType(effective))
        {
            return true;
        }

        if (IsForbiddenLeafType(effective, out _))
        {
            return false;
        }

        if (effective.IsArray)
        {
            Type? elementType = effective.GetElementType();
            if (elementType is null)
            {
                return false;
            }

            // Sealed or value-type arrays cannot hold subtypes of their element type.
            return (elementType.IsValueType || elementType.IsSealed) &&
                   ComputeIsDeeplySafe(elementType, depth + 1, visiting);
        }

        // ONLY truly sealed/value-type collections without custom comparers may fast-path as DeeplySafe.
        // Unsealed collections (List<>, ReadOnlyCollection<>, HashSet<>, Dictionary<,>, ReadOnlyDictionary<,>)
        // MUST NOT be marked DeeplySafe because a subclass or custom comparer can carry forbidden state!
        if (effective.IsGenericType)
        {
            Type genericDef = effective.GetGenericTypeDefinition();
            if (genericDef == typeof(ImmutableArray<>) ||
                genericDef == typeof(ImmutableList<>) ||
                genericDef == typeof(KeyValuePair<,>))
            {
                Type[] args = effective.GetGenericArguments();
                for (int i = 0; i < args.Length; i++)
                {
                    Type arg = Nullable.GetUnderlyingType(args[i]) ?? args[i];
                    if ((!arg.IsValueType && !arg.IsSealed) || !ComputeIsDeeplySafe(arg, depth + 1, visiting))
                    {
                        return false;
                    }
                }

                return true;
            }
        }

        if (typeof(IEnumerable).IsAssignableFrom(effective))
        {
            return false;
        }

        // Non-sealed classes, interfaces, or object can hold arbitrary polymorphic runtime values.
        if (!effective.IsValueType && !effective.IsSealed)
        {
            return false;
        }

        // Conservative: recursive/cyclic types fall back to runtime graph traversal with cycle tracking.
        if (!visiting.Add(effective))
        {
            return false;
        }

        try
        {
            // Walk FULL inheritance hierarchy with DeclaredOnly so base-class private fields are never skipped.
            List<FieldInfo> fields = GetAllInstanceFields(effective, skipTrustedBclCollectionBase: false);
            for (int i = 0; i < fields.Count; i++)
            {
                if (!ComputeIsDeeplySafe(fields[i].FieldType, depth + 1, visiting))
                {
                    return false;
                }
            }

            List<PropertyInfo> props = GetAllPublicReadableProperties(effective, skipTrustedBclCollectionBase: false);
            for (int i = 0; i < props.Count; i++)
            {
                if (!ComputeIsDeeplySafe(props[i].PropertyType, depth + 1, visiting))
                {
                    return false;
                }
            }

            return true;
        }
        finally
        {
            visiting.Remove(effective);
        }
    }

    private static bool IsExactTrustedBclCollection(Type effective)
    {
        if (!effective.IsGenericType)
        {
            return false;
        }

        Type genericDef = effective.GetGenericTypeDefinition();
        return genericDef == typeof(List<>) ||
               genericDef == typeof(HashSet<>) ||
               genericDef == typeof(Dictionary<,>) ||
               genericDef == typeof(Queue<>) ||
               genericDef == typeof(Stack<>) ||
               genericDef == typeof(LinkedList<>) ||
               genericDef == typeof(ConcurrentBag<>) ||
               genericDef == typeof(ConcurrentQueue<>) ||
               genericDef == typeof(ConcurrentStack<>) ||
               genericDef == typeof(ConcurrentDictionary<,>) ||
               genericDef == typeof(ImmutableHashSet<>) ||
               genericDef == typeof(ImmutableDictionary<,>) ||
               genericDef == typeof(ImmutableQueue<>) ||
               genericDef == typeof(ImmutableStack<>) ||
               genericDef == typeof(ImmutableArray<>) ||
               genericDef == typeof(ImmutableList<>);
    }

    private static PropertyInfo[] GetComparerProperties(Type effective)
    {
        List<PropertyInfo>? found = null;
        TryAddComparerProperty(effective, "Comparer", ref found);
        TryAddComparerProperty(effective, "KeyComparer", ref found);
        TryAddComparerProperty(effective, "ValueComparer", ref found);
        return found is null ? Array.Empty<PropertyInfo>() : found.ToArray();
    }

    private static void TryAddComparerProperty(Type effective, string propertyName, ref List<PropertyInfo>? found)
    {
        PropertyInfo? prop = effective.GetProperty(propertyName, BindingFlags.Instance | BindingFlags.Public);
        if (prop is { CanRead: true } && prop.GetIndexParameters().Length == 0)
        {
            found ??= [];
            found.Add(prop);
        }
    }

    private static bool IsTrustedBuiltInComparer(object comparer)
    {
        if (ReferenceEquals(comparer, ReferenceEqualityComparer.Instance))
        {
            return true;
        }

        // Only fast-path built-in StringComparer instances from CoreLib; let all other comparers
        // (including EqualityComparer<T>.Default and EqualityComparer<T>.Create(...)) traverse via GetOrCreatePlan
        // so delegate-backed CreateEqualityComparer<T> is caught while stateless Default comparers cache DeeplySafe!
        return comparer is StringComparer && comparer.GetType().Assembly == typeof(object).Assembly;
    }

    private static List<FieldInfo> GetAllInstanceFields(Type type, bool skipTrustedBclCollectionBase)
    {
        const BindingFlags declaredFlags =
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly;
        List<FieldInfo> fields = [];
        for (Type? current = type;
             current is not null && current != typeof(object) && current != typeof(ValueType);
             current = current.BaseType)
        {
            if (skipTrustedBclCollectionBase && IsExactTrustedBclCollection(current))
            {
                break;
            }

            FieldInfo[] declared = current.GetFields(declaredFlags);
            for (int i = 0; i < declared.Length; i++)
            {
                fields.Add(declared[i]);
            }
        }

        return fields;
    }

    private static List<PropertyInfo> GetAllPublicReadableProperties(Type type, bool skipTrustedBclCollectionBase)
    {
        const BindingFlags declaredFlags =
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.DeclaredOnly;
        List<PropertyInfo> props = [];
        HashSet<string>? seenNames = null;
        for (Type? current = type;
             current is not null && current != typeof(object) && current != typeof(ValueType);
             current = current.BaseType)
        {
            if (skipTrustedBclCollectionBase && IsExactTrustedBclCollection(current))
            {
                break;
            }

            PropertyInfo[] declared = current.GetProperties(declaredFlags);
            for (int i = 0; i < declared.Length; i++)
            {
                PropertyInfo prop = declared[i];
                if (prop.GetIndexParameters().Length != 0 || !prop.CanRead)
                {
                    continue;
                }

                seenNames ??= new HashSet<string>(StringComparer.Ordinal);
                if (seenNames.Add(prop.Name))
                {
                    props.Add(prop);
                }
            }
        }

        return props;
    }

    private static bool IsForbiddenLeafType(Type type, out string reason)
    {
        if (typeof(Delegate).IsAssignableFrom(type))
        {
            reason = $"CLR Delegate '{type.Name}' cannot be persisted";
            return true;
        }

        if (typeof(Type).IsAssignableFrom(type))
        {
            reason = $"CLR Type reference '{type.Name}' cannot be persisted";
            return true;
        }

        if (typeof(Task).IsAssignableFrom(type) || IsValueTask(type))
        {
            reason = $"Asynchronous handle '{type.Name}' cannot be persisted";
            return true;
        }

        if (typeof(Stream).IsAssignableFrom(type))
        {
            reason = $"Live Stream '{type.Name}' cannot be persisted";
            return true;
        }

        if (typeof(HttpClient).IsAssignableFrom(type) ||
            typeof(HttpRequestMessage).IsAssignableFrom(type) ||
            typeof(HttpResponseMessage).IsAssignableFrom(type) ||
            typeof(HttpMessageHandler).IsAssignableFrom(type))
        {
            reason = $"HTTP runtime object '{type.Name}' cannot be persisted";
            return true;
        }

        if (type == typeof(CancellationToken) || typeof(CancellationTokenSource).IsAssignableFrom(type))
        {
            reason = $"Cancellation handle '{type.Name}' cannot be persisted";
            return true;
        }

        if (IsAsyncEnumerable(type))
        {
            reason = $"Asynchronous stream '{type.Name}' cannot be persisted";
            return true;
        }

        if (IsCompilerGeneratedClosureType(type))
        {
            reason = $"Compiler-generated closure or state machine '{type.Name}' cannot be persisted";
            return true;
        }

        reason = string.Empty;
        return false;
    }

    private static bool IsValueTask(Type type) =>
        type == typeof(ValueTask) ||
        (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(ValueTask<>));

    private static bool IsAsyncEnumerable(Type type)
    {
        if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IAsyncEnumerable<>))
        {
            return true;
        }

        foreach (Type iface in type.GetInterfaces())
        {
            if (iface.IsGenericType && iface.GetGenericTypeDefinition() == typeof(IAsyncEnumerable<>))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsCompilerGeneratedClosureType(Type type)
    {
        if (typeof(IAsyncStateMachine).IsAssignableFrom(type))
        {
            return true;
        }

        if (type.GetCustomAttribute<CompilerGeneratedAttribute>() is not null &&
            (type.Name.Contains("DisplayClass", StringComparison.Ordinal) ||
             type.Name.Contains("<>c", StringComparison.Ordinal)))
        {
            return true;
        }

        return false;
    }

    private static bool IsSafeScalarType(Type type)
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
            || effective == typeof(ReadOnlyMemory<byte>)
            || effective == typeof(Memory<byte>);
    }

    private static void InspectType(
        Type type,
        string path,
        int depth,
        HashSet<Type> visited,
        List<string> violations)
    {
        if (depth > MaxTraversalDepth)
        {
            return;
        }

        Type effective = Nullable.GetUnderlyingType(type) ?? type;
        if (IsSafeScalarType(effective))
        {
            return;
        }

        if (IsForbiddenLeafType(effective, out string reason))
        {
            violations.Add($"{path}: {reason}");
            return;
        }

        if (!visited.Add(effective))
        {
            return;
        }

        if (effective.IsArray)
        {
            Type? elementType = effective.GetElementType();
            if (elementType is not null)
            {
                InspectType(elementType, $"{path}[]", depth + 1, visited, violations);
            }

            return;
        }

        if (effective.IsGenericType)
        {
            foreach (Type arg in effective.GetGenericArguments())
            {
                InspectType(arg, $"{path}<{arg.Name}>", depth + 1, visited, violations);
            }
        }

        if (IsExactTrustedBclCollection(effective))
        {
            return;
        }

        bool isEnumerable = typeof(IEnumerable).IsAssignableFrom(effective);
        List<FieldInfo> fields = GetAllInstanceFields(effective, skipTrustedBclCollectionBase: isEnumerable);
        for (int i = 0; i < fields.Count; i++)
        {
            FieldInfo field = fields[i];
            InspectType(field.FieldType, $"{path}.{field.Name}", depth + 1, visited, violations);
        }

        List<PropertyInfo> props = GetAllPublicReadableProperties(effective, skipTrustedBclCollectionBase: isEnumerable);
        for (int i = 0; i < props.Count; i++)
        {
            PropertyInfo prop = props[i];
            InspectType(prop.PropertyType, $"{path}.{prop.Name}", depth + 1, visited, violations);
        }
    }

    private static void InspectObject(
        object value,
        TypeValidationPlan plan,
        string path,
        int depth,
        ref HashSet<object>? visitedObjects,
        ref List<string>? violations)
    {
        if (depth > MaxTraversalDepth || plan.IsDeeplySafe)
        {
            return;
        }

        if (plan.IsForbiddenLeaf)
        {
            violations ??= [];
            violations.Add($"{path}: {plan.ForbiddenLeafReason}");
            return;
        }

        if (plan.StaticViolations.Length > 0)
        {
            violations ??= [];
            for (int i = 0; i < plan.StaticViolations.Length; i++)
            {
                violations.Add(depth == 0 ? plan.StaticViolations[i] : $"{path} -> {plan.StaticViolations[i]}");
            }

            return;
        }

        Type runtimeType = value.GetType();
        if (!runtimeType.IsValueType)
        {
            visitedObjects ??= new HashSet<object>(ReferenceEqualityComparer.Instance);
            if (!visitedObjects.Add(value))
            {
                return;
            }
        }

        PropertyInfo[] comparerProps = plan.ComparerProperties;
        for (int i = 0; i < comparerProps.Length; i++)
        {
            PropertyInfo comparerProp = comparerProps[i];
            object? comparerVal = comparerProp.GetValue(value);
            if (comparerVal is not null && !IsTrustedBuiltInComparer(comparerVal))
            {
                Type comparerType = comparerVal.GetType();
                TypeValidationPlan comparerPlan = GetOrCreatePlan(comparerType);
                if (!comparerPlan.IsDeeplySafe)
                {
                    InspectObject(comparerVal, comparerPlan, $"{path}.{comparerProp.Name}", depth + 1, ref visitedObjects, ref violations);
                }
            }
        }

        if (plan.IsEnumerable && value is IEnumerable enumerable)
        {
            int index = 0;
            foreach (object? item in enumerable)
            {
                if (item is not null)
                {
                    Type itemType = item.GetType();
                    if (!IsSafeScalarType(itemType))
                    {
                        TypeValidationPlan itemPlan = GetOrCreatePlan(itemType);
                        if (!itemPlan.IsDeeplySafe)
                        {
                            InspectObject(item, itemPlan, $"{path}[{index}]", depth + 1, ref visitedObjects, ref violations);
                        }
                    }
                }

                if (++index >= 64)
                {
                    break;
                }
            }
        }

        // Always ALSO traverse dynamic fields & properties (essential for non-BCL IEnumerable subclasses!).
        FieldInfo[] fields = plan.DynamicFields;
        for (int i = 0; i < fields.Length; i++)
        {
            FieldInfo field = fields[i];
            object? fieldValue = field.GetValue(value);
            if (fieldValue is not null)
            {
                Type fieldRuntimeType = fieldValue.GetType();
                if (!IsSafeScalarType(fieldRuntimeType))
                {
                    TypeValidationPlan fieldPlan = GetOrCreatePlan(fieldRuntimeType);
                    if (!fieldPlan.IsDeeplySafe)
                    {
                        InspectObject(fieldValue, fieldPlan, $"{path}.{field.Name}", depth + 1, ref visitedObjects, ref violations);
                    }
                }
            }
        }

        PropertyInfo[] props = plan.DynamicProperties;
        for (int i = 0; i < props.Length; i++)
        {
            PropertyInfo prop = props[i];
            object? propValue = prop.GetValue(value);
            if (propValue is not null)
            {
                Type propRuntimeType = propValue.GetType();
                if (!IsSafeScalarType(propRuntimeType))
                {
                    TypeValidationPlan propPlan = GetOrCreatePlan(propRuntimeType);
                    if (!propPlan.IsDeeplySafe)
                    {
                        InspectObject(propValue, propPlan, $"{path}.{prop.Name}", depth + 1, ref visitedObjects, ref violations);
                    }
                }
            }
        }
    }

    private sealed class TypeValidationPlan
    {
        public static readonly TypeValidationPlan DeeplySafe = new(
            isDeeplySafe: true,
            isForbiddenLeaf: false,
            forbiddenLeafReason: null,
            isEnumerable: false,
            comparerProperties: Array.Empty<PropertyInfo>(),
            staticViolations: Array.Empty<string>(),
            staticResult: ValidResult,
            dynamicFields: Array.Empty<FieldInfo>(),
            dynamicProperties: Array.Empty<PropertyInfo>());

        public TypeValidationPlan(
            bool isDeeplySafe,
            bool isForbiddenLeaf,
            string? forbiddenLeafReason,
            bool isEnumerable,
            PropertyInfo[] comparerProperties,
            string[] staticViolations,
            PersistenceValidationResult staticResult,
            FieldInfo[] dynamicFields,
            PropertyInfo[] dynamicProperties)
        {
            IsDeeplySafe = isDeeplySafe;
            IsForbiddenLeaf = isForbiddenLeaf;
            ForbiddenLeafReason = forbiddenLeafReason;
            IsEnumerable = isEnumerable;
            ComparerProperties = comparerProperties;
            StaticViolations = staticViolations;
            StaticResult = staticResult;
            DynamicFields = dynamicFields;
            DynamicProperties = dynamicProperties;
        }

        public bool IsDeeplySafe { get; }
        public bool IsForbiddenLeaf { get; }
        public string? ForbiddenLeafReason { get; }
        public bool IsEnumerable { get; }
        public PropertyInfo[] ComparerProperties { get; }
        public string[] StaticViolations { get; }
        public PersistenceValidationResult StaticResult { get; }
        public FieldInfo[] DynamicFields { get; }
        public PropertyInfo[] DynamicProperties { get; }
    }
}
