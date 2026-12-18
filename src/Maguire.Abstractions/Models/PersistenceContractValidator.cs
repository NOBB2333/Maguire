using System.Collections;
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
/// </summary>
public static class PersistenceContractValidator
{
    private const int MaxTraversalDepth = 16;

    /// <summary>
    /// Validates a CLR <see cref="Type"/> against the durable persistence contract.
    /// </summary>
    /// <param name="type">The type to inspect.</param>
    /// <returns>The validation result.</returns>
    public static PersistenceValidationResult ValidateType(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        List<string> violations = [];
        HashSet<Type> visited = [];
        InspectType(type, type.Name, 0, visited, violations);
        return new PersistenceValidationResult(violations.Count == 0, violations);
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
            return new PersistenceValidationResult(true, Array.Empty<string>());
        }

        List<string> violations = [];
        HashSet<object> visitedObjects = new(ReferenceEqualityComparer.Instance);
        HashSet<Type> visitedTypes = [];
        InspectObject(value, value.GetType().Name, 0, visitedObjects, visitedTypes, violations);
        return new PersistenceValidationResult(violations.Count == 0, violations);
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

        const BindingFlags flags = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;
        foreach (FieldInfo field in effective.GetFields(flags))
        {
            InspectType(field.FieldType, $"{path}.{field.Name}", depth + 1, visited, violations);
        }

        foreach (PropertyInfo prop in effective.GetProperties(BindingFlags.Instance | BindingFlags.Public))
        {
            if (prop.GetIndexParameters().Length == 0 && prop.CanRead)
            {
                InspectType(prop.PropertyType, $"{path}.{prop.Name}", depth + 1, visited, violations);
            }
        }
    }

    private static void InspectObject(
        object value,
        string path,
        int depth,
        HashSet<object> visitedObjects,
        HashSet<Type> visitedTypes,
        List<string> violations)
    {
        if (depth > MaxTraversalDepth)
        {
            return;
        }

        Type runtimeType = value.GetType();
        if (IsSafeScalarType(runtimeType))
        {
            return;
        }

        if (IsForbiddenLeafType(runtimeType, out string reason))
        {
            violations.Add($"{path}: {reason}");
            return;
        }

        if (!runtimeType.IsValueType && !visitedObjects.Add(value))
        {
            return;
        }

        if (value is IEnumerable enumerable)
        {
            int index = 0;
            foreach (object? item in enumerable)
            {
                if (item is not null)
                {
                    InspectObject(item, $"{path}[{index}]", depth + 1, visitedObjects, visitedTypes, violations);
                }

                if (++index >= 64)
                {
                    break;
                }
            }

            return;
        }

        const BindingFlags flags = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;
        foreach (FieldInfo field in runtimeType.GetFields(flags))
        {
            if (IsForbiddenLeafType(field.FieldType, out string fieldReason))
            {
                violations.Add($"{path}.{field.Name}: {fieldReason}");
                continue;
            }

            object? fieldValue = field.GetValue(value);
            if (fieldValue is not null)
            {
                InspectObject(fieldValue, $"{path}.{field.Name}", depth + 1, visitedObjects, visitedTypes, violations);
            }
        }

        foreach (PropertyInfo prop in runtimeType.GetProperties(BindingFlags.Instance | BindingFlags.Public))
        {
            if (prop.GetIndexParameters().Length != 0 || !prop.CanRead)
            {
                continue;
            }

            if (IsForbiddenLeafType(prop.PropertyType, out string propReason))
            {
                violations.Add($"{path}.{prop.Name}: {propReason}");
                continue;
            }

            if (visitedTypes.Add(prop.PropertyType))
            {
                InspectType(prop.PropertyType, $"{path}.{prop.Name}", depth + 1, visitedTypes, violations);
            }

            object? propValue = prop.GetValue(value);
            if (propValue is not null)
            {
                InspectObject(propValue, $"{path}.{prop.Name}", depth + 1, visitedObjects, visitedTypes, violations);
            }
        }
    }
}
