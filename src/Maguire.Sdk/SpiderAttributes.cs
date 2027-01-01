namespace Maguire.Sdk;

/// <summary>
/// Marks a concrete <see cref="Spider"/> class with a stable framework identifier.
/// </summary>
/// <param name="id">Stable spider identifier.</param>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class SpiderAttribute(string id) : Attribute
{
    /// <summary>
    /// Gets the stable spider identifier.
    /// </summary>
    public string Id { get; } = id;

    /// <summary>
    /// Gets or sets an optional human-readable display name (e.g., Chinese label shown in control planes).
    /// </summary>
    public string? DisplayName { get; set; }
}

/// <summary>
/// Marks a method on a <see cref="Spider"/> as an invokable and schedulable operation.
/// </summary>
/// <param name="id">Stable operation identifier.</param>
[AttributeUsage(AttributeTargets.Method, Inherited = false, AllowMultiple = false)]
public sealed class SpiderOperationAttribute(string id) : Attribute
{
    /// <summary>
    /// Gets the stable operation identifier.
    /// </summary>
    public string Id { get; } = id;

    /// <summary>
    /// Gets or sets a value indicating whether this operation is exposed through the open control API.
    /// </summary>
    public bool IsOpenApi { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether this operation is safe to retry automatically on transient failures.
    /// </summary>
    public bool IsRetryable { get; set; } = true;

    /// <summary>
    /// Gets or sets an optional human-readable operation description.
    /// </summary>
    public string? Description { get; set; }
}

/// <summary>
/// Marks a method on a <see cref="Spider"/> as a declarative response handler.
/// </summary>
/// <param name="id">Stable handler identifier.</param>
[AttributeUsage(AttributeTargets.Method, Inherited = false, AllowMultiple = false)]
public sealed class SpiderHandlerAttribute(string id) : Attribute
{
    /// <summary>
    /// Gets the stable handler identifier.
    /// </summary>
    public string Id { get; } = id;

    /// <summary>
    /// Gets or sets an optional human-readable handler description.
    /// </summary>
    public string? Description { get; set; }
}

/// <summary>
/// Assembly-level attribute emitted by <c>Maguire.Generators</c> to register compiled <see cref="ISpiderPackageRegistration"/> metadata.
/// </summary>
/// <param name="registrationType">The generated registration type implementing <see cref="ISpiderPackageRegistration"/>.</param>
[AttributeUsage(AttributeTargets.Assembly, AllowMultiple = true)]
public sealed class SpiderPackageRegistrationAttribute(Type registrationType) : Attribute
{
    /// <summary>
    /// Gets the generated <see cref="ISpiderPackageRegistration"/> implementation type.
    /// </summary>
    public Type RegistrationType { get; } = registrationType;
}
