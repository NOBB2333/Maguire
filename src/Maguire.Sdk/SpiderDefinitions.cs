using System.Collections.ObjectModel;
using System.Runtime.CompilerServices;
using Maguire.Abstractions.Models;

namespace Maguire.Sdk;

/// <summary>
/// Fluent metadata builder passed to <see cref="Spider.Configure"/> during plugin registration.
/// </summary>
public sealed class SpiderMetadataBuilder
{
    private readonly Dictionary<string, string> _metadata = new(StringComparer.Ordinal);

    /// <summary>
    /// Adds or updates a static metadata entry for the spider definition.
    /// </summary>
    /// <param name="key">Non-whitespace metadata key.</param>
    /// <param name="value">Metadata value.</param>
    /// <returns>This builder instance.</returns>
    public SpiderMetadataBuilder WithMetadata(string key, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentNullException.ThrowIfNull(value);
        _metadata[key.Trim()] = value;
        return this;
    }

    /// <summary>
    /// Sets the default authorized source identifier declared by this spider.
    /// </summary>
    /// <param name="sourceId">Default source identifier.</param>
    /// <returns>This builder instance.</returns>
    public SpiderMetadataBuilder WithDefaultSource(string sourceId) =>
        WithMetadata("default_source_id", sourceId);

    /// <summary>
    /// Sets the default authorization scope declared by this spider.
    /// </summary>
    /// <param name="authorizationScope">Default authorization scope.</param>
    /// <returns>This builder instance.</returns>
    public SpiderMetadataBuilder WithDefaultAuthorizationScope(string authorizationScope) =>
        WithMetadata("default_authorization_scope", authorizationScope);

    /// <summary>
    /// Builds an immutable metadata dictionary.
    /// </summary>
    /// <returns>Read-only metadata snapshot.</returns>
    public IReadOnlyDictionary<string, string> Build() =>
        new ReadOnlyDictionary<string, string>(new Dictionary<string, string>(_metadata, StringComparer.Ordinal));
}

/// <summary>
/// Abstract base class for Maguire spiders supporting both declarative <see cref="SeedAsync"/>/<c>[SpiderHandler]</c>
/// flows and imperative <c>[SpiderOperation]</c> flows.
/// </summary>
public abstract class Spider
{
    /// <summary>
    /// Produces initial seed requests for a Run. Defaults to an empty asynchronous stream.
    /// </summary>
    /// <param name="context">Seed input context.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An asynchronous stream of initial declarative <see cref="RequestSpec"/> values.</returns>
    public virtual async IAsyncEnumerable<RequestSpec> SeedAsync(
        SpiderSeedContext context,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await Task.CompletedTask.ConfigureAwait(false);
        yield break;
    }

    /// <summary>
    /// Optional registration-time hook for declaring static spider metadata.
    /// </summary>
    /// <param name="builder">The metadata builder.</param>
    public virtual void Configure(SpiderMetadataBuilder builder)
    {
    }
}

/// <summary>
/// Compiled descriptor and zero-reflection static dispatch delegate for a <c>[SpiderOperation]</c> method.
/// </summary>
public sealed record OperationDescriptor(
    string Id,
    string MethodName,
    string InputTypeName,
    string OutputTypeName,
    bool HasTypedInput,
    bool HasTypedOutput,
    bool IsOpenApi,
    bool IsRetryable,
    string? Description,
    Func<Spider, ReadOnlyMemory<byte>, SpiderContext, CancellationToken, ValueTask<ReadOnlyMemory<byte>?>> Invoker);

/// <summary>
/// Compiled descriptor and zero-reflection static dispatch delegate for a <c>[SpiderHandler]</c> method.
/// </summary>
public sealed record HandlerDescriptor(
    string Id,
    string MethodName,
    string? Description,
    Func<Spider, SpiderResponse, SpiderContext, CancellationToken, ValueTask> Invoker);

/// <summary>
/// Immutable compiled definition of a registered <see cref="Spider"/> class.
/// </summary>
public sealed record SpiderDefinition(
    string Id,
    Type SpiderType,
    Func<Spider> Factory,
    IReadOnlyList<OperationDescriptor> Operations,
    IReadOnlyList<HandlerDescriptor> Handlers,
    IReadOnlyDictionary<string, string> Metadata);

/// <summary>
/// Compile-time generated package registration contract consumed by <c>PluginLoader</c> and <c>Runtime</c>.
/// </summary>
public interface ISpiderPackageRegistration
{
    /// <summary>
    /// Gets all spider definitions compiled into the package assembly.
    /// </summary>
    IReadOnlyList<SpiderDefinition> Spiders { get; }
}
