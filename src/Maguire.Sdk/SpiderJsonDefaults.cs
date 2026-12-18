using System.Runtime.CompilerServices;
using System.Runtime.Loader;
using System.Text.Json;

namespace Maguire.Sdk;

/// <summary>
/// Canonical <see cref="JsonSerializerOptions"/> used by the Maguire SDK and generated dispatchers.
/// </summary>
public static class SpiderJsonDefaults
{
    private static readonly ConditionalWeakTable<AssemblyLoadContext, JsonSerializerOptions> AlcOptions = new();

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
    public static JsonSerializerOptions ForType<T>()
    {
        AssemblyLoadContext? alc = AssemblyLoadContext.GetLoadContext(typeof(T).Assembly);
        if (alc is null || alc == AssemblyLoadContext.Default || !alc.IsCollectible)
        {
            return Options;
        }

        return AlcOptions.GetValue(alc, static _ => CreateOptions());
    }

    private static JsonSerializerOptions CreateOptions()
    {
        JsonSerializerOptions options = new(JsonSerializerDefaults.Web);
        options.MakeReadOnly(populateMissingResolver: true);
        return options;
    }
}
