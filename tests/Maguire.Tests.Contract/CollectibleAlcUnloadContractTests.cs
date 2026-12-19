using System.Collections;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.Loader;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Models;
using Maguire.Parsing;
using Maguire.Sdk;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Xunit;

namespace Maguire.Tests.Contract;

/// <summary>
/// Real collectible <see cref="AssemblyLoadContext"/> unload tests proving that
/// <see cref="SpiderJsonDefaults"/> (direct, <c>List&lt;PluginDto&gt;</c>, <c>Dictionary&lt;string, PluginDto&gt;</c>,
/// <c>PluginDto[]</c>, polymorphic <c>object</c>, polymorphic <c>Dictionary&lt;string, object&gt;</c>, host wrapper DTOs,
/// and 2-ALC sibling/cross-ALC closures with targeted STJ eviction), <see cref="JsonContentParser"/>,
/// <see cref="PersistenceContractValidator"/>, and <see cref="CsvContentParser"/> never pin collectible plugin assemblies.
/// </summary>
public sealed class CollectibleAlcUnloadContractTests
{
    private static readonly Lazy<byte[]> CompiledPluginAssemblyA = new(() => CompileDynamicPluginAssembly("DynamicPluginA"));
    private static readonly Lazy<byte[]> CompiledPluginAssemblyB = new(() => CompileDynamicPluginAssembly("DynamicPluginB"));

    private sealed class CollectiblePluginAlc : AssemblyLoadContext
    {
        public CollectiblePluginAlc()
            : base(isCollectible: true)
        {
        }
    }

    private sealed class HostPolymorphicEnvelope
    {
        public string Tag { get; init; } = "host";
        public object? Payload { get; init; }
    }

    private sealed class HostGenericEnvelope<T>
    {
        public T? Key { get; init; }
        public object? Payload { get; init; }
    }

    [Fact]
    public void SpiderJsonDefaults_Never_Pins_Collectible_Plugin_Alc_For_Direct_Collections_And_Polymorphic_Containers()
    {
        WeakReference alcRef = ExerciseSpiderJsonDefaultsAndUnload(CompiledPluginAssemblyA.Value);
        AssertCollected(
            alcRef,
            "SpiderJsonDefaults (direct, List<PluginDto>, Dictionary<string, PluginDto>, PluginDto[], polymorphic object, Dictionary<string, object>, List<object>, object[], HostEnvelope)");
    }

    [Fact]
    public void SpiderJsonDefaults_Two_Collectible_Alcs_CrossClosure_Unloads_A_While_Sibling_B_Stays_Functional_With_TargetedEvictor()
    {
        CollectiblePluginAlc alcB = new();
        try
        {
            using MemoryStream peB = new(CompiledPluginAssemblyB.Value, writable: false);
            Assembly asmB = alcB.LoadFromStream(peB);
            Type dtoBType = asmB.GetType("DynamicPluginB.PluginDto", throwOnError: true)!;
            object dtoB = Activator.CreateInstance(dtoBType, "sibling-B", 99)!;

            // Exercise ALC B before unloading ALC A
            byte[] beforeBytes = SpiderJsonDefaults.SerializeToUtf8Bytes<object>(dtoB);
            Assert.Contains("sibling-B", Encoding.UTF8.GetString(beforeBytes), StringComparison.Ordinal);

            // Load ALC A, exercise direct + polymorphic cross-ALC Dictionary<string, object> { a=dtoA, b=dtoB }, then unload A while B stays alive!
            WeakReference alcARef = ExerciseCrossAlcPolymorphicAndUnloadA(CompiledPluginAssemblyA.Value, dtoB);
            AssertCollected(alcARef, "ALC A after 2-ALC polymorphic cross-container serialization");

            // Verify targeted STJ MemberAccessor evictor succeeded (did NOT fall back to null/global clear)!
            Type? evictorType = typeof(SpiderJsonDefaults).Assembly.GetType("Maguire.Sdk.Internal.StjCollectibleCacheEvictor", throwOnError: true);
            FieldInfo? targetedField = evictorType!.GetField("_targetedEvictor", BindingFlags.Static | BindingFlags.NonPublic);
            Assert.NotNull(targetedField);
            Assert.NotNull(targetedField.GetValue(null));

            // Sibling ALC B MUST remain 100% functional after ALC A unloaded!
            byte[] afterBytes = SpiderJsonDefaults.SerializeToUtf8Bytes<object>(dtoB);
            Assert.Contains("sibling-B", Encoding.UTF8.GetString(afterBytes), StringComparison.Ordinal);

            object dtoB2 = Activator.CreateInstance(dtoBType, "sibling-B-after", 100)!;
            byte[] afterDictBytes = SpiderJsonDefaults.SerializeToUtf8Bytes(new Dictionary<string, object> { ["b"] = dtoB2 });
            Assert.Contains("sibling-B-after", Encoding.UTF8.GetString(afterDictBytes), StringComparison.Ordinal);
        }
        finally
        {
            alcB.Unload();
        }
    }

    [Fact]
    public void SpiderJsonDefaults_CrossAlc_Generic_Closure_Registers_Eviction_On_All_Alcs_And_Unloads_Both()
    {
        (WeakReference alcARef, WeakReference alcBRef) = ExerciseCrossAlcGenericClosureAndUnloadBoth(
            CompiledPluginAssemblyA.Value,
            CompiledPluginAssemblyB.Value);

        AssertCollected(alcARef, "ALC A after cross-ALC Tuple<DtoA, DtoB>");
        AssertCollected(alcBRef, "ALC B after cross-ALC Tuple<DtoA, DtoB>");
    }

    [Fact]
    public void JsonContentParser_Never_Pins_Collectible_Plugin_Alc()
    {
        // U1-15R: Hold a long-lived host JsonContentParser across ALC unload to prove static Unloading hook never captures `this`!
        JsonContentParser hostParser = new();
        WeakReference alcRef = ExerciseJsonContentParserAndUnload(CompiledPluginAssemblyA.Value, hostParser);
        AssertCollected(alcRef, "JsonContentParser (long-lived host parser)");
        GC.KeepAlive(hostParser);
    }

    [Fact]
    public void PersistenceContractValidator_Never_Pins_Collectible_Plugin_Alc()
    {
        WeakReference alcRef = ExercisePersistenceValidatorAndUnload(CompiledPluginAssemblyA.Value);
        AssertCollected(alcRef, "PersistenceContractValidator");
    }

    [Fact]
    public void CsvContentParser_Never_Pins_Collectible_Plugin_Alc()
    {
        WeakReference alcRef = ExerciseCsvParserAndUnload(CompiledPluginAssemblyA.Value);
        AssertCollected(alcRef, "CsvContentParser");
    }

    private static void AssertCollected(WeakReference alcRef, string componentName)
    {
        for (int i = 0; i < 25 && alcRef.IsAlive; i++)
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        }

        Assert.False(
            alcRef.IsAlive,
            $"Collectible plugin AssemblyLoadContext remained alive after exercising {componentName}!");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference ExerciseSpiderJsonDefaultsAndUnload(byte[] pluginDllBytes)
    {
        CollectiblePluginAlc alc = new();
        WeakReference alcWeakRef = new(alc, trackResurrection: true);

        using (MemoryStream peStream = new(pluginDllBytes, writable: false))
        {
            Assembly pluginAsm = alc.LoadFromStream(peStream);
            Type dtoType = pluginAsm.GetType("DynamicPluginA.PluginDto", throwOnError: true)!;

            object dto = Activator.CreateInstance(dtoType, "sku-42", 7)!;
            Assert.NotSame(SpiderJsonDefaults.Options, SpiderJsonDefaults.ForType(dtoType));

            Type listType = typeof(List<>).MakeGenericType(dtoType);
            Assert.NotSame(SpiderJsonDefaults.Options, SpiderJsonDefaults.ForType(listType));
            IList listInstance = (IList)Activator.CreateInstance(listType)!;
            listInstance.Add(dto);

            Type dictType = typeof(Dictionary<,>).MakeGenericType(typeof(string), dtoType);
            Assert.NotSame(SpiderJsonDefaults.Options, SpiderJsonDefaults.ForType(dictType));
            IDictionary dictInstance = (IDictionary)Activator.CreateInstance(dictType)!;
            dictInstance["first"] = dto;

            Type arrayType = dtoType.MakeArrayType();
            Assert.NotSame(SpiderJsonDefaults.Options, SpiderJsonDefaults.ForType(arrayType));
            Array arrayInstance = Array.CreateInstance(dtoType, 1);
            arrayInstance.SetValue(dto, 0);

            byte[] directBytes = JsonSerializer.SerializeToUtf8Bytes(dto, dtoType, SpiderJsonDefaults.ForType(dtoType));
            Assert.Contains("sku-42", Encoding.UTF8.GetString(directBytes), StringComparison.Ordinal);

            byte[] listBytes = JsonSerializer.SerializeToUtf8Bytes(listInstance, listType, SpiderJsonDefaults.ForType(listType));
            Assert.Contains("sku-42", Encoding.UTF8.GetString(listBytes), StringComparison.Ordinal);

            byte[] dictBytes = JsonSerializer.SerializeToUtf8Bytes(dictInstance, dictType, SpiderJsonDefaults.ForType(dictType));
            Assert.Contains("sku-42", Encoding.UTF8.GetString(dictBytes), StringComparison.Ordinal);

            byte[] arrayBytes = JsonSerializer.SerializeToUtf8Bytes(arrayInstance, arrayType, SpiderJsonDefaults.ForType(arrayType));
            Assert.Contains("sku-42", Encoding.UTF8.GetString(arrayBytes), StringComparison.Ordinal);

            // Polymorphic object + polymorphic containers MUST isolate out of host SpiderJsonDefaults.Options!
            Assert.Contains("sku-42", Encoding.UTF8.GetString(SpiderJsonDefaults.SerializeToUtf8Bytes<object>(dto)), StringComparison.Ordinal);
            Assert.Contains("sku-42", Encoding.UTF8.GetString(SpiderJsonDefaults.SerializeToUtf8Bytes<object>(listInstance)), StringComparison.Ordinal);
            Assert.Contains("sku-42", Encoding.UTF8.GetString(SpiderJsonDefaults.SerializeToUtf8Bytes<object>(arrayInstance)), StringComparison.Ordinal);

            Dictionary<string, object> polyDict = new() { ["item"] = dto };
            Assert.NotSame(SpiderJsonDefaults.Options, SpiderJsonDefaults.ForValue(polyDict));
            Assert.Contains("sku-42", Encoding.UTF8.GetString(SpiderJsonDefaults.SerializeToUtf8Bytes(polyDict)), StringComparison.Ordinal);

            List<object> polyList = [dto];
            Assert.NotSame(SpiderJsonDefaults.Options, SpiderJsonDefaults.ForValue(polyList));
            Assert.Contains("sku-42", Encoding.UTF8.GetString(SpiderJsonDefaults.SerializeToUtf8Bytes(polyList)), StringComparison.Ordinal);

            object[] polyArr = [dto];
            Assert.NotSame(SpiderJsonDefaults.Options, SpiderJsonDefaults.ForValue(polyArr));
            Assert.Contains("sku-42", Encoding.UTF8.GetString(SpiderJsonDefaults.SerializeToUtf8Bytes(polyArr)), StringComparison.Ordinal);

            HostPolymorphicEnvelope hostEnvelope = new() { Payload = dto };
            Assert.NotSame(SpiderJsonDefaults.Options, SpiderJsonDefaults.ForValue(hostEnvelope));
            Assert.Contains("sku-42", Encoding.UTF8.GetString(SpiderJsonDefaults.SerializeToUtf8Bytes(hostEnvelope)), StringComparison.Ordinal);

            // U1-06R: User-defined sealed generic class with non-polymorphic type arg T=string MUST still inspect `object? Payload`!
            HostGenericEnvelope<string> genericEnvelope = new() { Key = "k1", Payload = dto };
            Assert.NotSame(SpiderJsonDefaults.Options, SpiderJsonDefaults.ForValue(genericEnvelope));
            Assert.Contains("sku-42", Encoding.UTF8.GetString(SpiderJsonDefaults.SerializeToUtf8Bytes(genericEnvelope)), StringComparison.Ordinal);
        }

        alc.Unload();
        return alcWeakRef;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference ExerciseCrossAlcPolymorphicAndUnloadA(byte[] pluginADllBytes, object dtoB)
    {
        CollectiblePluginAlc alcA = new();
        WeakReference alcAWeakRef = new(alcA, trackResurrection: true);

        using (MemoryStream peA = new(pluginADllBytes, writable: false))
        {
            Assembly asmA = alcA.LoadFromStream(peA);
            Type dtoAType = asmA.GetType("DynamicPluginA.PluginDto", throwOnError: true)!;
            object dtoA = Activator.CreateInstance(dtoAType, "sibling-A", 11)!;

            // Direct ALC A serialization
            byte[] directA = SpiderJsonDefaults.SerializeToUtf8Bytes<object>(dtoA);
            Assert.Contains("sibling-A", Encoding.UTF8.GetString(directA), StringComparison.Ordinal);

            // Cross-ALC polymorphic Dictionary<string, object> holding BOTH ALC A and ALC B objects!
            // Hits multipleAlcs=true ephemeral options path AND registers eviction hooks on both ALCs.
            Dictionary<string, object> crossDict = new() { ["a"] = dtoA, ["b"] = dtoB };
            JsonSerializerOptions crossOpts = SpiderJsonDefaults.ForValue(crossDict);
            Assert.NotSame(SpiderJsonDefaults.Options, crossOpts);
            byte[] crossDictBytes = SpiderJsonDefaults.SerializeToUtf8Bytes(crossDict);
            Assert.Contains("sibling-A", Encoding.UTF8.GetString(crossDictBytes), StringComparison.Ordinal);
            Assert.Contains("sibling-B", Encoding.UTF8.GetString(crossDictBytes), StringComparison.Ordinal);
        }

        alcA.Unload();
        return alcAWeakRef;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (WeakReference AlcA, WeakReference AlcB) ExerciseCrossAlcGenericClosureAndUnloadBoth(
        byte[] pluginADllBytes,
        byte[] pluginBDllBytes)
    {
        CollectiblePluginAlc alcA = new();
        CollectiblePluginAlc alcB = new();
        WeakReference alcARef = new(alcA, trackResurrection: true);
        WeakReference alcBRef = new(alcB, trackResurrection: true);

        using (MemoryStream peA = new(pluginADllBytes, writable: false))
        using (MemoryStream peB = new(pluginBDllBytes, writable: false))
        {
            Assembly asmA = alcA.LoadFromStream(peA);
            Assembly asmB = alcB.LoadFromStream(peB);
            Type dtoAType = asmA.GetType("DynamicPluginA.PluginDto", throwOnError: true)!;
            Type dtoBType = asmB.GetType("DynamicPluginB.PluginDto", throwOnError: true)!;
            object dtoA = Activator.CreateInstance(dtoAType, "tuple-A", 1)!;
            object dtoB = Activator.CreateInstance(dtoBType, "tuple-B", 2)!;

            // Cross-ALC closed generic Tuple<DtoA, DtoB>: MUST NOT pin host Options and MUST register eviction on BOTH ALC A and ALC B!
            Type crossTupleType = typeof(Tuple<,>).MakeGenericType(dtoAType, dtoBType);
            object crossTuple = Activator.CreateInstance(crossTupleType, dtoA, dtoB)!;
            JsonSerializerOptions crossOptions = SpiderJsonDefaults.ForType(crossTupleType);
            Assert.NotSame(SpiderJsonDefaults.Options, crossOptions);
            byte[] crossTupleBytes = JsonSerializer.SerializeToUtf8Bytes(crossTuple, crossTupleType, crossOptions);
            Assert.Contains("tuple-A", Encoding.UTF8.GetString(crossTupleBytes), StringComparison.Ordinal);
            Assert.Contains("tuple-B", Encoding.UTF8.GetString(crossTupleBytes), StringComparison.Ordinal);
        }

        alcA.Unload();
        alcB.Unload();
        return (alcARef, alcBRef);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference ExerciseJsonContentParserAndUnload(byte[] pluginDllBytes, JsonContentParser hostParser)
    {
        CollectiblePluginAlc alc = new();
        WeakReference alcWeakRef = new(alc, trackResurrection: true);

        using (MemoryStream peStream = new(pluginDllBytes, writable: false))
        {
            Assembly pluginAsm = alc.LoadFromStream(peStream);
            Type dtoType = pluginAsm.GetType("DynamicPluginA.PluginDto", throwOnError: true)!;

            MethodInfo parseMethod = typeof(CollectibleAlcUnloadContractTests)
                .GetMethod(nameof(ParseDynamicJsonDto), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(dtoType);
            bool parsedOk = (bool)parseMethod.Invoke(null, [hostParser])!;
            Assert.True(parsedOk);
        }

        alc.Unload();
        return alcWeakRef;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool ParseDynamicJsonDto<TDto>(JsonContentParser parser)
    {
        TDto? single = parser.ParseSpan<TDto>("{\"name\":\"parsed-dto\",\"count\":5}"u8);
        List<TDto>? list = parser.ParseSpan<List<TDto>>("[{\"name\":\"parsed-list\",\"count\":6}]"u8);
        return single is not null && list is { Count: 1 };
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference ExercisePersistenceValidatorAndUnload(byte[] pluginDllBytes)
    {
        CollectiblePluginAlc alc = new();
        WeakReference alcWeakRef = new(alc, trackResurrection: true);

        using (MemoryStream peStream = new(pluginDllBytes, writable: false))
        {
            Assembly pluginAsm = alc.LoadFromStream(peStream);
            Type dtoType = pluginAsm.GetType("DynamicPluginA.PluginDto", throwOnError: true)!;
            Type boxType = pluginAsm.GetType("DynamicPluginA.DynamicPluginBox", throwOnError: true)!;

            object dto = Activator.CreateInstance(dtoType, "sku-42", 7)!;
            Type listType = typeof(List<>).MakeGenericType(dtoType);
            IList listInstance = (IList)Activator.CreateInstance(listType)!;
            listInstance.Add(dto);

            Array arrayInstance = Array.CreateInstance(dtoType, 1);
            arrayInstance.SetValue(dto, 0);

            Assert.True(PersistenceContractValidator.ValidateType(dtoType).IsValid);
            Assert.True(PersistenceContractValidator.ValidateObject(dto).IsValid);
            Assert.True(PersistenceContractValidator.ValidateObject(listInstance).IsValid);
            Assert.True(PersistenceContractValidator.ValidateObject(arrayInstance).IsValid);

            object box = Activator.CreateInstance(boxType)!;
            boxType.GetProperty("Payload")!.SetValue(box, dto);
            Assert.True(PersistenceContractValidator.ValidateObject(box).IsValid);
        }

        alc.Unload();
        return alcWeakRef;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference ExerciseCsvParserAndUnload(byte[] pluginDllBytes)
    {
        CollectiblePluginAlc alc = new();
        WeakReference alcWeakRef = new(alc, trackResurrection: true);

        using (MemoryStream peStream = new(pluginDllBytes, writable: false))
        {
            Assembly pluginAsm = alc.LoadFromStream(peStream);
            Type csvRowType = pluginAsm.GetType("DynamicPluginA.PluginCsvRow", throwOnError: true)!;

            MethodInfo parseCsvMethod = typeof(CollectibleAlcUnloadContractTests)
                .GetMethod(nameof(ParseDynamicCsvRecords), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(csvRowType);
            int rowCount = (int)parseCsvMethod.Invoke(null, null)!;
            Assert.Equal(1, rowCount);
        }

        alc.Unload();
        return alcWeakRef;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int ParseDynamicCsvRecords<TRow>()
        where TRow : class, new()
    {
        CsvContentParser parser = new();
        using MemoryStream ms = new(Encoding.UTF8.GetBytes("Sku,Count\nsku-csv,3\n"));
        int count = 0;
        IAsyncEnumerator<TRow> e = parser.ParseRecordsAsync<TRow>(ms).GetAsyncEnumerator();
        try
        {
            while (e.MoveNextAsync().AsTask().GetAwaiter().GetResult())
            {
                count++;
            }
        }
        finally
        {
            e.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }

        return count;
    }

    private static byte[] CompileDynamicPluginAssembly(string rootNamespace)
    {
        string source = $$"""
            namespace {{rootNamespace}};

            public sealed record PluginDto(string Name, int Count);

            public sealed class DynamicPluginBox
            {
                public object? Payload { get; set; }
            }

            public sealed class PluginCsvRow
            {
                public string Sku { get; set; } = string.Empty;
                public int Count { get; set; }
            }
            """;

        SyntaxTree tree = CSharpSyntaxTree.ParseText(source);
        List<MetadataReference> refs = [];
        if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
        {
            foreach (string path in tpa.Split(Path.PathSeparator))
            {
                if (!string.IsNullOrWhiteSpace(path) &&
                    !Path.GetFileName(path).StartsWith("Maguire.", StringComparison.OrdinalIgnoreCase))
                {
                    refs.Add(MetadataReference.CreateFromFile(path));
                }
            }
        }

        CSharpCompilation compilation = CSharpCompilation.Create(
            assemblyName: $"{rootNamespace}_{Guid.NewGuid():N}",
            syntaxTrees: [tree],
            references: refs,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        using MemoryStream peStream = new();
        var emitResult = compilation.Emit(peStream);
        Assert.True(emitResult.Success, string.Join(Environment.NewLine, emitResult.Diagnostics));
        return peStream.ToArray();
    }
}
