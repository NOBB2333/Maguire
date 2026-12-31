using System.Text;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Packaging;
using Xunit;

namespace Maguire.Tests.Unit.Hosting;

public sealed class SpiderPackageDocsAndDatasetSchemaTests : IDisposable
{
    private readonly string _tempRoot;

    public SpiderPackageDocsAndDatasetSchemaTests()
    {
        _tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_pkg_meta_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempRoot);
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_tempRoot))
            {
                Directory.Delete(_tempRoot, recursive: true);
            }
        }
        catch
        {
        }
    }

    [Fact]
    public void Manifest_RoundTrips_DocumentationAndDatasetSchema_AndRemainsBackwardCompatible()
    {
        byte[] legacyJson = """
            {
              "manifestVersion": 1,
              "packageId": "demo.legacy",
              "version": "1.0.0",
              "sdkVersion": "1.0.0",
              "entryAssembly": "Demo.dll",
              "entryType": "Demo.Registration",
              "spiders": [{ "id": "demo-spider", "operations": ["crawl"] }]
            }
            """u8.ToArray();

        SpiderPackageManifest legacy = SpiderPackageManifest.ParseAndValidate(legacyJson);
        Assert.Null(legacy.Documentation);
        Assert.Null(legacy.DatasetSchema);

        SpiderPackageManifest modern = legacy with
        {
            PackageId = "demo.modern",
            Documentation = new SpiderDocumentationManifest("docs", "docs/README.md"),
            DatasetSchema = "schemas/datasets.json",
        };

        SpiderPackageManifest roundTripped = SpiderPackageManifest.ParseAndValidate(Encoding.UTF8.GetBytes(modern.ToJson()));
        Assert.NotNull(roundTripped.Documentation);
        Assert.Equal("docs", roundTripped.Documentation.Root);
        Assert.Equal("docs/README.md", roundTripped.Documentation.Entry);
        Assert.Equal("schemas/datasets.json", roundTripped.DatasetSchema);
    }

    [Fact]
    public void ValidateDeclaredMetadata_ValidatesDatasetSchemaAndDocumentationEntry()
    {
        string pkgDir = CreatePackageDir("validate-pkg");
        WriteFile(pkgDir, "schemas/datasets.json", """{"datasets":{"demo":{"displayName":"示例"}}}""");
        WriteFile(pkgDir, "docs/README.md", "# Demo Guide");

        SpiderPackageManifest valid = CreateManifest("demo.pkg", "1.0.0") with
        {
            Documentation = new SpiderDocumentationManifest("docs", "docs/README.md"),
            DatasetSchema = "schemas/datasets.json",
        };
        SpiderPackageMetadataProvider.ValidateDeclaredMetadata(pkgDir, valid);

        SpiderPackageManifest badJsonManifest = valid with { DatasetSchema = "schemas/bad.json" };
        WriteFile(pkgDir, "schemas/bad.json", "{ not valid json");
        Assert.Throws<SpiderPackageValidationException>(() => SpiderPackageMetadataProvider.ValidateDeclaredMetadata(pkgDir, badJsonManifest));

        SpiderPackageManifest missingSchema = valid with { DatasetSchema = "schemas/missing.json" };
        Assert.Throws<SpiderPackageValidationException>(() => SpiderPackageMetadataProvider.ValidateDeclaredMetadata(pkgDir, missingSchema));

        SpiderPackageManifest outsideRootEntry = valid with
        {
            Documentation = new SpiderDocumentationManifest("docs", "schemas/datasets.json"),
        };
        Assert.Throws<SpiderPackageValidationException>(() => SpiderPackageMetadataProvider.ValidateDeclaredMetadata(pkgDir, outsideRootEntry));

        SpiderPackageManifest traversalEntry = valid with
        {
            Documentation = new SpiderDocumentationManifest("docs", "../outside.md"),
        };
        Assert.Throws<SpiderPackageValidationException>(() => SpiderPackageMetadataProvider.ValidateDeclaredMetadata(pkgDir, traversalEntry));

        SpiderPackageManifest missingEntry = valid with
        {
            Documentation = new SpiderDocumentationManifest("docs", "docs/missing.md"),
        };
        Assert.Throws<SpiderPackageValidationException>(() => SpiderPackageMetadataProvider.ValidateDeclaredMetadata(pkgDir, missingEntry));
    }

    [Fact]
    public void DocumentationIndex_FiltersAllowedExtensionsAndExtractsMarkdownHeadings()
    {
        string pkgDir = CreatePackageDir("docs-index");
        WriteFile(pkgDir, "docs/README.md", "\n# 高考院校采集说明\n\n正文内容");
        WriteFile(pkgDir, "docs/guide/no-heading.markdown", "Just plain text without H1\n## Level 2 only");
        WriteFile(pkgDir, "docs/notes.txt", "# Not parsed for txt");
        WriteBytes(pkgDir, "docs/images/arch.png", [0x89, 0x50, 0x4E, 0x47]);
        WriteBytes(pkgDir, "docs/images/photo.jpg", [0xFF, 0xD8, 0xFF]);
        WriteBytes(pkgDir, "docs/images/pic.jpeg", [0xFF, 0xD8, 0xFF]);
        WriteBytes(pkgDir, "docs/images/banner.webp", [0x52, 0x49, 0x46, 0x46]);
        WriteBytes(pkgDir, "docs/images/anim.gif", [0x47, 0x49, 0x46, 0x38]);

        // Explicitly disallowed files
        WriteFile(pkgDir, "docs/xss.svg", "<svg onload='alert(1)'/>");
        WriteFile(pkgDir, "docs/index.html", "<html><script>alert(1)</script></html>");
        WriteFile(pkgDir, "docs/app.js", "console.log('x');");
        WriteBytes(pkgDir, "docs/payload.dll", [0x4D, 0x5A]);
        WriteFile(pkgDir, "docs/meta.json", "{}");
        WriteFile(pkgDir, "spider.json", CreateManifest("gaokao.pkg", "1.2.0").ToJson());

        SpiderPackageDocsResponse docs = SpiderPackageMetadataProvider.GetDocumentationIndex(pkgDir, "gaokao.pkg", "1.2.0");

        Assert.True(docs.HasDocumentation);
        Assert.Equal("docs", docs.Root);
        Assert.Equal("docs/README.md", docs.Entry);
        Assert.Equal(8, docs.Files.Count);

        SpiderPackageDocFile readme = Assert.Single(docs.Files, f => f.Path == "docs/README.md");
        Assert.Equal("高考院校采集说明", readme.Title);
        Assert.Equal("markdown", readme.Kind);
        Assert.Equal("text/markdown; charset=utf-8", readme.ContentType);

        SpiderPackageDocFile noHeading = Assert.Single(docs.Files, f => f.Path == "docs/guide/no-heading.markdown");
        Assert.Equal("no-heading.markdown", noHeading.Title);
        Assert.Equal("markdown", noHeading.Kind);

        SpiderPackageDocFile txt = Assert.Single(docs.Files, f => f.Path == "docs/notes.txt");
        Assert.Equal("notes.txt", txt.Title);
        Assert.Equal("text/plain; charset=utf-8", txt.ContentType);

        SpiderPackageDocFile png = Assert.Single(docs.Files, f => f.Path == "docs/images/arch.png");
        Assert.Equal("image", png.Kind);
        Assert.Equal("image/png", png.ContentType);

        Assert.DoesNotContain(docs.Files, f => f.Path.EndsWith(".svg", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(docs.Files, f => f.Path.EndsWith(".html", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(docs.Files, f => f.Path.EndsWith(".js", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(docs.Files, f => f.Path.EndsWith(".dll", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(docs.Files, f => f.Path.EndsWith(".json", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public void DocumentationIndex_ReturnsFalseWhenNoDocsDirectory()
    {
        string pkgDir = CreatePackageDir("no-docs");
        SpiderPackageDocsResponse docs = SpiderPackageMetadataProvider.GetDocumentationIndex(pkgDir, "empty.pkg", "1.0.0");

        Assert.False(docs.HasDocumentation);
        Assert.Equal("docs", docs.Root);
        Assert.Null(docs.Entry);
        Assert.Empty(docs.Files);
    }

    [Theory]
    [InlineData("../spider.json")]
    [InlineData("docs/../spider.json")]
    [InlineData("/etc/passwd")]
    [InlineData("spider.json")]
    [InlineData("schemas/datasets.json")]
    [InlineData("docs/xss.svg")]
    [InlineData("docs/index.html")]
    [InlineData("docs/app.js")]
    [InlineData("docs/payload.dll")]
    public void TryResolveDocFile_RejectsTraversalOutsideRootAndDisallowedExtensions(string requestedPath)
    {
        string pkgDir = CreatePackageDir("resolve-reject");
        WriteFile(pkgDir, "spider.json", "{}");
        WriteFile(pkgDir, "schemas/datasets.json", "{}");
        WriteFile(pkgDir, "docs/xss.svg", "<svg/>");
        WriteFile(pkgDir, "docs/index.html", "<html/>");
        WriteFile(pkgDir, "docs/app.js", "alert(1)");
        WriteBytes(pkgDir, "docs/payload.dll", [0x4D, 0x5A]);

        bool ok = SpiderPackageMetadataProvider.TryResolveDocFile(
            pkgDir,
            requestedPath,
            manifest: null,
            out ResolvedSpiderDocFile? resolved,
            out SpiderDocResolveErrorKind errorKind,
            out _);

        Assert.False(ok);
        Assert.Null(resolved);
        Assert.Equal(SpiderDocResolveErrorKind.InvalidPath, errorKind);
    }

    [Fact]
    public void TryResolveDocFile_RejectsSymlinkEscapeAndAllowsValidFiles()
    {
        string pkgDir = CreatePackageDir("resolve-symlink");
        string outsideFile = Path.Combine(_tempRoot, "secret.md");
        File.WriteAllText(outsideFile, "# Secret");
        WriteFile(pkgDir, "docs/README.md", "# Allowed");

        bool okValid = SpiderPackageMetadataProvider.TryResolveDocFile(
            pkgDir,
            "docs/README.md",
            manifest: null,
            out ResolvedSpiderDocFile? resolved,
            out SpiderDocResolveErrorKind errorKind,
            out _);
        Assert.True(okValid);
        Assert.NotNull(resolved);
        Assert.Equal("text/markdown; charset=utf-8", resolved.ContentType);
        Assert.Equal(SpiderDocResolveErrorKind.None, errorKind);

        bool okMissing = SpiderPackageMetadataProvider.TryResolveDocFile(
            pkgDir,
            "docs/nonexistent.md",
            manifest: null,
            out _,
            out SpiderDocResolveErrorKind missingErr,
            out _);
        Assert.False(okMissing);
        Assert.Equal(SpiderDocResolveErrorKind.NotFound, missingErr);

        string linkPath = Path.Combine(pkgDir, "docs", "escape.md");
        try
        {
            File.CreateSymbolicLink(linkPath, outsideFile);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or PlatformNotSupportedException)
        {
            return;
        }

        bool okSymlink = SpiderPackageMetadataProvider.TryResolveDocFile(
            pkgDir,
            "docs/escape.md",
            manifest: null,
            out _,
            out SpiderDocResolveErrorKind symlinkErr,
            out _);
        Assert.False(okSymlink);
        Assert.Equal(SpiderDocResolveErrorKind.InvalidPath, symlinkErr);
    }

    [Fact]
    public void DatasetSchemaCatalog_EnrichesColumnsByPhysicalNameOrSourceName_AndFormatsValueMap()
    {
        string pkgDir = CreatePackageDir("dataset-schema");
        WriteFile(pkgDir, "schemas/datasets.json", """
            {
              "datasets": {
                "Maguire.Spiders.Gaokao.GaokaoSchoolDetailDto": {
                  "displayName": "高校详情表",
                  "description": "全国普通高等院校基础档案与标签",
                  "fields": {
                    "f985": {
                      "label": "是否985",
                      "description": "985工程院校标识",
                      "valueMap": { "1": "是", "2": "否" }
                    },
                    "schoolId": {
                      "label": "学校ID",
                      "description": "平台唯一学校编号"
                    }
                  }
                }
              }
            }
            """);

        DatasetSchemaCatalog? catalog = SpiderPackageMetadataProvider.LoadDatasetSchemaCatalog(
            pkgDir,
            "gaokao.pkg",
            "1.0.0",
            "sha256:abcdef0123456789");
        Assert.NotNull(catalog);

        DatasetRegistryEntry entry = new(
            TenantId: "tenant-a",
            SchemaId: "Maguire.Spiders.Gaokao.GaokaoSchoolDetailDto",
            TableName: "datasets.tbl_gaokao_school_detail",
            SpiderId: "gaokao-schools",
            DisplayName: "Gaokao School Detail",
            Columns:
            [
                new DatasetColumnInfo("f985", "F985", "TEXT"),
                new DatasetColumnInfo("school_id", "schoolId", "TEXT"),
                new DatasetColumnInfo("unmapped_col", "unmappedCol", "TEXT"),
            ],
            RowCount: 10,
            LatestRunId: 1,
            LatestCollectedAtUtc: DateTimeOffset.UtcNow,
            UpdatedAtUtc: DateTimeOffset.UtcNow,
            PackageId: "gaokao.pkg");

        DatasetRegistryEntry enriched = SpiderPackageMetadataProvider.EnrichDatasetEntry(entry, catalog);

        Assert.Equal("高校详情表", enriched.DisplayName);
        Assert.Equal("全国普通高等院校基础档案与标签", enriched.Description);

        DatasetColumnInfo f985 = enriched.Columns[0];
        Assert.Equal("是否985", f985.Label);
        Assert.Equal("985工程院校标识", f985.Description);
        Assert.NotNull(f985.ValueMap);
        Assert.Equal("是", f985.ValueMap["1"]);
        Assert.Equal("否", f985.ValueMap["2"]);
        Assert.Equal("1=是, 2=否", SpiderPackageMetadataProvider.FormatValueMap(f985.ValueMap));

        // Matched via SourceName case-insensitively even when physical column name is snake_case
        DatasetColumnInfo schoolId = enriched.Columns[1];
        Assert.Equal("学校ID", schoolId.Label);
        Assert.Equal("平台唯一学校编号", schoolId.Description);

        DatasetColumnInfo unmapped = enriched.Columns[2];
        Assert.Null(unmapped.Label);
        Assert.Null(unmapped.Description);
        Assert.Null(unmapped.ValueMap);
    }

    [Fact]
    public void ResolveStagedDirectory_MatchesInstallerConvention()
    {
        string packagesRoot = Path.Combine(_tempRoot, "pkgs");
        string resolved = SpiderPackageMetadataProvider.ResolveStagedDirectory(
            packagesRoot,
            "gaokao.pkg",
            "1.2.3",
            "sha256:0123456789abcdef9999");

        Assert.Equal(
            Path.Combine(Path.GetFullPath(packagesRoot), "gaokao.pkg", "1.2.3-0123456789ab"),
            resolved);
    }

    private string CreatePackageDir(string name)
    {
        string dir = Path.Combine(_tempRoot, name);
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static SpiderPackageManifest CreateManifest(string packageId, string version) => new()
    {
        PackageId = packageId,
        Version = version,
        SdkVersion = "1.0.0",
        EntryAssembly = "Demo.dll",
        EntryType = "Demo.Registration",
        Spiders = [new SpiderManifestEntry("demo-spider", ["crawl"])],
    };

    private static void WriteFile(string root, string rel, string content)
    {
        string full = Path.Combine(root, rel.Replace('/', Path.DirectorySeparatorChar));
        Directory.CreateDirectory(Path.GetDirectoryName(full)!);
        File.WriteAllText(full, content, Encoding.UTF8);
    }

    private static void WriteBytes(string root, string rel, byte[] content)
    {
        string full = Path.Combine(root, rel.Replace('/', Path.DirectorySeparatorChar));
        Directory.CreateDirectory(Path.GetDirectoryName(full)!);
        File.WriteAllBytes(full, content);
    }
}
