using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Api;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Sdk;
using Xunit;

namespace Maguire.Tests.Unit;

public sealed class SpiderDisplayNameTests
{
    [Fact]
    public void SpiderAttribute_Supports_Optional_DisplayName()
    {
        SpiderAttribute bare = new("demo");
        Assert.Equal("demo", bare.Id);
        Assert.Null(bare.DisplayName);

        SpiderAttribute labeled = new("gaokao-schools") { DisplayName = "高考院校库" };
        Assert.Equal("gaokao-schools", labeled.Id);
        Assert.Equal("高考院校库", labeled.DisplayName);
    }

    [Fact]
    public void SpiderPackageManifest_Parses_Optional_Spider_DisplayName_And_ToSpiderDto_Exposes_Map()
    {
        string manifestJson = """
            {
              "manifestVersion": 1,
              "packageId": "demo.bundle",
              "version": "1.0.0",
              "sdkVersion": "1.2.0",
              "entryAssembly": "Demo.dll",
              "entryType": "Demo.Reg",
              "spiders": [
                { "id": "schools", "displayName": "高考院校库", "operations": ["sync"] },
                { "id": "majors", "operations": ["sync"] }
              ]
            }
            """;

        SpiderPackageManifest parsed = SpiderPackageManifest.ParseAndValidate(Encoding.UTF8.GetBytes(manifestJson));
        Assert.Equal("高考院校库", parsed.Spiders[0].DisplayName);
        Assert.Null(parsed.Spiders[1].DisplayName);

        PluginVersionRecord record = new(
            new SpiderVersionId("demo.bundle", "1.0.0", "sha256:disp"),
            "1.2.0",
            "Demo.dll",
            "Demo.Reg",
            manifestJson,
            "/tmp/demo",
            [new SpiderId("schools"), new SpiderId("majors")],
            PluginLifecycleState.Active,
            IsDefaultActive: true,
            IsDevSession: false,
            DevSessionId: null,
            ExpiresAtUtc: null,
            FailureReason: null,
            Revision: 1,
            UpdatedAtUtc: DateTimeOffset.UtcNow);

        SpiderVersionDto dto = MaguireOpenControlExtensions.ToSpiderDto(record);
        Assert.NotNull(dto.SpiderDisplayNames);
        Assert.Equal("高考院校库", dto.SpiderDisplayNames!["schools"]);
        Assert.False(dto.SpiderDisplayNames.ContainsKey("majors"));
    }
}
