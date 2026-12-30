using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Runtime.Observability;
using Xunit;

namespace Maguire.Tests.Unit;

public sealed class SchemaV13DatasetAndTraceUnitTests
{
    [Theory]
    [InlineData("Maguire.Spiders.Gaokao.GaokaoSchoolDetailDto", "gaokao_school_detail")]
    [InlineData("Maguire.Spiders.Gaokao.GaokaoSchoolSummaryDto", "gaokao_school_summary")]
    [InlineData("Custom.Namespace.OrderItemDTO@v2", "order_item")]
    [InlineData("SimpleName", "simple_name")]
    public void DatasetNaming_ToSafeTableSlug_StripsDtoAndSnakeCases(string schemaId, string expected)
    {
        Assert.Equal(expected, DatasetNaming.ToSafeTableSlug(schemaId));
    }

    [Fact]
    public void DatasetNaming_ToSafeTableSlug_TruncatesTo58AndResolvesCollisionWithHash()
    {
        string veryLong = "Maguire.Spiders.VeryLongNamespace." + new string('A', 40) + "SuperLongEntityNameRecordDto";
        string slug = DatasetNaming.ToSafeTableSlug(veryLong);
        Assert.True(slug.Length <= DatasetNaming.MaxSlugLength);
        Assert.Matches("^[a-z0-9_]+$", slug);

        string resolved = DatasetNaming.ToCollisionResolvedSlug(slug, veryLong + ".Variant2");
        Assert.True(resolved.Length <= DatasetNaming.MaxSlugLength);
        Assert.NotEqual(slug, resolved);
    }

    [Theory]
    [InlineData("school_id", "school_id")]
    [InlineData("name", "name")]
    [InlineData("provinceName", "province_name")]
    [InlineData("cityName", "city_name")]
    [InlineData("dualClassName", "dual_class_name")]
    [InlineData("ruankeRank", "ruanke_rank")]
    [InlineData("select", "f_select")]
    [InlineData("order", "f_order")]
    [InlineData("result_id", "f_result_id")]
    [InlineData("raw_payload", "f_raw_payload")]
    [InlineData("123field", "f_123field")]
    public void DatasetNaming_ToSafeColumnName_SanitizesKeywordsAndProvenanceCollisions(string input, string expected)
    {
        string actual = DatasetNaming.ToSafeColumnName(input);
        Assert.Equal(expected, actual);
        Assert.True(DatasetNaming.IsSafeIdentifier(actual));
    }

    [Theory]
    [InlineData("=SUM(A1:A2)", "'=SUM(A1:A2)")]
    [InlineData("+cmd|' /C calc'!A0", "'+cmd|' /C calc'!A0")]
    [InlineData("-100", "'-100")]
    [InlineData("@mention", "'@mention")]
    [InlineData("Tsinghua, University", "\"Tsinghua, University\"")]
    [InlineData("Quote \"here\"", "\"Quote \"\"here\"\"\"")]
    [InlineData("Peking University", "Peking University")]
    public void DatasetNaming_CsvEscape_PreventsFormulaInjectionAndQuotesRfc4180(string input, string expected)
    {
        Assert.Equal(expected, DatasetNaming.CsvEscape(input));
    }

    [Fact]
    public void HttpTraceOptions_DefaultsMatchSchemaV13Contract()
    {
        HttpTraceOptions opts = new();
        Assert.Equal(HttpTraceCaptureLevel.Full, opts.CaptureLevel);
        Assert.Equal(2 * 1024 * 1024, opts.MaxCapturedBodyBytes);
        Assert.Equal(180, opts.RetentionDays);
        Assert.False(opts.AutoPurgeEnabled);
    }

    [Fact]
    public void HttpExchangeSanitizer_RedactsSensitiveHeadersIncludingUserSign()
    {
        Dictionary<string, IReadOnlyList<string>> headers = new(StringComparer.OrdinalIgnoreCase)
        {
            ["Authorization"] = ["Bearer super-secret-jwt"],
            ["Cookie"] = ["sid=abc123; csrf=xyz"],
            ["Set-Cookie"] = ["sid=newval; HttpOnly"],
            ["X-Api-Key"] = ["sk-123456"],
            ["X-Maguire-Api-Key"] = ["mk-999999"],
            ["User-Sign"] = ["sig-deadbeef"],
            ["Accept"] = ["application/json"],
        };

        string json = HttpExchangeSanitizer.RedactHeadersToJson(headers);
        using JsonDocument doc = JsonDocument.Parse(json);
        JsonElement root = doc.RootElement;

        Assert.Equal("[REDACTED]", root.GetProperty("Authorization")[0].GetString());
        Assert.Equal("[REDACTED]", root.GetProperty("Cookie")[0].GetString());
        Assert.Equal("[REDACTED]", root.GetProperty("Set-Cookie")[0].GetString());
        Assert.Equal("[REDACTED]", root.GetProperty("X-Api-Key")[0].GetString());
        Assert.Equal("[REDACTED]", root.GetProperty("X-Maguire-Api-Key")[0].GetString());
        Assert.Equal("[REDACTED]", root.GetProperty("User-Sign")[0].GetString());
        Assert.Equal("application/json", root.GetProperty("Accept")[0].GetString());
    }

    [Fact]
    public void HttpExchangeSanitizer_CapturesBoundedTextAndLabelsBinary()
    {
        byte[] text = Encoding.UTF8.GetBytes("{\"hello\":\"world\"}");
        (string? body, bool truncated) = HttpExchangeSanitizer.CaptureResponseBody(text, text.Length, "application/json", 10, includeBody: true);
        Assert.True(truncated);
        Assert.Equal("{\"hello\":\"", body);

        byte[] png = [0x89, 0x50, 0x4E, 0x47, 0x00, 0x0A, 0x1A, 0x0A];
        (string? binBody, bool binTrunc) = HttpExchangeSanitizer.CaptureResponseBody(png, png.Length, "image/png", 1024, includeBody: true);
        Assert.False(binTrunc);
        Assert.Equal("[binary image/png 8 bytes]", binBody);

        (string? metaBody, bool metaTrunc) = HttpExchangeSanitizer.CaptureResponseBody(text, text.Length, "application/json", 1024, includeBody: false);
        Assert.Null(metaBody);
        Assert.False(metaTrunc);
    }

    [Fact]
    public void HttpExchangeSanitizer_CaptureLevelFilteringMatchesContract()
    {
        Assert.False(HttpExchangeSanitizer.ShouldPersist(HttpTraceCaptureLevel.Off, 200, null));
        Assert.False(HttpExchangeSanitizer.ShouldPersist(HttpTraceCaptureLevel.ErrorsOnly, 200, null));
        Assert.True(HttpExchangeSanitizer.ShouldPersist(HttpTraceCaptureLevel.ErrorsOnly, 500, null));
        Assert.True(HttpExchangeSanitizer.ShouldPersist(HttpTraceCaptureLevel.ErrorsOnly, null, "TimeoutException"));
        Assert.True(HttpExchangeSanitizer.ShouldPersist(HttpTraceCaptureLevel.MetadataOnly, 200, null));
        Assert.False(HttpExchangeSanitizer.ShouldCaptureBodies(HttpTraceCaptureLevel.MetadataOnly));
        Assert.True(HttpExchangeSanitizer.ShouldPersist(HttpTraceCaptureLevel.Full, 200, null));
        Assert.True(HttpExchangeSanitizer.ShouldCaptureBodies(HttpTraceCaptureLevel.Full));
    }
}
