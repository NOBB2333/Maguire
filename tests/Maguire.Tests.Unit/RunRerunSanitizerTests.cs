using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Hosting.Api;
using Xunit;

namespace Maguire.Tests.Unit;

/// <summary>
/// Unit tests for <see cref="RunRerunSanitizer"/> covering recursive JSON secret scrubbing,
/// declarative request scrubbing, vault reference preservation, and fail-closed opaque payloads.
/// </summary>
public sealed class RunRerunSanitizerTests
{
    private static readonly SpiderVersionId SampleVersion = new("maguire.test", "1.0.0", "sha256:abc");

    private static TaskSpec BuildSpec(
        string jsonPayload,
        StoredObjectRef? largeInputRef = null,
        RequestSpec? declarativeRequest = null,
        DedupPolicy? dedupPolicy = null,
        DateTimeOffset? deadlineUtc = null)
    {
        TaskKind kind = declarativeRequest is null ? TaskKind.Operation : TaskKind.Handler;
        return new TaskSpec(
            kind,
            new SpiderId("sample-spider"),
            SampleVersion,
            "sample.op",
            "v1",
            Encoding.UTF8.GetBytes(jsonPayload),
            largeInputRef,
            declarativeRequest,
            businessKey: "bk-1",
            tenantId: new TenantId("default"),
            solutionId: new SolutionId("default"),
            sourceId: "src-1",
            authorizationScope: "tenant:default",
            sessionAffinityKey: "sess-a",
            priority: 2,
            dueAtUtc: DateTimeOffset.UtcNow.AddMinutes(-10),
            deadlineUtc: deadlineUtc ?? DateTimeOffset.UtcNow.AddMinutes(-5),
            dedupPolicy: dedupPolicy ?? new DedupPolicy(DedupScopeKind.Spider, Enabled: true),
            retryPolicy: RetryPolicy.Default,
            parentTaskId: new GlobalTaskId(99));
    }

    [Fact]
    public void ScrubSecrets_RemovesSensitiveNestedFields_AndPreservesBenignAndVaultRefs()
    {
        const string payload = """
            {
              "schoolId": 1001,
              "apiBaseUrl": "https://example.com/api",
              "apiKey": "plain-secret",
              "secretRef": "vault://prod/api-key",
              "token_ref": "vault://prod/token",
              "auth": {
                "authorization": "Bearer abc",
                "password": "pw",
                "region": "cn-east"
              },
              "items": [
                { "name": "ok", "access_token": "tok-1", "cookie": "sid=1" }
              ]
            }
            """;

        TaskSpec source = BuildSpec(payload);
        bool ok = RunRerunSanitizer.TryCloneTaskSpec(
            source,
            SampleVersion,
            scrubSecrets: true,
            out TaskSpec? cloned,
            out int scrubbedCount,
            out string? error);

        Assert.True(ok, error);
        Assert.NotNull(cloned);
        Assert.Equal(5, scrubbedCount);
        Assert.Null(cloned!.ParentTaskId);
        Assert.Null(cloned.DueAtUtc);
        Assert.Null(cloned.DeadlineUtc);
        Assert.Equal(DedupScopeKind.Run, cloned.DedupPolicy.ScopeKind);

        using JsonDocument doc = JsonDocument.Parse(cloned.InputUtf8Json);
        JsonElement root = doc.RootElement;
        Assert.Equal(1001, root.GetProperty("schoolId").GetInt32());
        Assert.Equal("https://example.com/api", root.GetProperty("apiBaseUrl").GetString());
        Assert.Equal("vault://prod/api-key", root.GetProperty("secretRef").GetString());
        Assert.Equal("vault://prod/token", root.GetProperty("token_ref").GetString());
        Assert.False(root.TryGetProperty("apiKey", out _));
        Assert.False(root.GetProperty("auth").TryGetProperty("authorization", out _));
        Assert.False(root.GetProperty("auth").TryGetProperty("password", out _));
        Assert.Equal("cn-east", root.GetProperty("auth").GetProperty("region").GetString());
        JsonElement firstItem = root.GetProperty("items")[0];
        Assert.Equal("ok", firstItem.GetProperty("name").GetString());
        Assert.False(firstItem.TryGetProperty("access_token", out _));
        Assert.False(firstItem.TryGetProperty("cookie", out _));
    }

    [Fact]
    public void ScrubSecrets_StripsHeadersUriCredentialsQueryParams_AndFormFields()
    {
        RequestSpec req = new(
            "POST",
            new Uri("https://example.com/search?q=tsinghua&token=xyz&api_key=123"),
            new RequestTarget("src-1", new Uri("https://example.com"), "tenant:default"),
            headers: new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
            {
                ["Authorization"] = ["Bearer secret"],
                ["Cookie"] = ["a=b"],
                ["Accept"] = ["application/json"],
            },
            body: RequestBodySpec.FromForm([
                new KeyValuePair<string, string>("city", "beijing"),
                new KeyValuePair<string, string>("password", "hunter2"),
            ]));

        TaskSpec source = BuildSpec("""{"city":"beijing"}""", declarativeRequest: req);
        bool ok = RunRerunSanitizer.TryCloneTaskSpec(
            source,
            SampleVersion,
            scrubSecrets: true,
            out TaskSpec? cloned,
            out int scrubbedCount,
            out string? error);

        Assert.True(ok, error);
        Assert.NotNull(cloned?.DeclarativeRequest);
        // 2 headers + 2 query params + 1 form field = 5 (UserInfo is already rejected by RequestSpec constructor)
        Assert.Equal(5, scrubbedCount);

        RequestSpec cleanReq = cloned!.DeclarativeRequest!;
        Assert.Empty(cleanReq.RequestUri.UserInfo);
        Assert.Equal("https://example.com/search?q=tsinghua", cleanReq.RequestUri.ToString());
        Assert.False(cleanReq.Headers.ContainsKey("Authorization"));
        Assert.False(cleanReq.Headers.ContainsKey("Cookie"));
        Assert.True(cleanReq.Headers.ContainsKey("Accept"));
        Assert.Single(cleanReq.Body.FormFields!);
        Assert.Equal("city", cleanReq.Body.FormFields![0].Key);
    }

    [Fact]
    public void ScrubSecrets_FailsClosed_OnOpaqueLargeInputRefOrByteBody()
    {
        StoredObjectRef blobRef = new("local", "bucket", "key", digest: null, lengthBytes: 128);
        TaskSpec largeTask = BuildSpec("{}", largeInputRef: blobRef);

        bool largeOk = RunRerunSanitizer.TryCloneTaskSpec(
            largeTask,
            SampleVersion,
            scrubSecrets: true,
            out _,
            out _,
            out string? largeError);

        Assert.False(largeOk);
        Assert.Contains("largeInputRef", largeError, StringComparison.OrdinalIgnoreCase);

        RequestSpec byteReq = new(
            "POST",
            new Uri("https://example.com/upload"),
            new RequestTarget("src-1", new Uri("https://example.com"), "tenant:default"),
            body: RequestBodySpec.FromBytes(new byte[] { 1, 2, 3 }));
        TaskSpec byteTask = BuildSpec("{}", declarativeRequest: byteReq);

        bool byteOk = RunRerunSanitizer.TryCloneTaskSpec(
            byteTask,
            SampleVersion,
            scrubSecrets: true,
            out _,
            out _,
            out string? byteError);

        Assert.False(byteOk);
        Assert.Contains("Bytes", byteError, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void RawRerun_PreservesPayload_AndStillResetsStaleTimestampsAndNarrowsDedup()
    {
        const string payload = """{"apiKey":"keep-me","schoolId":7}""";
        TaskSpec source = BuildSpec(payload, dedupPolicy: new DedupPolicy(DedupScopeKind.CrossRun, Enabled: true, CustomScopeId: "global-scope"));

        bool ok = RunRerunSanitizer.TryCloneTaskSpec(
            source,
            SampleVersion,
            scrubSecrets: false,
            out TaskSpec? cloned,
            out int scrubbedCount,
            out string? error);

        Assert.True(ok, error);
        Assert.Equal(0, scrubbedCount);
        Assert.Null(cloned!.ParentTaskId);
        Assert.Null(cloned.DueAtUtc);
        Assert.Null(cloned.DeadlineUtc);
        Assert.Equal(DedupScopeKind.Run, cloned.DedupPolicy.ScopeKind);
        using JsonDocument doc = JsonDocument.Parse(cloned.InputUtf8Json);
        Assert.Equal("keep-me", doc.RootElement.GetProperty("apiKey").GetString());
    }
}
