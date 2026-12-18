using Maguire.Transport.Http;
using Xunit;

namespace Maguire.Tests.Unit.Transport;

public sealed class EndpointSecurityTests
{
    [Theory]
    [InlineData("http://127.0.0.1:5000/api")]
    [InlineData("http://localhost:8080/api")]
    [InlineData("http://[::1]:5000/api")]
    [InlineData("http://[fc00::1]:80/internal")]
    [InlineData("http://[fd12:3456:789a::1]:443/internal")]
    [InlineData("http://10.0.0.1/internal")]
    [InlineData("http://172.16.5.4/internal")]
    [InlineData("http://192.168.1.1/router")]
    [InlineData("http://169.254.169.254/latest/meta-data/")]
    [InlineData("http://0.0.0.0:80/")]
    [InlineData("file:///etc/passwd")]
    [InlineData("ftp://example.com/archive.tar")]
    public async Task Validator_Rejects_Ssrf_Loopback_Private_Ula_Metadata_And_Forbidden_Schemes_By_Default(string rawUri)
    {
        EndpointSecurityValidator validator = new(new EndpointSecurityPolicy { ResolveDns = false });
        EndpointValidationResult result = await validator.ValidateAsync(new Uri(rawUri, UriKind.Absolute), TestContext.Current.CancellationToken);

        Assert.False(result.IsAllowed);
        Assert.False(string.IsNullOrWhiteSpace(result.RejectionReason));
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
            await validator.ValidateOrThrowAsync(new Uri(rawUri, UriKind.Absolute), TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Validator_Enforces_AllowedPorts_And_Explicit_AllowedLoopbackAuthorities()
    {
        EndpointSecurityPolicy policy = new()
        {
            AllowedPorts = new HashSet<int>([443, 5055]),
            AllowedLoopbackAuthorities = new HashSet<string>(["127.0.0.1:5055"], StringComparer.OrdinalIgnoreCase),
            ResolveDns = false,
        };

        EndpointSecurityValidator validator = new(policy);
        CancellationToken ct = TestContext.Current.CancellationToken;

        // Explicitly allowlisted synthetic loopback authority passes
        Assert.True((await validator.ValidateAsync(new Uri("http://127.0.0.1:5055/api/session"), ct)).IsAllowed);

        // Non-allowlisted loopback port is still blocked
        Assert.False((await validator.ValidateAsync(new Uri("http://127.0.0.1:5056/api/session"), ct)).IsAllowed);

        // Unauthorized port on public IP is blocked
        Assert.False((await validator.ValidateAsync(new Uri("http://93.184.216.34:8080/"), ct)).IsAllowed);

        // Public IP on allowed port passes
        Assert.True((await validator.ValidateAsync(new Uri("https://93.184.216.34:443/"), ct)).IsAllowed);
    }
}
