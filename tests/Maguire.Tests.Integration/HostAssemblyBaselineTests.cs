using Maguire.Abstractions;
using Maguire.Hosting;
using Xunit;

namespace Maguire.Tests.Integration;

public sealed class HostAssemblyBaselineTests
{
    [Fact]
    public void Hosting_And_Abstractions_Baseline_Loads()
    {
        Assert.Equal("Maguire.Hosting", MaguireHostingModule.ModuleName);
        Assert.Equal("Maguire.Framework", MaguireFrameworkVersion.ProductName);
    }
}
