using Maguire.Abstractions;
using Maguire.Hosting;
using Xunit;

namespace Maguire.Tests.Fault;

public sealed class FaultHarnessBaselineTests
{
    [Fact]
    public void Fault_Test_Harness_Loads_Core_Assemblies()
    {
        Assert.Equal("Maguire.Hosting", MaguireHostingModule.ModuleName);
        Assert.Equal("net11.0", MaguireFrameworkVersion.TargetFramework);
    }
}
