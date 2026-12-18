using Maguire.Abstractions;
using Maguire.Sdk;
using Xunit;

namespace Maguire.Tests.Contract;

public sealed class FrameworkContractBaselineTests
{
    [Fact]
    public void Framework_Metadata_And_Generator_Integration_Are_Deterministic()
    {
        Assert.Equal("Maguire.Framework", MaguireFrameworkVersion.ProductName);
        Assert.Equal("net11.0", MaguireFrameworkVersion.TargetFramework);
        Assert.Equal("15.0", MaguireFrameworkVersion.LanguageVersion);
        Assert.Equal("Maguire.Framework", MaguireSdkInfo.FrameworkProduct);
        Assert.Equal("Maguire.Generators.MaguireRegistrationGenerator", MaguireSdkInfo.GeneratorName);
    }
}
