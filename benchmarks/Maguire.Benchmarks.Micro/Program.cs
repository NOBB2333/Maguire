using BenchmarkDotNet.Running;
using Maguire.Benchmarks.Micro;

int smokeIdx = Array.IndexOf(args, "--smoke-suite");
if (smokeIdx >= 0)
{
    string outputDir = smokeIdx + 1 < args.Length && !args[smokeIdx + 1].StartsWith("--", StringComparison.Ordinal)
        ? args[smokeIdx + 1]
        : Path.Combine("benchmarks", "results", "local-macos-arm64", "micro");
    return SmokeSuiteRunner.Run(outputDir);
}

BenchmarkSwitcher.FromAssembly(typeof(IdAllocationBenchmarks).Assembly).Run(args);
return 0;
