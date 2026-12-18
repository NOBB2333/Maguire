using Maguire.Benchmarks.EndToEnd;

string suite = "all";
string outputDir = Path.Combine("benchmarks", "results", "local-macos-arm64", "e2e");

for (int i = 0; i < args.Length; i++)
{
    if (args[i] == "--suite" && i + 1 < args.Length)
    {
        suite = args[++i];
    }
    else if (args[i] == "--output" && i + 1 < args.Length)
    {
        outputDir = args[++i];
    }
}

return await EndToEndBenchmarkRunner.RunAsync(suite, outputDir).ConfigureAwait(false);
