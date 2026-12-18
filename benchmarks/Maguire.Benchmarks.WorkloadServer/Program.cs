using Maguire.Benchmarks.WorkloadServer;

int port = args.Length > 0 && int.TryParse(args[0], out int parsed) ? parsed : 5080;
await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
    new WorkloadServerOptions { Port = port });

Console.WriteLine($"Maguire SyntheticWorkloadServer listening on {server.BaseUri}");
using ManualResetEventSlim stopSignal = new(false);
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    stopSignal.Set();
};

stopSignal.Wait();
