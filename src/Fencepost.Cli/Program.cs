using Fencepost.Cli;
using Fencepost.Client;

const string Usage = """
    fencepost - command line client for the Fencepost log broker

    Topics
      topics                               list topics
      create <topic>                       --partitions N --compact --retention-ms N --retention-bytes N --segment-bytes N
      delete <topic>

    Data
      produce <topic> [value]              --key K   (without a value: one record per line of stdin)
      consume <topic>                      --group G | --partition N --offset N | --from-beginning

    Groups
      groups                               list groups and their lag
      group <name>                         members, owners and lag per partition

    Operations
      bench <topic>                        --records N --size BYTES --concurrency N --batch N --partitions N
      demo                                 run a sample workload: producers and a consumer group
      verify <data-dir>                    check every batch on disk (broker stopped)

    Global options
      --url URL                            default http://localhost:7070 or $FENCEPOST_URL
      --api-key KEY                        default $FENCEPOST_API_KEY
    """;

using var stop = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    stop.Cancel();
};

try
{
    var arguments = new Arguments(args);
    var command = arguments.NextOrNull();
    if (command is null || arguments.Has("help"))
    {
        Console.WriteLine(Usage);
        return command is null && args.Length == 0 ? 2 : 0;
    }

    if (command == "verify") return Commands.Verify(arguments);

    var url = arguments.Get("url") ?? Environment.GetEnvironmentVariable("FENCEPOST_URL") ?? "http://localhost:7070";
    if (!Uri.TryCreate(url.TrimEnd('/') + "/", UriKind.Absolute, out var address) || !address.Scheme.StartsWith("http", StringComparison.Ordinal))
        throw new UsageException($"'{url}' is not an http(s) URL.");
    using var client = new FencepostClient(
        address, arguments.Get("api-key") ?? Environment.GetEnvironmentVariable("FENCEPOST_API_KEY"));
    var commands = new Commands(client, arguments);
    await (command switch
    {
        "topics" => commands.ListTopicsAsync(stop.Token),
        "create" => commands.CreateAsync(stop.Token),
        "delete" => commands.DeleteAsync(stop.Token),
        "produce" => commands.ProduceAsync(stop.Token),
        "consume" => commands.ConsumeAsync(stop.Token),
        "groups" => commands.ListGroupsAsync(stop.Token),
        "group" => commands.ShowGroupAsync(stop.Token),
        "bench" => commands.BenchAsync(stop.Token),
        "demo" => commands.DemoAsync(stop.Token),
        _ => throw new UsageException($"Unknown command '{command}'."),
    });
    return 0;
}
catch (UsageException e)
{
    Console.Error.WriteLine($"{e.Message} Run 'fencepost --help' for usage.");
    return 2;
}
catch (OperationCanceledException) when (stop.IsCancellationRequested)
{
    return 130;
}
catch (Exception e) when (e is FencepostException or HandlerFailedException or HttpRequestException or IOException)
{
    Console.Error.WriteLine($"error: {e.Message}");
    return 1;
}
