using System.Text.Json;
using System.Text.RegularExpressions;
using Fencepost.Contracts;
using Fencepost.Core.Storage;

namespace Fencepost.Core.Brokering;

public sealed record TopicConfig(
    int Partitions, bool Compact, long? RetentionMs, long? RetentionBytes, long SegmentBytes);

public sealed partial class Topic : IAsyncDisposable
{
    private const string ConfigFile = "topic.json";
    private int _roundRobin = -1;

    private Topic(string name, TopicConfig config, CommitLog[] partitions)
    {
        Name = name;
        Config = config;
        Partitions = partitions;
    }

    public string Name { get; }
    public TopicConfig Config { get; }
    public IReadOnlyList<CommitLog> Partitions { get; }

    public static bool IsValidName(string? name) => name is not null && NamePattern().IsMatch(name);

    public static void WriteConfig(string directory, TopicConfig config) =>
        FileSync.WriteAtomically(Path.Combine(directory, ConfigFile), JsonSerializer.SerializeToUtf8Bytes(config));

    public static async Task<Topic> OpenAsync(string directory, LogOptions defaults, TimeProvider time)
    {
        var config = JsonSerializer.Deserialize<TopicConfig>(
            await File.ReadAllBytesAsync(Path.Combine(directory, ConfigFile)))
            ?? throw new CorruptLogException($"Empty topic config in {directory}.");
        var options = defaults with
        {
            Compact = config.Compact,
            RetentionMs = config.RetentionMs,
            RetentionBytes = config.RetentionBytes,
            SegmentBytes = config.SegmentBytes,
        };

        var logs = new List<CommitLog>();
        try
        {
            for (var p = 0; p < config.Partitions; p++)
                logs.Add(CommitLog.Open(Path.Combine(directory, p.ToString()), options, time));
        }
        catch
        {
            foreach (var log in logs) await log.DisposeAsync();
            throw;
        }

        return new Topic(Path.GetFileName(directory), config, [.. logs]);
    }

    public CommitLog Partition(int partition) =>
        partition >= 0 && partition < Partitions.Count
            ? Partitions[partition]
            : throw new BrokerException(
                ErrorKind.NotFound, "unknown_partition", $"Topic '{Name}' has no partition {partition}.");

    public int PartitionFor(byte[]? key) => key is null
        ? (int)((uint)Interlocked.Increment(ref _roundRobin) % (uint)Partitions.Count)
        : KeyPartitioner.ForKey(key, Partitions.Count);

    public TopicInfo Describe() => new(
        Name,
        Partitions.Count,
        Config.Compact,
        Config.RetentionMs,
        Config.RetentionBytes,
        Config.SegmentBytes,
        [.. Partitions.Select((log, i) => new PartitionInfo(
            i, log.LogStartOffset, log.HighWatermark, log.SegmentCount, log.SizeBytes, log.IsFaulted))]);

    public async ValueTask DisposeAsync()
    {
        foreach (var log in Partitions) await log.DisposeAsync();
    }

    [GeneratedRegex(@"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}\z")]
    private static partial Regex NamePattern();
}
