using System.Globalization;
using System.Text;
using Fencepost.Contracts;

namespace Fencepost.Core.Brokering;

/// <summary>Counters rendered in the Prometheus text format.</summary>
public sealed class BrokerMetrics
{
    private static readonly double[] BucketsMs = [0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 1000];
    private readonly long[] _fsyncBuckets = new long[BucketsMs.Length + 1];
    private long _recordsIn, _recordsOut, _batchesIn, _duplicates, _fsyncTicks, _rebalances, _fencedCommits;

    public void Appended(int records)
    {
        Interlocked.Increment(ref _batchesIn);
        Interlocked.Add(ref _recordsIn, records);
    }

    public void DuplicateBatch() => Interlocked.Increment(ref _duplicates);
    public void Fetched(int records) => Interlocked.Add(ref _recordsOut, records);
    public void Rebalanced() => Interlocked.Increment(ref _rebalances);
    public void CommitFenced() => Interlocked.Increment(ref _fencedCommits);

    public void Fsynced(TimeSpan elapsed)
    {
        Interlocked.Add(ref _fsyncTicks, elapsed.Ticks);
        var bucket = Array.FindIndex(BucketsMs, b => elapsed.TotalMilliseconds <= b);
        Interlocked.Increment(ref _fsyncBuckets[bucket < 0 ? BucketsMs.Length : bucket]);
    }

    public string Render(IEnumerable<TopicInfo> topics, IEnumerable<GroupInfo> groups)
    {
        var text = new StringBuilder();
        Counter(text, "fencepost_records_appended_total", "Records appended.", ref _recordsIn);
        Counter(text, "fencepost_batches_appended_total", "Batches appended.", ref _batchesIn);
        Counter(text, "fencepost_duplicate_batches_total", "Producer retries recognised and not re-appended.", ref _duplicates);
        Counter(text, "fencepost_records_fetched_total", "Records returned to consumers.", ref _recordsOut);
        Counter(text, "fencepost_group_rebalances_total", "Consumer group assignment changes.", ref _rebalances);
        Counter(text, "fencepost_fenced_commits_total", "Offset commits rejected from former owners.", ref _fencedCommits);

        Type(text, "fencepost_fsync_seconds", "Fsync latency; each fsync may cover many appends.", "histogram");
        long cumulative = 0;
        for (var i = 0; i < _fsyncBuckets.Length; i++)
        {
            cumulative += Interlocked.Read(ref _fsyncBuckets[i]);
            var le = i == BucketsMs.Length ? "+Inf" : (BucketsMs[i] / 1000).ToString(CultureInfo.InvariantCulture);
            Line(text, $"fencepost_fsync_seconds_bucket{{le=\"{le}\"}} {cumulative}");
        }

        Line(text, $"fencepost_fsync_seconds_sum {TimeSpan.FromTicks(Interlocked.Read(ref _fsyncTicks)).TotalSeconds}");
        Line(text, $"fencepost_fsync_seconds_count {cumulative}");

        var partitions = topics.SelectMany(t => t.Partitions.Select(p => (t.Name, Info: p))).ToList();
        Type(text, "fencepost_partition_high_watermark", "Next offset to become readable.", "gauge");
        foreach (var (topic, p) in partitions)
            Line(text, $"fencepost_partition_high_watermark{{topic=\"{topic}\",partition=\"{p.Partition}\"}} {p.HighWatermark}");
        Type(text, "fencepost_partition_size_bytes", "Bytes on disk.", "gauge");
        foreach (var (topic, p) in partitions)
            Line(text, $"fencepost_partition_size_bytes{{topic=\"{topic}\",partition=\"{p.Partition}\"}} {p.SizeBytes}");
        Type(text, "fencepost_group_lag", "Records not yet committed by the group.", "gauge");
        foreach (var g in groups)
            foreach (var p in g.Partitions)
                Line(text, $"fencepost_group_lag{{group=\"{g.Name}\",topic=\"{p.Topic}\",partition=\"{p.Partition}\"}} {p.Lag}");
        return text.ToString();
    }

    private static void Counter(StringBuilder text, string name, string help, ref long value)
    {
        Type(text, name, help, "counter");
        Line(text, $"{name} {Interlocked.Read(ref value)}");
    }

    private static void Type(StringBuilder text, string name, string help, string type) =>
        text.Append("# HELP ").Append(name).Append(' ').Append(help).Append('\n')
            .Append("# TYPE ").Append(name).Append(' ').Append(type).Append('\n');

    private static void Line(StringBuilder text, FormattableString line) =>
        text.Append(line.ToString(CultureInfo.InvariantCulture)).Append('\n');
}
