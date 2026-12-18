using System.Collections.Concurrent;
using System.Diagnostics;
using Fencepost.Client;
using Fencepost.Contracts;
using Fencepost.Core.Storage;

namespace Fencepost.Cli;

public sealed class Commands(FencepostClient client, Arguments args)
{
    public static int Verify(Arguments args)
    {
        var root = args.Next("data directory");
        args.EnsureAllUsed();
        if (!Directory.Exists(root)) throw new UsageException($"'{root}' is not a directory.");
        var directories = Directory.GetFiles(root, "*.log", SearchOption.AllDirectories)
            .Select(f => Path.GetDirectoryName(f)!).Distinct().Order(StringComparer.Ordinal).ToList();
        var problems = 0;
        foreach (var directory in directories)
        {
            foreach (var s in LogVerifier.Verify(directory))
            {
                var name = Path.GetRelativePath(root, s.File);
                Console.WriteLine($"{(s.Problem is null ? "ok " : "BAD")} {name}  {s.Records} records, {s.Batches} batches, {s.Bytes} bytes");
                if (s.Problem is null) continue;
                Console.WriteLine($"    {s.Problem}; {s.ValidBytes} bytes before it are intact");
                problems++;
            }
        }

        Console.WriteLine(problems == 0 ? $"{directories.Count} logs verified" : $"{problems} segments have problems");
        return problems == 0 ? 0 : 1;
    }

    public async Task ListTopicsAsync(CancellationToken ct)
    {
        args.EnsureAllUsed();
        Console.WriteLine($"{"TOPIC",-30} {"PARTITIONS",10} {"NEXT OFFSETS",14} {"BYTES",14}  CLEANUP");
        foreach (var t in await client.ListTopicsAsync(ct))
            Console.WriteLine(
                $"{t.Name,-30} {t.PartitionCount,10} {t.Partitions.Sum(p => p.HighWatermark),14} {t.Partitions.Sum(p => p.SizeBytes),14}  {(t.Compact ? "compact" : "delete")}");
    }

    public async Task CreateAsync(CancellationToken ct)
    {
        var request = new CreateTopicRequest(
            args.Next("topic name"),
            args.GetInt("partitions", 1),
            args.Has("compact"),
            args.GetLong("retention-ms"),
            args.GetLong("retention-bytes"),
            args.GetLong("segment-bytes"));
        args.EnsureAllUsed();
        var topic = await client.CreateTopicAsync(request, ct);
        Console.WriteLine($"created {topic.Name} with {topic.PartitionCount} partitions");
    }

    public async Task DeleteAsync(CancellationToken ct)
    {
        var topic = args.Next("topic name");
        args.EnsureAllUsed();
        await client.DeleteTopicAsync(topic, ct);
        Console.WriteLine($"deleted {topic}");
    }

    public async Task ProduceAsync(CancellationToken ct)
    {
        var topic = args.Next("topic name");
        var key = args.Get("key");
        var value = args.NextOrNull();
        args.EnsureAllUsed();
        await using var producer = new Producer(client);
        if (value is not null)
        {
            var result = await producer.SendAsync(topic, key, value, ct: ct);
            Console.WriteLine($"{topic}/{result.Partition} offset {result.BaseOffset}");
            return;
        }

        var sends = new List<Task>();
        while (await Console.In.ReadLineAsync(ct) is { } line) sends.Add(producer.SendAsync(topic, key, line, ct: ct));
        await Task.WhenAll(sends);
        Console.WriteLine($"produced {sends.Count} records");
    }

    public async Task ConsumeAsync(CancellationToken ct)
    {
        var topic = args.Next("topic name");
        if (args.Get("group") is { } group)
        {
            args.EnsureAllUsed();
            var consumer = new Consumer(client, group, [topic], new ConsumerOptions
            {
                OnAssignmentChanged = (tp, gained) =>
                    Console.Error.WriteLine($"{(gained ? "+ assigned" : "- released")} {tp.Topic}/{tp.Partition}"),
            });
            await consumer.RunAsync((batch, _) =>
            {
                Print(batch);
                return Task.CompletedTask;
            }, ct);
            return;
        }

        int? partition = args.Has("partition") ? args.GetInt("partition", 0) : null;
        var offset = args.GetLong("offset");
        var fromBeginning = args.Has("from-beginning");
        args.EnsureAllUsed();
        if (offset is not null && partition is null) throw new UsageException("--offset needs --partition.");
        var info = await client.GetTopicAsync(topic, ct);
        await Task.WhenAll(info.Partitions.Where(p => partition is null || p.Partition == partition).Select(async p =>
        {
            var next = offset ?? (fromBeginning ? p.LogStartOffset : p.HighWatermark);
            while (true)
            {
                var batch = await client.FetchAsync(topic, p.Partition, next, TimeSpan.FromSeconds(20), ct: ct);
                Print(batch);
                next = batch.NextOffset;
            }
        }));
    }

    public async Task ListGroupsAsync(CancellationToken ct)
    {
        args.EnsureAllUsed();
        Console.WriteLine($"{"GROUP",-30} {"MEMBERS",8} {"LAG",12}");
        foreach (var g in await client.ListGroupsAsync(ct))
            Console.WriteLine($"{g.Name,-30} {g.Members.Count,8} {g.TotalLag,12}");
    }

    public async Task ShowGroupAsync(CancellationToken ct)
    {
        var name = args.Next("group name");
        args.EnsureAllUsed();
        var g = await client.GetGroupAsync(name, ct);
        Console.WriteLine($"epoch {g.Epoch}, {g.Members.Count} members, total lag {g.TotalLag}");
        Console.WriteLine($"{"PARTITION",-34} {"COMMITTED",10} {"END",10} {"LAG",10}  OWNER");
        foreach (var p in g.Partitions)
            Console.WriteLine(
                $"{p.Topic + "/" + p.Partition,-34} {p.CommittedOffset?.ToString() ?? "-",10} {p.HighWatermark,10} {p.Lag,10}  {p.Owner ?? "-"}");
    }

    public async Task BenchAsync(CancellationToken ct)
    {
        var topic = args.Next("topic name");
        var records = args.GetInt("records", 200_000);
        var size = args.GetInt("size", 200);
        var concurrency = args.GetInt("concurrency", 16);
        var batchSize = args.GetInt("batch", 100);
        var partitions = args.GetInt("partitions", 4);
        args.EnsureAllUsed();
        if (records < 1 || concurrency < 1 || batchSize < 1) throw new UsageException("Counts must be at least 1.");
        TopicInfo info;
        try
        {
            info = await client.CreateTopicAsync(new CreateTopicRequest(topic, partitions), ct);
        }
        catch (FencepostException e) when (e.Code == "topic_exists")
        {
            info = await client.GetTopicAsync(topic, ct);
        }

        var value = new string('x', size);
        var batch = Enumerable.Repeat(new ProduceRecord(value), batchSize).ToArray();
        var batches = (records + batchSize - 1) / batchSize;
        var latencies = new ConcurrentBag<double>();
        var starts = info.Partitions.ToDictionary(p => p.Partition, p => p.HighWatermark);
        var watch = Stopwatch.StartNew();
        await Parallel.ForAsync(0, batches, new ParallelOptions { MaxDegreeOfParallelism = concurrency, CancellationToken = ct }, async (i, token) =>
        {
            var begun = Stopwatch.GetTimestamp();
            await client.ProduceAsync(topic, i % info.PartitionCount, new ProduceRequest(batch), token);
            latencies.Add(Stopwatch.GetElapsedTime(begun).TotalMilliseconds);
        });
        var seconds = watch.Elapsed.TotalSeconds;
        var sorted = latencies.Order().ToArray();
        long total = (long)batches * batchSize;
        Console.WriteLine($"produce  {total / seconds,12:N0} records/s  {total * size / seconds / 1e6,8:N1} MB/s  " +
            $"p50 {sorted[sorted.Length / 2]:N1} ms  p99 {sorted[(int)(sorted.Length * 0.99)]:N1} ms  (every batch fsynced)");

        watch.Restart();
        var read = 0L;
        await Task.WhenAll((await client.GetTopicAsync(topic, ct)).Partitions.Select(async p =>
        {
            for (var next = starts[p.Partition]; next < p.HighWatermark;)
            {
                var fetched = await client.FetchAsync(topic, p.Partition, next, maxBytes: 4 * 1024 * 1024, ct: ct);
                Interlocked.Add(ref read, fetched.Records.Count);
                next = fetched.NextOffset;
            }
        }));
        seconds = watch.Elapsed.TotalSeconds;
        Console.WriteLine($"consume  {read / seconds,12:N0} records/s  {read * size / seconds / 1e6,8:N1} MB/s");
    }

    /// <summary>A small order pipeline that gives the dashboard something to show.</summary>
    public async Task DemoAsync(CancellationToken ct)
    {
        args.EnsureAllUsed();
        foreach (var request in new[]
        {
            new CreateTopicRequest("orders", 6),
            new CreateTopicRequest("order-status", 2, Compact: true, SegmentBytes: 64 * 1024),
        })
        {
            try
            {
                await client.CreateTopicAsync(request, ct);
            }
            catch (FencepostException e) when (e.Code == "topic_exists")
            {
                // A previous run created it.
            }
        }

        Console.WriteLine("demo running: 'orders' is consumed by group 'fulfilment', which writes 'order-status'. Ctrl+C stops it.");
        await using var producer = new Producer(client);
        var workers = Enumerable.Range(0, 3).Select(_ => new Consumer(client, "fulfilment", ["orders"]).RunAsync(
            async (batch, token) =>
            {
                await Task.Delay(Random.Shared.Next(20, 200), token);
                await Task.WhenAll(batch.Records.Select(r => producer.SendAsync("order-status", r.Key, "shipped", ct: token)));
            },
            ct));
        await Task.WhenAll([ProduceOrdersAsync(), .. workers]);

        async Task ProduceOrdersAsync()
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    await Task.WhenAll(Enumerable.Range(0, Random.Shared.Next(1, 25)).Select(_ => producer.SendAsync(
                        "orders",
                        $"customer-{Random.Shared.Next(500)}",
                        $"{{\"sku\":\"SKU-{Random.Shared.Next(1000):D4}\",\"quantity\":{Random.Shared.Next(1, 9)}}}",
                        ct: ct)));
                    await Task.Delay(100, ct);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Normal shutdown.
            }
        }
    }

    private static void Print(FetchResponse batch)
    {
        foreach (var r in batch.Records)
            Console.WriteLine($"{batch.Topic}/{batch.Partition}@{r.Offset}\t{r.Key ?? "-"}\t{r.Value ?? "<tombstone>"}");
    }
}
