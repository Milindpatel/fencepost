using System.Text;
using Fencepost.Core.Storage;

namespace Fencepost.Tests;

public sealed class CommitLogTests
{
    private static readonly LogOptions Small = new() { SegmentBytes = 400, IndexIntervalBytes = 100 };

    private static byte[] B(string s) => Encoding.UTF8.GetBytes(s);
    private static string S(byte[]? b) => b is null ? "<null>" : Encoding.UTF8.GetString(b);
    private static RecordData Rec(string? key, string? value) => new(key is null ? null : B(key), value is null ? null : B(value));

    private static List<LogRecord> ReadAll(CommitLog log)
    {
        var all = new List<LogRecord>();
        for (var next = log.LogStartOffset; next < log.HighWatermark;)
        {
            var r = log.Read(next, 200);
            all.AddRange(r.Records);
            Check.True(r.NextOffset > next);
            next = r.NextOffset;
        }

        return all;
    }

    [Test]
    public void Crc32CMatchesTheStandardCheckValue() => Check.Equal(0xE3069283u, BatchCodec.Crc32C(B("123456789")));

    [Test]
    public async Task RoundTripsNullsEmptiesAndHeaders()
    {
        using var dir = new TempDir();
        await using var log = CommitLog.Open(dir.Path, new LogOptions());
        await log.AppendDurableAsync([
            new RecordData(null, []),
            new RecordData([], null, [new RecordHeader("trace", "abc"), new RecordHeader("ü", "")]),
        ]);
        var records = log.Read(0).Records;
        Check.True(records[0].Key is null && records[0].Value is { Length: 0 });
        Check.True(records[1].Key is { Length: 0 } && records[1].Value is null);
        Check.Sequence([new RecordHeader("trace", "abc"), new RecordHeader("ü", "")], records[1].Headers);
    }

    [Test]
    public async Task ReadsAcrossSegmentsFromEveryOffsetAndAfterReopen()
    {
        using var dir = new TempDir();
        await using (var log = CommitLog.Open(dir.Path, Small))
        {
            for (var i = 0; i < 50; i++) await log.AppendDurableAsync([Rec("k", $"v{i * 2}"), Rec("k", $"v{i * 2 + 1}")]);
            Verify(log);
        }

        await using var reopened = CommitLog.Open(dir.Path, Small);
        Verify(reopened);
        Check.Equal(100L, (await reopened.AppendDurableAsync([Rec("k", "v100")])).BaseOffset);

        static void Verify(CommitLog log)
        {
            Check.True(log.SegmentCount > 5);
            for (var from = 0; from < 100; from++)
            {
                var r = log.Read(from, 1);
                Check.Equal((long)from, r.Records[0].Offset);
                Check.Equal($"v{from}", S(r.Records[0].Value));
            }

            Check.Sequence(Enumerable.Range(0, 100).Select(i => $"v{i}"), ReadAll(log).Select(r => S(r.Value)));
        }
    }

    [Test]
    public async Task ReadOutsideTheRangeIsRejected()
    {
        using var dir = new TempDir();
        await using var log = CommitLog.Open(dir.Path, Small);
        await log.AppendDurableAsync([Rec(null, "a")]);
        Check.Equal(0, log.Read(1).Records.Count);
        await Check.ThrowsAsync<OffsetOutOfRangeException>(() => { log.Read(2); });
        await Check.ThrowsAsync<OffsetOutOfRangeException>(() => { log.Read(-1); });
    }

    /// <summary>Simulates a crash that cut the file at every possible length.</summary>
    [Test]
    public async Task TornTailIsRemovedAtEveryPossibleCut()
    {
        using var dir = new TempDir();
        var ends = new List<long> { 0 };
        await using (var log = CommitLog.Open(dir.Path, new LogOptions()))
        {
            for (var i = 0; i < 4; i++)
            {
                await log.AppendDurableAsync([Rec("key", $"value {i}")]);
                ends.Add(log.SizeBytes);
            }
        }

        for (long cut = 0; cut <= ends[^1]; cut++)
        {
            var copy = dir.Copy();
            try
            {
                var file = Directory.GetFiles(copy, "*.log").Single();
                using (var f = File.OpenWrite(file)) f.SetLength(cut);
                var intact = ends.FindLastIndex(e => e <= cut);
                await using var log = CommitLog.Open(copy, new LogOptions());
                Check.Equal((long)intact, log.HighWatermark);
                Check.Equal(cut - ends[intact], log.TornBytesRemoved);
                Check.Equal((long)intact, (await log.AppendDurableAsync([Rec("key", "after")])).BaseOffset);
                Check.Equal("after", S(ReadAll(log)[^1].Value));
            }
            finally
            {
                Directory.Delete(copy, recursive: true);
            }
        }
    }

    [Test]
    public async Task AnyFlippedByteInTheLastBatchIsDetected()
    {
        using var dir = new TempDir();
        long start, end;
        await using (var log = CommitLog.Open(dir.Path, new LogOptions()))
        {
            await log.AppendDurableAsync([Rec("a", "first")]);
            start = log.SizeBytes;
            await log.AppendDurableAsync([Rec("b", "second")]);
            end = log.SizeBytes;
        }

        for (var position = start; position < end; position++)
        {
            var copy = dir.Copy();
            try
            {
                var file = Directory.GetFiles(copy, "*.log").Single();
                var bytes = File.ReadAllBytes(file);
                bytes[position] ^= 0x40;
                File.WriteAllBytes(file, bytes);
                await using var log = CommitLog.Open(copy, new LogOptions());
                Check.Equal(1L, log.HighWatermark);
            }
            finally
            {
                Directory.Delete(copy, recursive: true);
            }
        }
    }

    [Test]
    public async Task CorruptionInASealedSegmentIsReportedNotHidden()
    {
        using var dir = new TempDir();
        await using (var log = CommitLog.Open(dir.Path, Small))
            for (var i = 0; i < 30; i++) await log.AppendDurableAsync([Rec("k", $"value {i}")]);

        var first = Directory.GetFiles(dir.Path, "*.log").Order().First();
        var bytes = File.ReadAllBytes(first);
        bytes[^1] ^= 1;
        File.WriteAllBytes(first, bytes);

        // The summary still matches by length, so the damage is found on read...
        await using (var log = CommitLog.Open(dir.Path, Small))
            await Check.ThrowsAsync<CorruptLogException>(() => { ReadAll(log); });
        Check.True(LogVerifier.Verify(dir.Path).First().Problem is not null);
        Check.Equal(1, LogVerifier.Verify(dir.Path).Count(s => s.Problem is not null));

        // ...and on open when the segment has to be scanned.
        File.Delete(Path.ChangeExtension(first, ".idx"));
        await Check.ThrowsAsync<CorruptLogException>(() => { CommitLog.Open(dir.Path, Small); });
    }

    [Test]
    public async Task DamagedOrMissingSummariesAreRebuilt()
    {
        using var dir = new TempDir();
        await using (var log = CommitLog.Open(dir.Path, Small))
            for (var i = 0; i < 40; i++) await log.AppendDurableAsync([Rec("k", $"v{i}")], new ProducerStamp(7, i));

        var summaries = Directory.GetFiles(dir.Path, "*.idx").Order().ToArray();
        Check.True(summaries.Length >= 3);
        File.Delete(summaries[0]);
        File.WriteAllBytes(summaries[1], [1, 2, 3, 4, 5, 6, 7, 8]);
        File.WriteAllBytes(summaries[2], []);
        await using var reopened = CommitLog.Open(dir.Path, Small);
        Check.Sequence(Enumerable.Range(0, 40).Select(i => $"v{i}"), ReadAll(reopened).Select(r => S(r.Value)));
        Check.Equal(summaries.Length, Directory.GetFiles(dir.Path, "*.idx").Length);
    }

    [Test]
    public async Task RecordsAreInvisibleUntilFsyncCompletes()
    {
        using var dir = new TempDir();
        using var gate = new ManualResetEventSlim(true);
        await using var log = CommitLog.Open(dir.Path, new LogOptions { Fsync = _ => gate.Wait() });
        await log.AppendDurableAsync([Rec(null, "visible")]);
        gate.Reset();
        var pending = log.AppendDurableAsync([Rec(null, "hidden")]);
        await Task.Delay(100);
        Check.True(!pending.IsCompleted);
        Check.Equal(1L, log.HighWatermark);
        Check.Equal(1, log.Read(0).Records.Count);
        gate.Set();
        await pending;
        Check.Equal(2, log.Read(0).Records.Count);
    }

    [Test]
    public async Task ConcurrentAppendsShareFsyncs()
    {
        using var dir = new TempDir();
        var fsyncs = 0;
        await using var log = CommitLog.Open(dir.Path, new LogOptions
        {
            Fsync = _ =>
            {
                Interlocked.Increment(ref fsyncs);
                Thread.Sleep(5);
            },
        });
        var results = await Task.WhenAll(Enumerable.Range(0, 500).Select(i =>
            Task.Run(() => log.AppendDurableAsync([Rec(null, $"{i}")]))));
        Check.Sequence(Enumerable.Range(0, 500).Select(i => (long)i), results.Select(r => r.BaseOffset).Order());
        Check.True(fsyncs < 250, $"{fsyncs} fsyncs for 500 appends");
    }

    [Test]
    public async Task AFailedFsyncStopsWritesAndAcknowledgesNothing()
    {
        using var dir = new TempDir();
        var fail = false;
        await using var log = CommitLog.Open(dir.Path, new LogOptions
        {
            Fsync = _ =>
            {
                if (Volatile.Read(ref fail)) throw new IOException("disk error");
            },
        });
        await log.AppendDurableAsync([Rec(null, "ok")]);
        Volatile.Write(ref fail, true);
        await Check.ThrowsAsync<LogFaultedException>(() => log.AppendDurableAsync([Rec(null, "lost")]));

        // Even if fsync starts "working" again, the kernel may have dropped the pages.
        Volatile.Write(ref fail, false);
        await Check.ThrowsAsync<LogFaultedException>(() => log.AppendDurableAsync([Rec(null, "refused")]));
        Check.True(log.IsFaulted);
        Check.Sequence(["ok"], log.Read(0).Records.Select(r => S(r.Value)));
    }

    [Test]
    public async Task RetriedBatchesAreRecognisedAlsoAfterReopen()
    {
        using var dir = new TempDir();
        await using (var log = CommitLog.Open(dir.Path, Small))
        {
            for (var i = 0; i < 20; i++)
                await log.AppendDurableAsync([Rec("k", $"v{2 * i}"), Rec("k", $"v{2 * i + 1}")], new ProducerStamp(1, 2 * i));
            CheckDuplicates(log);
        }

        await using var reopened = CommitLog.Open(dir.Path, Small);
        CheckDuplicates(reopened);
        await Check.ThrowsAsync<OutOfOrderSequenceException>(() => { reopened.Append([Rec("k", "gap")], new ProducerStamp(1, 44)); });
        await Check.ThrowsAsync<OutOfOrderSequenceException>(() => { reopened.Append([Rec("k", "old")], new ProducerStamp(1, 0)); });
        Check.Equal(40L, reopened.Append([Rec("k", "next")], new ProducerStamp(1, 40)).BaseOffset);

        static void CheckDuplicates(CommitLog log)
        {
            for (var i = 15; i < 20; i++)
                Check.Equal(
                    new AppendResult(2 * i, 2 * i + 1, Duplicate: true),
                    log.Append([Rec("k", "x"), Rec("k", "x")], new ProducerStamp(1, 2 * i)));
            Check.Equal(40, ReadAll(log).Count);
        }
    }

    [Test]
    public async Task RetentionDropsOnlyWholeOldSegments()
    {
        using var dir = new TempDir();
        var time = new ManualTime();
        await using var log = CommitLog.Open(dir.Path, Small with { RetentionMs = 10_000 }, time);
        for (var i = 0; i < 20; i++) await log.AppendDurableAsync([Rec("k", $"v{i}")]);
        time.Advance(8_000);
        for (var i = 20; i < 40; i++) await log.AppendDurableAsync([Rec("k", $"v{i}")]);
        time.Advance(5_000);
        Check.True((await log.RunMaintenanceAsync()).SegmentsDeleted > 0);
        Check.True(log.LogStartOffset is > 0 and <= 20);
        Check.Equal(40L, log.HighWatermark);
        await Check.ThrowsAsync<OffsetOutOfRangeException>(() => { log.Read(0); });
        Check.Equal("v39", S(ReadAll(log)[^1].Value));

        // An idle log ages out completely but must not reuse offsets.
        time.Advance(20_000);
        await log.RunMaintenanceAsync();
        Check.Equal(40L, log.LogStartOffset);
        Check.Equal(40L, (await log.AppendDurableAsync([Rec("k", "new")])).BaseOffset);
    }

    [Test]
    public async Task RetentionBySizeKeepsTheNewest()
    {
        using var dir = new TempDir();
        await using var log = CommitLog.Open(dir.Path, Small with { RetentionBytes = 1000 });
        for (var i = 0; i < 100; i++) await log.AppendDurableAsync([Rec("k", $"v{i}")]);
        await log.RunMaintenanceAsync();
        Check.True(log.SizeBytes <= 1000);
        Check.Equal("v99", S(ReadAll(log)[^1].Value));
    }

    [Test]
    public async Task FindsOffsetsByTimestamp()
    {
        using var dir = new TempDir();
        var time = new ManualTime();
        var origin = time.GetTimestamp();
        await using var log = CommitLog.Open(dir.Path, Small, time);
        for (var i = 0; i < 50; i++)
        {
            await log.AppendDurableAsync([Rec("k", $"v{i}")]);
            time.Advance(100);
        }

        Check.Equal(0L, log.OffsetForTimestamp(0));
        for (var i = 1; i < 50; i++)
        {
            Check.Equal((long)i, log.OffsetForTimestamp(origin + i * 100));
            Check.Equal((long)i, log.OffsetForTimestamp(origin + i * 100 - 99));
        }

        Check.Equal(50L, log.OffsetForTimestamp(origin + 1_000_000));
    }

    /// <summary>
    /// Random writes, deletes, maintenance and restarts, compared with a dictionary. Whatever compaction does,
    /// replaying the log must give the same final state, and surviving records must be unchanged.
    /// </summary>
    [Test]
    public async Task CompactionPreservesTheLatestValueOfEveryKey()
    {
        for (var seed = 0; seed < 15; seed++)
        {
            using var dir = new TempDir();
            var random = new Random(seed);
            var time = new ManualTime();
            var options = Small with { Compact = true, TombstoneRetentionMs = 1_000 };
            var model = new Dictionary<string, string>();
            var written = new Dictionary<long, (string Key, string? Value)>();
            var log = CommitLog.Open(dir.Path, options, time);
            long reclaimed = 0;
            var sequence = 0;
            for (var step = 0; step < 400; step++)
            {
                var batch = Enumerable.Range(0, random.Next(1, 4)).Select(_ =>
                    (Key: $"k{random.Next(12)}", Value: random.Next(4) == 0 ? null : $"s{seed}-{step}-{random.Next(1000)}")).ToList();
                var result = await log.AppendDurableAsync([.. batch.Select(b => Rec(b.Key, b.Value))], new ProducerStamp(9, sequence));
                sequence += batch.Count;
                for (var i = 0; i < batch.Count; i++)
                {
                    written[result.BaseOffset + i] = batch[i];
                    if (batch[i].Value is { } v) model[batch[i].Key] = v;
                    else model.Remove(batch[i].Key);
                }

                time.Advance(random.Next(50));
                if (random.Next(25) == 0) reclaimed += (await log.RunMaintenanceAsync()).BytesReclaimed;
                if (random.Next(40) == 0)
                {
                    await log.DisposeAsync();
                    log = CommitLog.Open(dir.Path, options, time);
                }

                if (step % 20 != 0) continue;
                var replayed = new Dictionary<string, string>();
                foreach (var r in ReadAll(log))
                {
                    Check.Equal(written[r.Offset], (S(r.Key), r.Value is null ? null : S(r.Value)));
                    if (r.Value is null) replayed.Remove(S(r.Key));
                    else replayed[S(r.Key)] = S(r.Value);
                }

                Check.Sequence(model.OrderBy(e => e.Key), replayed.OrderBy(e => e.Key));
            }

            Check.True(reclaimed > 0);
            Check.True(LogVerifier.Verify(dir.Path).All(s => s.Problem is null));
            await log.DisposeAsync();
        }
    }

    /// <summary>
    /// If compaction counted a record that is not yet durable, a crash could lose the new value after the old
    /// one had already been deleted.
    /// </summary>
    [Test]
    public async Task CompactionIgnoresRecordsThatAreNotDurable()
    {
        using var dir = new TempDir();
        using var gate = new ManualResetEventSlim(true);
        var options = new LogOptions { SegmentBytes = 100_000, Compact = true, Fsync = _ => gate.Wait() };
        await using var log = CommitLog.Open(dir.Path, options);
        await log.AppendDurableAsync([Rec("important", "old value"), Rec("filler", new string('x', 99_000))]);
        await log.AppendDurableAsync([Rec("other", new string('y', 5_000))]);
        Check.Equal(2, log.SegmentCount);
        gate.Reset();
        var pending = log.AppendDurableAsync([Rec("important", "new value")]);
        try
        {
            await log.RunMaintenanceAsync();
            Check.Equal("old value", S(log.Read(0).Records[0].Value));
        }
        finally
        {
            gate.Set();
        }

        await pending;
    }

    [Test]
    public async Task ProducerRetriesAreRecognisedAfterCompactionEmptiedTheirBatch()
    {
        using var dir = new TempDir();
        var options = Small with { Compact = true };
        await using (var log = CommitLog.Open(dir.Path, options))
        {
            await log.AppendDurableAsync([Rec("k", "from producer 5")], new ProducerStamp(5, 0));
            for (var i = 0; i < 30; i++) await log.AppendDurableAsync([Rec("k", $"v{i}")]);
            Check.True((await log.RunMaintenanceAsync()).SegmentsCompacted > 0);
            Check.True(ReadAll(log).All(r => r.Offset != 0));
        }

        await using var reopened = CommitLog.Open(dir.Path, options);
        Check.True(reopened.Append([Rec("k", "from producer 5")], new ProducerStamp(5, 0)).Duplicate);
    }

    [Test]
    public async Task ReadersAreUnaffectedByConcurrentMaintenance()
    {
        using var dir = new TempDir();
        await using var log = CommitLog.Open(dir.Path, Small with { Compact = true });
        using var done = new CancellationTokenSource();
        var writer = Task.Run(async () =>
        {
            for (var i = 0; i < 3000; i++) await log.AppendDurableAsync([Rec($"k{i % 10}", $"{i}")]);
            done.Cancel();
        });
        var janitor = Task.Run(async () =>
        {
            while (!done.IsCancellationRequested) await log.RunMaintenanceAsync();
        });
        var readers = Enumerable.Range(0, 3).Select(_ => Task.Run(() =>
        {
            do
            {
                long previous = -1;
                foreach (var r in ReadAll(log))
                {
                    Check.True(r.Offset > previous);
                    Check.Equal($"{r.Offset}", S(r.Value));
                    previous = r.Offset;
                }
            }
            while (!done.IsCancellationRequested);
        }));
        await Task.WhenAll([writer, janitor, .. readers]);
    }
}
