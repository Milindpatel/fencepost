using System.Buffers.Binary;
using System.Text;
using Fencepost.Contracts;
using Fencepost.Core.Storage;

namespace Fencepost.Core.Groups;

/// <summary>
/// Committed offsets, stored in a compacted <see cref="CommitLog"/>: the broker's own state uses the same
/// storage engine, with the same crash guarantees, as user data.
/// </summary>
public sealed class OffsetStore : IAsyncDisposable
{
    private readonly record struct Entry(long Offset, long WrittenAt);

    private readonly CommitLog _log;
    private readonly Lock _lock = new();
    private readonly Dictionary<string, Dictionary<TopicPartition, Entry>> _groups = new(StringComparer.Ordinal);

    private OffsetStore(CommitLog log) => _log = log;

    public bool IsFaulted => _log.IsFaulted;

    public IReadOnlyList<string> GroupNames
    {
        get
        {
            lock (_lock) return [.. _groups.Keys];
        }
    }

    public static OffsetStore Open(string directory, LogOptions defaults, TimeProvider time)
    {
        var store = new OffsetStore(CommitLog.Open(directory, defaults with
        {
            Compact = true,
            RetentionMs = null,
            RetentionBytes = null,
            SegmentBytes = Math.Min(defaults.SegmentBytes, 4 * 1024 * 1024),
        }, time));

        var offset = store._log.LogStartOffset;
        while (offset < store._log.HighWatermark)
        {
            var batch = store._log.Read(offset);
            foreach (var record in batch.Records)
            {
                var (group, tp) = DecodeKey(record.Key!);
                store.Apply(group, tp, record.Value is null ? null : BinaryPrimitives.ReadInt64LittleEndian(record.Value), record.Offset);
            }

            offset = batch.NextOffset;
        }

        return store;
    }

    public long? Get(string group, TopicPartition tp)
    {
        lock (_lock)
            return _groups.TryGetValue(group, out var offsets) && offsets.TryGetValue(tp, out var e) ? e.Offset : null;
    }

    public IReadOnlyDictionary<TopicPartition, long> GetAll(string group)
    {
        lock (_lock)
            return _groups.TryGetValue(group, out var offsets)
                ? offsets.ToDictionary(e => e.Key, e => e.Value.Offset)
                : [];
    }

    /// <summary>
    /// Writes the commit to the log and returns a task that completes when it is durable and visible. The
    /// write itself happens synchronously, so the caller can order it under its own lock.
    /// </summary>
    public Task CommitAsync(string group, IReadOnlyList<OffsetCommit> commits)
    {
        var result = _log.Append([.. commits.Select(c =>
        {
            var value = new byte[8];
            BinaryPrimitives.WriteInt64LittleEndian(value, c.Offset);
            return new RecordData(EncodeKey(group, new TopicPartition(c.Topic, c.Partition)), value);
        })]);
        return FinishAsync();

        async Task FinishAsync()
        {
            await _log.WaitDurableAsync(result.LastOffset);
            for (var i = 0; i < commits.Count; i++)
            {
                var c = commits[i];
                Apply(group, new TopicPartition(c.Topic, c.Partition), c.Offset, result.BaseOffset + i);
            }
        }
    }

    public async Task ForgetTopicAsync(string topic)
    {
        List<(string Group, TopicPartition Tp)> doomed;
        lock (_lock)
            doomed = [.. _groups.SelectMany(g => g.Value.Keys.Where(tp => tp.Topic == topic).Select(tp => (g.Key, tp)))];
        if (doomed.Count == 0) return;
        var result = await _log.AppendDurableAsync([.. doomed.Select(d => new RecordData(EncodeKey(d.Group, d.Tp), null))]);
        for (var i = 0; i < doomed.Count; i++) Apply(doomed[i].Group, doomed[i].Tp, null, result.BaseOffset + i);
    }

    public Task<MaintenanceResult> RunMaintenanceAsync(CancellationToken ct) => _log.RunMaintenanceAsync(ct);

    public ValueTask DisposeAsync() => _log.DisposeAsync();

    /// <summary>Waiters may resume in any order, so an older write must not replace a newer one.</summary>
    private void Apply(string group, TopicPartition tp, long? offset, long writtenAt)
    {
        lock (_lock)
        {
            if (!_groups.TryGetValue(group, out var offsets)) _groups[group] = offsets = [];
            if (offsets.TryGetValue(tp, out var current) && current.WrittenAt > writtenAt) return;
            if (offset is { } value) offsets[tp] = new Entry(value, writtenAt);
            else offsets.Remove(tp);
            if (offsets.Count == 0) _groups.Remove(group);
        }
    }

    private static byte[] EncodeKey(string group, TopicPartition tp) =>
        Encoding.UTF8.GetBytes($"{group}\0{tp.Topic}\0{tp.Partition}");

    private static (string Group, TopicPartition Tp) DecodeKey(byte[] key)
    {
        var parts = Encoding.UTF8.GetString(key).Split('\0');
        return (parts[0], new TopicPartition(parts[1], int.Parse(parts[2])));
    }
}
