using System.Collections.Concurrent;
using Fencepost.Contracts;
using Fencepost.Core.Groups;
using Fencepost.Core.Storage;

namespace Fencepost.Core.Brokering;

public sealed record BrokerOptions
{
    public required string DataDir { get; init; }
    public LogOptions Log { get; init; } = new();
    public int MaxPartitionsPerTopic { get; init; } = 256;
    public int MaxRecordsPerBatch { get; init; } = 10_000;
    public int MaxRecordBytes { get; init; } = 1024 * 1024;
}

/// <summary>Owns the data directory: topics, the offsets log and the consumer groups.</summary>
public sealed class Broker : IAsyncDisposable
{
    private const long MinSegmentBytes = 1024;
    private const long MaxSegmentBytes = 1024L * 1024 * 1024;
    private readonly BrokerOptions _options;
    private readonly LogOptions _logDefaults;
    private readonly TimeProvider _time;
    private readonly FileStream _directoryLock;
    private readonly string _topicsDir;
    private readonly string _trashDir;
    private readonly ConcurrentDictionary<string, Topic> _topics = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _admin = new(1, 1);
    private OffsetStore _offsets = null!;

    private Broker(BrokerOptions options, TimeProvider time, FileStream directoryLock)
    {
        _options = options;
        _time = time;
        _directoryLock = directoryLock;
        _topicsDir = Path.Combine(options.DataDir, "topics");
        _trashDir = Path.Combine(options.DataDir, "trash");
        _logDefaults = options.Log with
        {
            OnFsync = elapsed =>
            {
                Metrics.Fsynced(elapsed);
                options.Log.OnFsync?.Invoke(elapsed);
            },
        };
    }

    public BrokerMetrics Metrics { get; } = new();
    public GroupCoordinator Groups { get; private set; } = null!;
    public long TornBytesRemoved { get; private set; }
    public IEnumerable<TopicInfo> Topics => _topics.Values.OrderBy(t => t.Name, StringComparer.Ordinal).Select(t => t.Describe());
    public bool IsHealthy => _offsets is { IsFaulted: false } && _topics.Values.All(t => t.Partitions.All(p => !p.IsFaulted));

    public static async Task<Broker> OpenAsync(BrokerOptions options, TimeProvider? time = null)
    {
        Directory.CreateDirectory(options.DataDir);
        FileStream directoryLock;
        try
        {
            directoryLock = new FileStream(
                Path.Combine(options.DataDir, "LOCK"), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        }
        catch (IOException e)
        {
            throw new InvalidOperationException($"Data directory {options.DataDir} is in use by another broker.", e);
        }

        var broker = new Broker(options, time ?? TimeProvider.System, directoryLock);
        try
        {
            await broker.LoadAsync();
            return broker;
        }
        catch
        {
            await broker.DisposeAsync();
            throw;
        }
    }

    public Topic GetTopic(string name) =>
        _topics.TryGetValue(name, out var topic) ? topic : throw BrokerException.UnknownTopic(name);

    public async Task<TopicInfo> CreateTopicAsync(CreateTopicRequest request)
    {
        if (!Topic.IsValidName(request.Name))
            throw BrokerException.Invalid(
                "Topic names are 1-100 letters, digits, '.', '_' or '-', starting with a letter or digit.");
        if (request.Partitions < 1 || request.Partitions > _options.MaxPartitionsPerTopic)
            throw BrokerException.Invalid($"Partitions must be between 1 and {_options.MaxPartitionsPerTopic}.");
        if (request.RetentionMs is <= 0 || request.RetentionBytes is <= 0)
            throw BrokerException.Invalid("Retention limits must be positive.");
        var segmentBytes = request.SegmentBytes ?? _logDefaults.SegmentBytes;
        if (segmentBytes is < MinSegmentBytes or > MaxSegmentBytes)
            throw BrokerException.Invalid($"SegmentBytes must be between {MinSegmentBytes} and {MaxSegmentBytes}.");

        await _admin.WaitAsync();
        try
        {
            if (_topics.ContainsKey(request.Name))
                throw new BrokerException(ErrorKind.Conflict, "topic_exists", $"Topic '{request.Name}' already exists.");

            // Build it elsewhere and rename into place, so a crash cannot leave a half-created topic.
            var staging = Path.Combine(_trashDir, Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(staging);
            Topic.WriteConfig(staging, new TopicConfig(
                request.Partitions, request.Compact, request.RetentionMs, request.RetentionBytes, segmentBytes));
            var directory = Path.Combine(_topicsDir, request.Name);
            Directory.Move(staging, directory);
            FileSync.Directory(_topicsDir);
            var topic = await Topic.OpenAsync(directory, _logDefaults, _time);
            _topics[request.Name] = topic;
            return topic.Describe();
        }
        finally
        {
            _admin.Release();
        }
    }

    public async Task DeleteTopicAsync(string name)
    {
        await _admin.WaitAsync();
        try
        {
            if (!_topics.TryRemove(name, out var topic)) throw BrokerException.UnknownTopic(name);

            // Offsets go first: if a topic of the same name is created later, groups must not resume from the old one.
            await _offsets.ForgetTopicAsync(name);
            await topic.DisposeAsync();
            var trash = Path.Combine(_trashDir, Guid.NewGuid().ToString("N"));
            Directory.Move(Path.Combine(_topicsDir, name), trash);
            FileSync.Directory(_topicsDir);
            Directory.Delete(trash, recursive: true);
        }
        finally
        {
            _admin.Release();
        }
    }

    /// <summary>Appends one batch to one partition. Returns after fsync unless told not to wait.</summary>
    public async Task<AppendResult> ProduceAsync(
        string topicName,
        int partition,
        IReadOnlyList<RecordData> records,
        ProducerStamp? producer = null,
        bool waitForDurable = true,
        CancellationToken ct = default)
    {
        var topic = GetTopic(topicName);
        var log = topic.Partition(partition);
        ValidateBatch(topic, records, producer);
        AppendResult result;
        try
        {
            result = log.Append(records, producer);
            if (result.Duplicate) Metrics.DuplicateBatch();
            else Metrics.Appended(records.Count);
            if (waitForDurable) await log.WaitDurableAsync(result.LastOffset, ct);
        }
        catch (OutOfOrderSequenceException e)
        {
            throw new BrokerException(ErrorKind.Conflict, "out_of_order_sequence", e.Message);
        }
        catch (LogFaultedException e)
        {
            throw new BrokerException(ErrorKind.Unavailable, "partition_faulted", e.Message);
        }
        catch (ObjectDisposedException)
        {
            throw new BrokerException(ErrorKind.Unavailable, "partition_closed", "The partition is shutting down.");
        }

        return result;
    }

    /// <summary>Reads from a partition, waiting up to <paramref name="maxWait"/> when there is nothing new.</summary>
    public async Task<ReadResult> FetchAsync(
        string topicName, int partition, long offset, int maxBytes, TimeSpan maxWait, CancellationToken ct = default)
    {
        var log = GetTopic(topicName).Partition(partition);
        try
        {
            var result = log.Read(offset, maxBytes);
            if (result.NextOffset == offset && maxWait > TimeSpan.Zero)
            {
                using var timeout = new CancellationTokenSource(maxWait, _time);
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, timeout.Token);
                try
                {
                    await log.WaitDurableAsync(offset, linked.Token);
                    result = log.Read(offset, maxBytes);
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                {
                    // Nothing arrived in time: return the empty result.
                }
            }

            Metrics.Fetched(result.Records.Count);
            return result;
        }
        catch (OffsetOutOfRangeException e)
        {
            throw new BrokerException(ErrorKind.Conflict, "offset_out_of_range", e.Message);
        }
        catch (LogFaultedException e)
        {
            throw new BrokerException(ErrorKind.Unavailable, "partition_faulted", e.Message);
        }
        catch (ObjectDisposedException)
        {
            throw new BrokerException(ErrorKind.Unavailable, "partition_closed", "The partition is shutting down.");
        }
    }

    /// <summary>One pass of retention, compaction and group expiry over everything.</summary>
    public async Task RunMaintenanceAsync(Action<string, Exception>? onError = null, CancellationToken ct = default)
    {
        Groups.ExpireMembers();
        await _offsets.RunMaintenanceAsync(ct);
        foreach (var topic in _topics.Values)
        {
            for (var p = 0; p < topic.Partitions.Count; p++)
            {
                try
                {
                    await topic.Partitions[p].RunMaintenanceAsync(ct);
                }
                catch (Exception e) when (e is not OperationCanceledException)
                {
                    // One bad partition must not stop retention for the others.
                    onError?.Invoke($"{topic.Name}/{p}", e);
                }
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var topic in _topics.Values) await topic.DisposeAsync();
        if (_offsets is not null) await _offsets.DisposeAsync();
        await _directoryLock.DisposeAsync();
    }

    private async Task LoadAsync()
    {
        // Whatever is in here was being created or deleted when the broker stopped.
        if (Directory.Exists(_trashDir)) Directory.Delete(_trashDir, recursive: true);
        Directory.CreateDirectory(_trashDir);
        Directory.CreateDirectory(_topicsDir);

        _offsets = OffsetStore.Open(Path.Combine(_options.DataDir, "offsets"), _logDefaults, _time);
        foreach (var directory in Directory.GetDirectories(_topicsDir))
        {
            var topic = await Topic.OpenAsync(directory, _logDefaults, _time);
            _topics[topic.Name] = topic;
            TornBytesRemoved += topic.Partitions.Sum(p => p.TornBytesRemoved);
        }

        Groups = new GroupCoordinator(
            _offsets,
            name => _topics.TryGetValue(name, out var t) ? t.Partitions : null,
            Metrics,
            _time);
    }

    private void ValidateBatch(Topic topic, IReadOnlyList<RecordData> records, ProducerStamp? producer)
    {
        if (records.Count == 0) throw BrokerException.Invalid("A batch needs at least one record.");
        if (records.Count > _options.MaxRecordsPerBatch)
            throw BrokerException.Invalid($"A batch holds at most {_options.MaxRecordsPerBatch} records.");
        if (producer is { } p && (p.ProducerId < 0 || p.BaseSequence < 0 || p.BaseSequence > int.MaxValue - records.Count))
            throw BrokerException.Invalid("ProducerId and BaseSequence must be non-negative and must not overflow.");

        long total = 0;
        foreach (var r in records)
        {
            if (topic.Config.Compact && r.Key is null)
                throw BrokerException.Invalid($"Topic '{topic.Name}' is compacted, so every record needs a key.");
            var size = (long)(r.Key?.Length ?? 0) + (r.Value?.Length ?? 0)
                + (r.Headers?.Sum(h => (long)h.Name.Length + h.Value.Length) ?? 0);
            if (size > _options.MaxRecordBytes)
                throw BrokerException.Invalid($"A record of {size} bytes exceeds the {_options.MaxRecordBytes} byte limit.");
            total += size;
        }

        if (total > BatchCodec.MaxBatchBytes / 2)
            throw BrokerException.Invalid($"A batch holds at most {BatchCodec.MaxBatchBytes / 2} bytes of data.");
    }
}
