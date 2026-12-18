using System.Diagnostics;
using Microsoft.Win32.SafeHandles;

namespace Fencepost.Core.Storage;

public sealed record LogOptions
{
    public long SegmentBytes { get; init; } = 64 * 1024 * 1024;
    public int IndexIntervalBytes { get; init; } = 4096;
    public bool Compact { get; init; }
    public long? RetentionMs { get; init; }
    public long? RetentionBytes { get; init; }
    public long TombstoneRetentionMs { get; init; } = 24 * 60 * 60 * 1000;
    public long ProducerExpiryMs { get; init; } = 7L * 24 * 60 * 60 * 1000;

    /// <summary>Replaceable so tests can delay or fail an fsync.</summary>
    public Action<SafeFileHandle> Fsync { get; init; } = RandomAccess.FlushToDisk;

    /// <summary>Called after each fsync with its duration.</summary>
    public Action<TimeSpan>? OnFsync { get; init; }
}

public sealed record MaintenanceResult(int SegmentsDeleted, int SegmentsCompacted, long BytesReclaimed);

/// <summary>
/// A durable, append-only, segmented log.
/// <para>
/// The central rule: readers never see a record that a crash could take back. The high watermark only moves
/// after an fsync, and one background loop does all fsyncs, so concurrent appends share them (group commit).
/// </para>
/// </summary>
public sealed class CommitLog : IAsyncDisposable
{
    private readonly string _directory;
    private readonly LogOptions _options;
    private readonly TimeProvider _time;
    private readonly Lock _writeLock = new();
    private readonly SemaphoreSlim _flushSignal = new(0, 1);
    private readonly SemaphoreSlim _maintenance = new(1, 1);
    private readonly CancellationTokenSource _stopping = new();
    private readonly ProducerTable _producers = new();
    private readonly Task _flushLoop;

    /// <summary>Copy-on-write, so readers can take a consistent snapshot without a lock.</summary>
    private volatile LogSegment[] _segments;
    private volatile Exception? _fault;
    private volatile TaskCompletionSource _advanced = NewPulse();
    private long _highWatermark;
    private long _nextOffset;
    private long _lastTimestampMs;
    private long _compactedUpTo;

    private CommitLog(string directory, LogOptions options, TimeProvider time, LogSegment[] segments, long tornBytes)
    {
        _directory = directory;
        _options = options;
        _time = time;
        _segments = segments;
        TornBytesRemoved = tornBytes;
        foreach (var segment in segments)
        {
            foreach (var batch in segment.Producers.All) _producers.Observe(batch);
            _lastTimestampMs = Math.Max(_lastTimestampMs, segment.LastTimestampMs);
        }

        _nextOffset = segments[^1].NextOffset;
        _highWatermark = _nextOffset;
        _flushLoop = Task.Run(FlushLoopAsync);
    }

    public long TornBytesRemoved { get; }
    public long HighWatermark => Volatile.Read(ref _highWatermark);
    public long LogStartOffset => _segments[0].BaseOffset;
    public int SegmentCount => _segments.Length;
    public long SizeBytes => _segments.Sum(s => s.Length);
    public bool IsFaulted => _fault is not null;

    public static CommitLog Open(string directory, LogOptions options, TimeProvider? time = null)
    {
        Directory.CreateDirectory(directory);
        foreach (var leftover in Directory.GetFiles(directory, "*.cleaned").Concat(Directory.GetFiles(directory, "*.tmp")))
            File.Delete(leftover);

        var paths = Directory.GetFiles(directory, "*.log").Order(StringComparer.Ordinal).ToArray();
        var segments = new List<LogSegment>();
        long torn = 0;
        try
        {
            if (paths.Length == 0)
            {
                segments.Add(LogSegment.Create(directory, 0, options.IndexIntervalBytes));
            }
            else
            {
                foreach (var path in paths[..^1]) segments.Add(LogSegment.OpenSealed(path, options.IndexIntervalBytes));
                (var active, torn) = LogSegment.OpenActive(paths[^1], options.IndexIntervalBytes);
                segments.Add(active);

                // After a process crash the tail may be in the page cache only. Everything recovered is about
                // to become readable, so it has to be durable first.
                options.Fsync(active.Handle);
            }

            FileSync.Directory(directory);
            return new CommitLog(directory, options, time ?? TimeProvider.System, [.. segments], torn);
        }
        catch
        {
            segments.ForEach(s => s.Dispose());
            throw;
        }
    }

    /// <summary>
    /// Writes a batch and returns its offsets. It is not yet durable or visible to readers: await
    /// <see cref="WaitDurableAsync"/> for that.
    /// </summary>
    public AppendResult Append(IReadOnlyList<RecordData> records, ProducerStamp? producer = null)
    {
        if (records.Count == 0) throw new ArgumentException("A batch needs at least one record.", nameof(records));
        if (_options.Compact && records.Any(r => r.Key is null))
            throw new ArgumentException("Records in a compacted log need a key.", nameof(records));

        var batch = BatchCodec.Encode(records, producer);
        AppendResult result;
        lock (_writeLock)
        {
            ThrowIfFaulted();
            ObjectDisposedException.ThrowIf(_stopping.IsCancellationRequested, this);
            if (producer is { } stamp && _producers.FindDuplicate(stamp, records.Count) is { } original)
                return new AppendResult(original.BaseOffset, original.BaseOffset + records.Count - 1, Duplicate: true);

            var active = _segments[^1];
            if (active.Length > 0 && active.Length + batch.Length > _options.SegmentBytes) active = Roll(active);

            // Never let timestamps go backwards, or lookups by time stop being a binary search.
            _lastTimestampMs = Math.Max(_lastTimestampMs, NowMs());
            BatchCodec.Stamp(batch, _nextOffset, _lastTimestampMs);
            BatchCodec.TryReadHeader(batch, out var header);
            active.Append(batch, header);
            _producers.Observe(new ProducerBatch(
                header.ProducerId, header.BaseSequence, header.LastSequence, header.BaseOffset, header.TimestampMs));
            result = new AppendResult(_nextOffset, header.LastOffset, Duplicate: false);
            _nextOffset = header.LastOffset + 1;
        }

        SignalFlush();
        return result;
    }

    /// <summary>Completes once the record at <paramref name="offset"/> would survive a power cut.</summary>
    public async Task WaitDurableAsync(long offset, CancellationToken ct = default)
    {
        while (true)
        {
            var pulse = _advanced.Task;
            if (HighWatermark > offset) return;
            ThrowIfFaulted();
            ObjectDisposedException.ThrowIf(_flushLoop.IsCompleted, this);
            await pulse.WaitAsync(ct);
        }
    }

    public async Task<AppendResult> AppendDurableAsync(
        IReadOnlyList<RecordData> records, ProducerStamp? producer = null, CancellationToken ct = default)
    {
        var result = Append(records, producer);
        await WaitDurableAsync(result.LastOffset, ct);
        return result;
    }

    public ReadResult Read(long offset, int maxBytes = 1024 * 1024) =>
        RetryIfSegmentClosed(() => ReadOnce(offset, maxBytes));

    /// <summary>First offset appended at or after the timestamp; the high watermark if there is none.</summary>
    public long OffsetForTimestamp(long timestampMs) => RetryIfSegmentClosed(() =>
    {
        var end = HighWatermark;
        foreach (var segment in _segments)
            if (segment.OffsetForTimestamp(timestampMs) is { } found)
                return Math.Min(found, end);
        return end;
    });

    /// <summary>Applies retention, then compaction if enabled. Safe to run while the log is in use.</summary>
    public async Task<MaintenanceResult> RunMaintenanceAsync(CancellationToken ct = default)
    {
        await _maintenance.WaitAsync(ct);
        try
        {
            RollIfExpired();
            var (deleted, freed) = ApplyRetention();
            var (compacted, saved) = _options.Compact ? Compact(ct) : (0, 0);
            lock (_writeLock) _producers.ExpireBefore(NowMs() - _options.ProducerExpiryMs);
            return new MaintenanceResult(deleted, compacted, freed + saved);
        }
        finally
        {
            _maintenance.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        lock (_writeLock)
        {
            if (_stopping.IsCancellationRequested) return;
            _stopping.Cancel();
        }

        await _maintenance.WaitAsync();
        await _flushLoop;
        _advanced.TrySetResult();
        foreach (var segment in _segments) segment.Dispose();
    }

    /// <summary>
    /// Retention or compaction may close a file while it is being read. The next snapshot has the replacement,
    /// or a later start offset, in which case the retry reports <see cref="OffsetOutOfRangeException"/>.
    /// </summary>
    private T RetryIfSegmentClosed<T>(Func<T> read)
    {
        while (true)
        {
            try
            {
                return read();
            }
            catch (ObjectDisposedException) when (!_stopping.IsCancellationRequested)
            {
            }
        }
    }

    private ReadResult ReadOnce(long offset, int maxBytes)
    {
        // Watermark before segments: a segment list taken later always covers it.
        var end = HighWatermark;
        var segments = _segments;
        var start = segments[0].BaseOffset;
        if (offset < start || offset > end) throw new OffsetOutOfRangeException(offset, start, end);

        var records = new List<LogRecord>();
        var next = offset;
        var bytes = 0;
        var index = Array.FindLastIndex(segments, s => s.BaseOffset <= offset);
        for (; index < segments.Length && next < end; index++)
        {
            foreach (var (header, batch) in segments[index].ReadBatches(next, end))
            {
                if (bytes > 0 && bytes + header.TotalLength > maxBytes)
                    return new ReadResult(records, next, start, end);
                foreach (var record in BatchCodec.DecodeRecords(header, batch.Span))
                    if (record.Offset >= offset)
                        records.Add(record);
                bytes += header.TotalLength;
                next = header.LastOffset + 1;
            }

            // Compaction may have emptied the tail of this segment.
            if (index + 1 < segments.Length) next = Math.Max(next, segments[index + 1].BaseOffset);
        }

        return new ReadResult(records, Math.Min(next, end), start, end);
    }

    private LogSegment Roll(LogSegment active)
    {
        try
        {
            _options.Fsync(active.Handle);
            active.WriteSummary();
            var next = LogSegment.Create(_directory, _nextOffset, _options.IndexIntervalBytes);
            FileSync.Directory(_directory);
            _segments = [.. _segments, next];
            return next;
        }
        catch (Exception e)
        {
            Fail(e);
            throw new LogFaultedException("Rolling to a new segment failed.", e);
        }
    }

    private async Task FlushLoopAsync()
    {
        while (_fault is null)
        {
            try
            {
                await _flushSignal.WaitAsync(_stopping.Token);
            }
            catch (OperationCanceledException)
            {
                FlushOnce();
                return;
            }

            FlushOnce();
        }
    }

    private void FlushOnce()
    {
        LogSegment active;
        long target;
        lock (_writeLock)
        {
            active = _segments[^1];
            target = _nextOffset;
        }

        if (target == HighWatermark || _fault is not null) return;
        var started = Stopwatch.GetTimestamp();
        try
        {
            _options.Fsync(active.Handle);
        }
        catch (ObjectDisposedException)
        {
            // The segment was rolled (which fsyncs it) and then deleted by retention.
        }
        catch (Exception e)
        {
            // The kernel may drop dirty pages after a failed fsync and report success next time, so
            // retrying could acknowledge lost data. Stop accepting writes; recovery happens on restart.
            Fail(e);
            return;
        }

        _options.OnFsync?.Invoke(Stopwatch.GetElapsedTime(started));
        Volatile.Write(ref _highWatermark, target);
        Pulse();
    }

    private void Fail(Exception e)
    {
        _fault = e;
        Pulse();
    }

    private void Pulse() => Interlocked.Exchange(ref _advanced, NewPulse()).TrySetResult();

    private void SignalFlush()
    {
        try
        {
            _flushSignal.Release();
        }
        catch (SemaphoreFullException)
        {
            // A flush is already pending and will cover this append.
        }
    }

    private void RollIfExpired()
    {
        if (_options.RetentionMs is not { } retention) return;
        lock (_writeLock)
        {
            var active = _segments[^1];
            if (active.Length > 0 && active.LastTimestampMs < NowMs() - retention && _fault is null) Roll(active);
        }
    }

    private (int Deleted, long Bytes) ApplyRetention()
    {
        var segments = _segments;
        var total = segments.Sum(s => s.Length);
        var cutoff = NowMs() - _options.RetentionMs;
        var count = 0;
        long freed = 0;

        // Only a prefix may go, and never past what readers have been promised is durable.
        foreach (var segment in segments[..^1])
        {
            var tooOld = segment.LastTimestampMs < cutoff;
            var tooBig = _options.RetentionBytes is { } limit && total - freed > limit;
            if (!(tooOld || tooBig) || segment.NextOffset > HighWatermark) break;
            freed += segment.Length;
            count++;
        }

        if (count == 0) return (0, 0);
        lock (_writeLock) _segments = _segments[count..];
        foreach (var segment in segments[..count]) segment.Delete();
        FileSync.Directory(_directory);
        return (count, freed);
    }

    private (int Compacted, long Bytes) Compact(CancellationToken ct)
    {
        var sealedSegments = _segments[..^1];
        var expiredTombstone = NowMs() - _options.TombstoneRetentionMs;
        if (sealedSegments.Length == 0) return (0, 0);
        var dirtyEnd = sealedSegments[^1].NextOffset;
        if (dirtyEnd == _compactedUpTo) return (0, 0);

        // A record may only be superseded by one that is itself durable. Otherwise a crash could lose the new
        // value after we had already deleted the old one.
        var end = HighWatermark;
        var latest = new Dictionary<byte[], long>(ByteArrayComparer.Instance);
        foreach (var segment in _segments)
            foreach (var (header, bytes) in segment.ReadBatches(segment.BaseOffset, end))
                foreach (var record in BatchCodec.DecodeRecords(header, bytes.Span))
                    latest[record.Key!] = record.Offset;

        // Oldest first: a tombstone must not vanish before the values it hides.
        var compacted = 0;
        long saved = 0;
        foreach (var segment in sealedSegments)
        {
            ct.ThrowIfCancellationRequested();
            if (segment.NextOffset > end) break;
            var before = segment.Length;
            if (CompactSegment(segment, latest, expiredTombstone) is not { } replacement) continue;
            lock (_writeLock)
                _segments = [.. _segments.Select(s => ReferenceEquals(s, segment) ? replacement : s)];
            segment.Dispose();
            compacted++;
            saved += before - replacement.Length;
        }

        _compactedUpTo = dirtyEnd;
        return (compacted, saved);
    }

    private LogSegment? CompactSegment(LogSegment segment, Dictionary<byte[], long> latest, long expiredTombstone)
    {
        var cleanedPath = segment.Path + ".cleaned";
        var changed = false;
        using (var output = File.OpenHandle(cleanedPath, FileMode.Create, FileAccess.Write))
        {
            long position = 0;
            foreach (var (header, bytes) in segment.ReadBatches(segment.BaseOffset, long.MaxValue))
            {
                var survivors = BatchCodec.DecodeRecords(header, bytes.Span)
                    .Where(r => latest[r.Key!] == r.Offset && (r.Value is not null || r.TimestampMs >= expiredTombstone))
                    .ToList();
                if (survivors.Count == header.RecordCount)
                {
                    RandomAccess.Write(output, bytes.Span, position);
                    position += bytes.Length;
                    continue;
                }

                changed = true;

                // Keep an empty header if it is needed to recognise a producer's retry after a restart.
                if (survivors.Count == 0 && !segment.Producers.Remembers(header.ProducerId, header.BaseOffset)) continue;
                var rewritten = BatchCodec.Rewrite(header, survivors);
                RandomAccess.Write(output, rewritten, position);
                position += rewritten.Length;
            }

            if (changed) RandomAccess.FlushToDisk(output);
        }

        if (changed) return segment.ReplaceWith(cleanedPath);
        File.Delete(cleanedPath);
        return null;
    }

    private void ThrowIfFaulted()
    {
        if (_fault is { } e) throw new LogFaultedException("The log stopped accepting writes after an I/O error.", e);
    }

    private long NowMs() => _time.GetUtcNow().ToUnixTimeMilliseconds();

    private static TaskCompletionSource NewPulse() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class ByteArrayComparer : IEqualityComparer<byte[]>
    {
        public static readonly ByteArrayComparer Instance = new();

        public bool Equals(byte[]? x, byte[]? y) => x.AsSpan().SequenceEqual(y);

        public int GetHashCode(byte[] obj)
        {
            var hash = new HashCode();
            hash.AddBytes(obj);
            return hash.ToHashCode();
        }
    }
}
