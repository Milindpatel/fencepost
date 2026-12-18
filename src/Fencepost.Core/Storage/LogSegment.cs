using System.Buffers;
using System.Buffers.Binary;
using Microsoft.Win32.SafeHandles;

namespace Fencepost.Core.Storage;

/// <summary>
/// One append-only file plus a sparse in-memory index. Writes are serialised by the owning log;
/// reads are positional and need no lock.
/// </summary>
internal sealed class LogSegment : IDisposable
{
    private readonly record struct IndexEntry(long Offset, long TimestampMs, long Position);

    private readonly int _indexInterval;
    private readonly ProducerTable _producers = new();
    private readonly Lock _indexLock = new();
    private readonly List<IndexEntry> _index = [];
    private long _lastIndexedPosition = long.MinValue / 2;
    private long _length;
    private long _nextOffset;

    private LogSegment(string path, long baseOffset, SafeFileHandle handle, int indexInterval)
    {
        Path = path;
        BaseOffset = baseOffset;
        Handle = handle;
        _indexInterval = indexInterval;
        _nextOffset = baseOffset;
    }

    public string Path { get; }
    public long BaseOffset { get; }
    public SafeFileHandle Handle { get; }
    public long Length => Volatile.Read(ref _length);
    public long NextOffset => Volatile.Read(ref _nextOffset);
    public long FirstTimestampMs { get; private set; } = -1;
    public long LastTimestampMs { get; private set; } = -1;
    public ProducerTable Producers => _producers;

    public static string FileName(long baseOffset) => $"{baseOffset:D20}.log";

    private static string SummaryPath(string logPath) => System.IO.Path.ChangeExtension(logPath, ".idx");

    public static LogSegment Create(string directory, long baseOffset, int indexInterval)
    {
        var path = System.IO.Path.Combine(directory, FileName(baseOffset));
        var handle = File.OpenHandle(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Read | FileShare.Delete);
        return new LogSegment(path, baseOffset, handle, indexInterval);
    }

    /// <summary>
    /// Opens a segment that will never be written again. It was fsynced before its successor was created,
    /// so a bad checksum here is real corruption, not a torn write, and must not be silently dropped.
    /// </summary>
    public static LogSegment OpenSealed(string path, int indexInterval)
    {
        var segment = OpenFile(path, FileAccess.Read, indexInterval);
        if (segment.TryLoadSummary()) return segment;
        var fileLength = RandomAccess.GetLength(segment.Handle);
        segment.Scan();
        if (segment.Length != fileLength)
        {
            segment.Dispose();
            throw new CorruptLogException(
                $"Sealed segment {path} is corrupt at byte {segment.Length} of {fileLength}. Run 'fencepost verify' for details.");
        }

        segment.WriteSummary();
        return segment;
    }

    /// <summary>
    /// Opens the newest segment, cutting off anything after the last intact batch. The removed bytes are
    /// kept in a .torn file. Returns how many bytes were removed.
    /// </summary>
    public static (LogSegment Segment, long TornBytes) OpenActive(string path, int indexInterval)
    {
        var segment = OpenFile(path, FileAccess.ReadWrite, indexInterval);
        File.Delete(SummaryPath(path));
        segment.Scan();
        var torn = RandomAccess.GetLength(segment.Handle) - segment.Length;
        if (torn > 0)
        {
            using (var source = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
            using (var target = File.Create($"{path}.{segment.Length}.torn"))
            {
                source.Seek(segment.Length, SeekOrigin.Begin);
                source.CopyTo(target);
            }

            RandomAccess.SetLength(segment.Handle, segment.Length);
        }

        return (segment, torn);
    }

    public void Append(ReadOnlySpan<byte> batch, in BatchHeader header)
    {
        var position = _length;
        RandomAccess.Write(Handle, batch, position);
        Track(header, position);
    }

    /// <summary>Writes the sidecar that lets the next open skip scanning this segment.</summary>
    public void WriteSummary()
    {
        var buffer = new MemoryStream();
        using (var w = new BinaryWriter(buffer, System.Text.Encoding.UTF8, leaveOpen: true))
        {
            w.Write(Length);
            w.Write(NextOffset);
            w.Write(FirstTimestampMs);
            w.Write(LastTimestampMs);
            w.Write(_index.Count);
            foreach (var e in _index)
            {
                w.Write(e.Offset);
                w.Write(e.TimestampMs);
                w.Write(e.Position);
            }

            var batches = _producers.All.ToList();
            w.Write(batches.Count);
            foreach (var b in batches)
            {
                w.Write(b.ProducerId);
                w.Write(b.BaseSequence);
                w.Write(b.LastSequence);
                w.Write(b.BaseOffset);
                w.Write(b.TimestampMs);
            }
        }

        var payload = buffer.ToArray();
        var file = new byte[payload.Length + 4];
        payload.CopyTo(file, 0);
        BinaryPrimitives.WriteUInt32LittleEndian(file.AsSpan(payload.Length), BatchCodec.Crc32C(payload));
        FileSync.WriteAtomically(SummaryPath(Path), file);
    }

    /// <summary>
    /// Yields intact batches starting with the one containing <paramref name="fromOffset"/>, stopping at
    /// <paramref name="endOffset"/>. Throws if a batch that should be readable fails its checksum.
    /// </summary>
    public IEnumerable<(BatchHeader Header, ReadOnlyMemory<byte> Bytes)> ReadBatches(long fromOffset, long endOffset)
    {
        var position = PositionFor(fromOffset);
        var end = Length;
        var headerBytes = new byte[BatchCodec.HeaderSize];
        while (position + BatchCodec.HeaderSize <= end)
        {
            ReadExactly(headerBytes, position);
            if (!BatchCodec.TryReadHeader(headerBytes, out var header) || position + header.TotalLength > end)
                throw new CorruptLogException($"Unreadable batch at byte {position} of {Path}.");
            if (header.BaseOffset >= endOffset) yield break;
            if (header.LastOffset >= fromOffset)
            {
                var bytes = new byte[header.TotalLength];
                ReadExactly(bytes, position);
                if (!BatchCodec.HasValidChecksum(header, bytes))
                    throw new CorruptLogException($"Checksum mismatch at byte {position} of {Path}.");
                yield return (header, bytes);
            }

            position += header.TotalLength;
        }
    }

    /// <summary>First offset whose batch was appended at or after the timestamp, or null.</summary>
    public long? OffsetForTimestamp(long timestampMs)
    {
        if (LastTimestampMs < timestampMs) return null;
        long from;
        lock (_indexLock)
        {
            var i = _index.FindLastIndex(e => e.TimestampMs < timestampMs);
            from = i < 0 ? BaseOffset : _index[i].Offset;
        }

        foreach (var (header, _) in ReadBatches(from, long.MaxValue))
            if (header.TimestampMs >= timestampMs)
                return header.BaseOffset;
        return null;
    }

    /// <summary>
    /// Atomically replaces this segment's file with a compacted one. The summary goes first: if we crash
    /// in between, it is rebuilt rather than describing the wrong file.
    /// </summary>
    public LogSegment ReplaceWith(string cleanedPath)
    {
        File.Delete(SummaryPath(Path));
        FileSync.Directory(System.IO.Path.GetDirectoryName(Path)!);
        File.Move(cleanedPath, Path, overwrite: true);
        FileSync.Directory(System.IO.Path.GetDirectoryName(Path)!);
        return OpenSealed(Path, _indexInterval);
    }

    public void Delete()
    {
        File.Delete(Path);
        File.Delete(SummaryPath(Path));
        Dispose();
    }

    public void Dispose() => Handle.Dispose();

    private static LogSegment OpenFile(string path, FileAccess access, int indexInterval)
    {
        var baseOffset = long.Parse(System.IO.Path.GetFileNameWithoutExtension(path));
        var handle = File.OpenHandle(path, FileMode.Open, access, FileShare.ReadWrite | FileShare.Delete);
        return new LogSegment(path, baseOffset, handle, indexInterval);
    }

    /// <summary>Walks the file from the start, tracking every intact batch and stopping at the first bad one.</summary>
    private void Scan()
    {
        var fileLength = RandomAccess.GetLength(Handle);
        var headerBytes = new byte[BatchCodec.HeaderSize];
        while (_length + BatchCodec.HeaderSize <= fileLength)
        {
            ReadExactly(headerBytes, _length);
            if (!BatchCodec.TryReadHeader(headerBytes, out var header)
                || _length + header.TotalLength > fileLength
                || header.BaseOffset < _nextOffset)
                return;

            var bytes = ArrayPool<byte>.Shared.Rent(header.TotalLength);
            try
            {
                ReadExactly(bytes.AsSpan(0, header.TotalLength), _length);
                if (!BatchCodec.HasValidChecksum(header, bytes)) return;
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(bytes);
            }

            Track(header, _length);
        }
    }

    private void Track(in BatchHeader header, long position)
    {
        if (position - _lastIndexedPosition >= _indexInterval)
        {
            lock (_indexLock) _index.Add(new IndexEntry(header.BaseOffset, header.TimestampMs, position));
            _lastIndexedPosition = position;
        }

        _producers.Observe(new ProducerBatch(
            header.ProducerId, header.BaseSequence, header.LastSequence, header.BaseOffset, header.TimestampMs));
        if (FirstTimestampMs < 0) FirstTimestampMs = header.TimestampMs;
        LastTimestampMs = header.TimestampMs;
        Volatile.Write(ref _length, position + header.TotalLength);
        Volatile.Write(ref _nextOffset, header.LastOffset + 1);
    }

    private long PositionFor(long offset)
    {
        lock (_indexLock)
        {
            int lo = 0, hi = _index.Count - 1, found = -1;
            while (lo <= hi)
            {
                var mid = (lo + hi) >>> 1;
                if (_index[mid].Offset <= offset)
                {
                    found = mid;
                    lo = mid + 1;
                }
                else
                {
                    hi = mid - 1;
                }
            }

            return found < 0 ? 0 : _index[found].Position;
        }
    }

    private bool TryLoadSummary()
    {
        var path = SummaryPath(Path);
        if (!File.Exists(path)) return false;
        var file = File.ReadAllBytes(path);
        if (file.Length < 4) return false;
        var payload = file.AsSpan(0, file.Length - 4);
        if (BinaryPrimitives.ReadUInt32LittleEndian(file.AsSpan(payload.Length)) != BatchCodec.Crc32C(payload))
            return false;

        using var r = new BinaryReader(new MemoryStream(file, 0, payload.Length));
        var length = r.ReadInt64();
        if (length != RandomAccess.GetLength(Handle)) return false;
        _length = length;
        _nextOffset = r.ReadInt64();
        FirstTimestampMs = r.ReadInt64();
        LastTimestampMs = r.ReadInt64();
        for (var n = r.ReadInt32(); n > 0; n--)
            _index.Add(new IndexEntry(r.ReadInt64(), r.ReadInt64(), r.ReadInt64()));
        for (var n = r.ReadInt32(); n > 0; n--)
            _producers.Observe(new ProducerBatch(
                r.ReadInt64(), r.ReadInt32(), r.ReadInt32(), r.ReadInt64(), r.ReadInt64()));
        return true;
    }

    private void ReadExactly(Span<byte> buffer, long position)
    {
        while (!buffer.IsEmpty)
        {
            var read = RandomAccess.Read(Handle, buffer, position);
            if (read == 0) throw new CorruptLogException($"Unexpected end of {Path} at byte {position}.");
            buffer = buffer[read..];
            position += read;
        }
    }
}
