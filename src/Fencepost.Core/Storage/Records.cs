namespace Fencepost.Core.Storage;

public readonly record struct RecordHeader(string Name, string Value);

/// <summary>A record as handed to the log, before it has an offset. A null value is a tombstone.</summary>
public sealed record RecordData(byte[]? Key, byte[]? Value, IReadOnlyList<RecordHeader>? Headers = null);

/// <summary>A record read back from the log.</summary>
public sealed record LogRecord(
    long Offset,
    long TimestampMs,
    byte[]? Key,
    byte[]? Value,
    IReadOnlyList<RecordHeader> Headers);

/// <summary>Identifies a producer batch so that a retry can be recognised.</summary>
public readonly record struct ProducerStamp(long ProducerId, int BaseSequence);

public readonly record struct AppendResult(long BaseOffset, long LastOffset, bool Duplicate);

/// <param name="Records">Records at or after the requested offset. May be empty.</param>
/// <param name="NextOffset">
/// Where to read next. Not always last record + 1: compaction leaves gaps that a reader must be able to step over.
/// </param>
public sealed record ReadResult(
    IReadOnlyList<LogRecord> Records,
    long NextOffset,
    long LogStartOffset,
    long HighWatermark);

public sealed class CorruptLogException(string message) : Exception(message);

/// <summary>The log hit an I/O error on fsync and no longer accepts writes.</summary>
public sealed class LogFaultedException(string message, Exception inner) : Exception(message, inner);

public sealed class OffsetOutOfRangeException(long offset, long start, long end)
    : Exception($"Offset {offset} is outside the readable range [{start}, {end}].")
{
    public long Start { get; } = start;
    public long End { get; } = end;
}

public sealed class OutOfOrderSequenceException(string message) : Exception(message);
