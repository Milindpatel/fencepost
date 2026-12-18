namespace Fencepost.Contracts;

/// <summary>Topic settings. Omitted values take the broker's defaults.</summary>
public sealed record CreateTopicRequest(
    string Name,
    int Partitions = 1,
    bool Compact = false,
    long? RetentionMs = null,
    long? RetentionBytes = null,
    long? SegmentBytes = null);

public sealed record PartitionInfo(
    int Partition, long LogStartOffset, long HighWatermark, int Segments, long SizeBytes, bool Faulted);

public sealed record TopicInfo(
    string Name,
    int PartitionCount,
    bool Compact,
    long? RetentionMs,
    long? RetentionBytes,
    long SegmentBytes,
    IReadOnlyList<PartitionInfo> Partitions);

/// <param name="Value">
/// Must be present. An explicit null is a tombstone: compaction eventually removes the key.
/// </param>
/// <param name="Key">Records with the same key go to the same partition, in order.</param>
public sealed record ProduceRecord(
    string? Value, string? Key = null, IReadOnlyDictionary<string, string>? Headers = null);

/// <param name="Records">The batch, appended atomically to one partition.</param>
/// <param name="ProducerId">Set together with <paramref name="BaseSequence"/> to make retries safe.</param>
/// <param name="BaseSequence">Sequence number of the first record; the next batch continues from the last.</param>
/// <param name="Encoding">How keys and values are represented in JSON: "utf8" or "base64".</param>
public sealed record ProduceRequest(
    IReadOnlyList<ProduceRecord> Records,
    long? ProducerId = null,
    int? BaseSequence = null,
    string Encoding = "utf8");

public sealed record ProduceResult(int Partition, long BaseOffset, long LastOffset, bool Duplicate);

public sealed record ProduceResponse(IReadOnlyList<ProduceResult> Results);

public sealed record FetchedRecord(
    long Offset, long TimestampMs, string? Key, string? Value, IReadOnlyDictionary<string, string>? Headers);

public sealed record FetchResponse(
    string Topic,
    int Partition,
    long NextOffset,
    long LogStartOffset,
    long HighWatermark,
    IReadOnlyList<FetchedRecord> Records);

public sealed record OffsetResponse(string Topic, int Partition, long Offset);

public sealed record TopicPartition(string Topic, int Partition) : IComparable<TopicPartition>
{
    public int CompareTo(TopicPartition? other)
    {
        if (other is null) return 1;
        var byTopic = string.CompareOrdinal(Topic, other.Topic);
        return byTopic != 0 ? byTopic : Partition.CompareTo(other.Partition);
    }
}

/// <param name="Topics">Topics this member wants to consume.</param>
/// <param name="MemberId">Omit to join. Afterwards, the id from the first response.</param>
/// <param name="Owned">
/// Partitions the member is still working on. Leaving out a partition that was taken away confirms it has been
/// given up, which lets the broker hand it to its next owner.
/// </param>
public sealed record HeartbeatRequest(
    IReadOnlyList<string> Topics,
    string? MemberId = null,
    IReadOnlyList<TopicPartition>? Owned = null,
    int SessionTimeoutMs = 15_000);

public sealed record AssignedPartition(string Topic, int Partition, long? CommittedOffset);

public sealed record HeartbeatResponse(
    string MemberId, int Epoch, int HeartbeatIntervalMs, IReadOnlyList<AssignedPartition> Assignment);

public sealed record LeaveRequest(string MemberId);

/// <param name="Offset">The next offset to read, i.e. last processed offset + 1.</param>
public sealed record OffsetCommit(string Topic, int Partition, long Offset);

public sealed record CommitRequest(string MemberId, IReadOnlyList<OffsetCommit> Offsets);

public sealed record ResetOffsetsRequest(IReadOnlyList<OffsetCommit> Offsets);

public sealed record GroupMember(string MemberId, IReadOnlyList<string> Topics, IReadOnlyList<TopicPartition> Owned);

public sealed record GroupPartition(
    string Topic, int Partition, long? CommittedOffset, long HighWatermark, long Lag, string? Owner);

public sealed record GroupInfo(
    string Name, int Epoch, long TotalLag, IReadOnlyList<GroupMember> Members, IReadOnlyList<GroupPartition> Partitions);
