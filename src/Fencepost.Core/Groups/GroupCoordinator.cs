using System.Collections.Concurrent;
using Fencepost.Contracts;
using Fencepost.Core.Brokering;
using Fencepost.Core.Storage;

namespace Fencepost.Core.Groups;

/// <summary>
/// Consumer groups with incremental, server-side rebalancing (the idea behind Kafka's KIP-848).
/// <para>
/// The coordinator keeps a <em>target</em> assignment and, separately, which partitions each member currently
/// <em>holds</em>. A partition moves in two steps: its holder is told to stop and confirms by no longer listing
/// it as owned; only then is it granted to the new member. Members whose partitions do not move never pause,
/// and no partition ever has two live owners.
/// </para>
/// </summary>
public sealed class GroupCoordinator(
    OffsetStore offsets,
    Func<string, IReadOnlyList<CommitLog>?> partitionsOf,
    BrokerMetrics metrics,
    TimeProvider time)
{
    public const int MinSessionTimeoutMs = 1_000;
    public const int MaxSessionTimeoutMs = 300_000;

    private readonly ConcurrentDictionary<string, Group> _groups = new(StringComparer.Ordinal);

    public HeartbeatResponse Heartbeat(string groupName, HeartbeatRequest request)
    {
        if (!Topic.IsValidName(groupName)) throw BrokerException.Invalid("Invalid group name.");
        if (request.Topics is not { Count: > 0 }) throw BrokerException.Invalid("Subscribe to at least one topic.");
        if (request.SessionTimeoutMs is < MinSessionTimeoutMs or > MaxSessionTimeoutMs)
            throw BrokerException.Invalid(
                $"SessionTimeoutMs must be between {MinSessionTimeoutMs} and {MaxSessionTimeoutMs}.");
        foreach (var topic in request.Topics)
            if (partitionsOf(topic) is null)
                throw BrokerException.UnknownTopic(topic);

        var group = _groups.GetOrAdd(groupName, _ => new Group());
        lock (group)
        {
            RemoveExpired(group);
            Member member;
            if (request.MemberId is null)
            {
                member = new Member(Guid.NewGuid().ToString("N"));
                group.Members.Add(member.Id, member);
            }
            else if (!group.Members.TryGetValue(request.MemberId, out member!))
            {
                // It was expired, so its partitions may already belong to someone else.
                throw UnknownMember(request.MemberId);
            }

            member.Topics = request.Topics.ToHashSet(StringComparer.Ordinal);
            member.SessionTimeoutMs = request.SessionTimeoutMs;
            member.LastSeen = time.GetTimestamp();
            Retarget(group);

            // Release what the member has confirmed it stopped working on.
            var owned = (request.Owned ?? []).ToHashSet();
            member.Held.RemoveWhere(p => !member.Target.Contains(p) && !owned.Contains(p));

            // Grant what is now free.
            foreach (var p in member.Target)
                if (!member.Held.Contains(p) && group.HolderOf(p) is null)
                    member.Held.Add(p);

            return new HeartbeatResponse(
                member.Id,
                group.Epoch,
                Math.Max(250, member.SessionTimeoutMs / 5),
                [.. member.Held.Where(member.Target.Contains).Order().Select(p =>
                    new AssignedPartition(p.Topic, p.Partition, offsets.Get(groupName, p)))]);
        }
    }

    /// <summary>Removes a member immediately instead of waiting for its session to time out.</summary>
    public void Leave(string groupName, string memberId)
    {
        if (!_groups.TryGetValue(groupName, out var group)) throw UnknownMember(memberId);
        lock (group)
        {
            if (!group.Members.Remove(memberId)) throw UnknownMember(memberId);
            Retarget(group);
        }
    }

    /// <summary>Commits offsets for partitions the member holds. Former owners are rejected.</summary>
    public Task CommitAsync(string groupName, CommitRequest request)
    {
        ValidateOffsets(request.Offsets);
        if (!_groups.TryGetValue(groupName, out var group)) throw UnknownMember(request.MemberId);
        lock (group)
        {
            RemoveExpired(group);
            if (request.MemberId is null || !group.Members.TryGetValue(request.MemberId, out var member))
            {
                metrics.CommitFenced();
                throw UnknownMember(request.MemberId);
            }

            foreach (var c in request.Offsets)
            {
                if (member.Held.Contains(new TopicPartition(c.Topic, c.Partition))) continue;
                metrics.CommitFenced();
                throw new BrokerException(
                    ErrorKind.Conflict, "not_owner", $"Member does not own {c.Topic}/{c.Partition}. Nothing was committed.");
            }

            // The write is ordered under the lock, so ownership cannot change between the check and the append.
            // Only the wait for durability happens outside it.
            return offsets.CommitAsync(groupName, request.Offsets);
        }
    }

    /// <summary>Sets offsets administratively, e.g. to replay. Only allowed while nobody is consuming.</summary>
    public Task ResetAsync(string groupName, IReadOnlyList<OffsetCommit> newOffsets)
    {
        if (!Topic.IsValidName(groupName)) throw BrokerException.Invalid("Invalid group name.");
        ValidateOffsets(newOffsets);
        var group = _groups.GetOrAdd(groupName, _ => new Group());
        lock (group)
        {
            RemoveExpired(group);
            if (group.Members.Count > 0)
                throw new BrokerException(
                    ErrorKind.Conflict, "group_active", "Stop the group's consumers before resetting its offsets.");
            return offsets.CommitAsync(groupName, newOffsets);
        }
    }

    public IReadOnlyList<GroupInfo> DescribeAll() =>
        [.. _groups.Keys.Union(offsets.GroupNames).Order(StringComparer.Ordinal).Select(Describe)
            .Where(g => g.Members.Count + g.Partitions.Count > 0)];

    public GroupInfo Describe(string groupName)
    {
        var committed = offsets.GetAll(groupName);
        var epoch = 0;
        List<GroupMember> members = [];
        Dictionary<TopicPartition, string> holders = [];
        HashSet<string> topics = [.. committed.Keys.Select(tp => tp.Topic)];
        if (_groups.TryGetValue(groupName, out var group))
        {
            lock (group)
            {
                RemoveExpired(group);
                epoch = group.Epoch;
                foreach (var m in group.Members.Values)
                {
                    members.Add(new GroupMember(m.Id, [.. m.Topics.Order()], [.. m.Held.Order()]));
                    topics.UnionWith(m.Topics);
                    foreach (var p in m.Held) holders[p] = m.Id;
                }
            }
        }

        var partitions = new List<GroupPartition>();
        foreach (var topic in topics.Order(StringComparer.Ordinal))
        {
            var logs = partitionsOf(topic) ?? [];
            for (var p = 0; p < logs.Count; p++)
            {
                var tp = new TopicPartition(topic, p);
                long? offset = committed.TryGetValue(tp, out var o) ? o : null;
                var end = logs[p].HighWatermark;

                // Records removed by retention cannot be consumed any more, so they are not lag.
                var lag = Math.Max(0, end - Math.Max(offset ?? 0, logs[p].LogStartOffset));
                partitions.Add(new GroupPartition(topic, p, offset, end, lag, holders.GetValueOrDefault(tp)));
            }
        }

        return new GroupInfo(groupName, epoch, partitions.Sum(p => p.Lag), members, partitions);
    }

    public void ExpireMembers()
    {
        foreach (var group in _groups.Values)
            lock (group)
                RemoveExpired(group);
    }

    private void RemoveExpired(Group group)
    {
        var expired = group.Members.Values
            .Where(m => time.GetElapsedTime(m.LastSeen).TotalMilliseconds > m.SessionTimeoutMs)
            .ToList();
        if (expired.Count == 0) return;
        foreach (var m in expired) group.Members.Remove(m.Id);
        Retarget(group);
    }

    /// <summary>Recomputes the target assignment if members, subscriptions or partition counts changed.</summary>
    private void Retarget(Group group)
    {
        var partitions = group.Members.Values
            .SelectMany(m => m.Topics)
            .Distinct()
            .SelectMany(topic => Enumerable.Range(0, partitionsOf(topic)?.Count ?? 0).Select(p => new TopicPartition(topic, p)))
            .ToList();
        var signature = string.Join('|', group.Members.Values
            .OrderBy(m => m.Id, StringComparer.Ordinal)
            .Select(m => $"{m.Id}:{string.Join(',', m.Topics.Order(StringComparer.Ordinal))}")
            .Append(string.Join(',', partitions.Order().Select(p => $"{p.Topic}/{p.Partition}"))));
        if (signature == group.Signature) return;
        group.Signature = signature;
        group.Epoch++;
        metrics.Rebalanced();

        // Targets, not holdings, decide stickiness: otherwise a second change during a handover would undo the first.
        var current = new Dictionary<TopicPartition, string>();
        foreach (var m in group.Members.Values)
            foreach (var p in m.Target)
                current[p] = m.Id;
        var target = StickyAssignor.Assign(
            group.Members.ToDictionary(m => m.Key, m => (IReadOnlySet<string>)m.Value.Topics), partitions, current);
        foreach (var m in group.Members.Values) m.Target = target[m.Id];
    }

    private void ValidateOffsets(IReadOnlyList<OffsetCommit>? commits)
    {
        if (commits is not { Count: > 0 }) throw BrokerException.Invalid("Commit at least one offset.");
        foreach (var c in commits)
        {
            var logs = partitionsOf(c.Topic) ?? throw BrokerException.UnknownTopic(c.Topic);
            if (c.Partition < 0 || c.Partition >= logs.Count)
                throw new BrokerException(ErrorKind.NotFound, "unknown_partition", $"No partition {c.Topic}/{c.Partition}.");
            if (c.Offset < 0 || c.Offset > logs[c.Partition].HighWatermark)
                throw BrokerException.Invalid($"Offset {c.Offset} is outside {c.Topic}/{c.Partition}.");
        }
    }

    private static BrokerException UnknownMember(string? id) =>
        new(ErrorKind.Conflict, "unknown_member", $"Member '{id}' is not in the group. Rejoin without a member id.");

    private sealed class Group
    {
        public Dictionary<string, Member> Members { get; } = new(StringComparer.Ordinal);
        public int Epoch { get; set; }
        public string Signature { get; set; } = "";

        public Member? HolderOf(TopicPartition p) => Members.Values.FirstOrDefault(m => m.Held.Contains(p));
    }

    private sealed class Member(string id)
    {
        public string Id { get; } = id;
        public HashSet<string> Topics { get; set; } = [];
        public int SessionTimeoutMs { get; set; }
        public long LastSeen { get; set; }
        public HashSet<TopicPartition> Target { get; set; } = [];

        /// <summary>Granted and not yet confirmed as given up. No other member may be granted these.</summary>
        public HashSet<TopicPartition> Held { get; } = [];
    }
}
