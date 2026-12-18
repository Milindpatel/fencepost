using System.Text;
using Fencepost.Contracts;
using Fencepost.Core.Brokering;
using Fencepost.Core.Groups;
using Fencepost.Core.Storage;

namespace Fencepost.Tests;

public sealed class GroupTests
{
    private static async Task<Broker> OpenAsync(TempDir dir, TimeProvider time, int partitions = 4)
    {
        var broker = await Broker.OpenAsync(new BrokerOptions { DataDir = dir.Path }, time);
        if (!broker.Topics.Any()) await broker.CreateTopicAsync(new CreateTopicRequest("t", partitions));
        return broker;
    }

    private static HeartbeatResponse Beat(Broker broker, string? member, params IEnumerable<TopicPartition> owned) =>
        broker.Groups.Heartbeat("g", new HeartbeatRequest(["t"], member, [.. owned], 10_000));

    private static TopicPartition[] Parts(HeartbeatResponse r) => [.. r.Assignment.Select(a => new TopicPartition(a.Topic, a.Partition))];

    [Test]
    public void AssignorIsBalancedCompleteAndSticky()
    {
        for (var seed = 0; seed < 500; seed++)
        {
            var random = new Random(seed);
            var topics = Enumerable.Range(0, random.Next(1, 4)).Select(i => $"t{i}").ToList();
            var partitions = topics.SelectMany(t => Enumerable.Range(0, random.Next(1, 12)).Select(p => new TopicPartition(t, p))).ToList();
            var uniform = random.Next(2) == 0;
            var members = new Dictionary<string, IReadOnlySet<string>>();
            void Join(int i) => members[$"m{i}"] = topics.Where(_ => uniform || random.Next(2) == 0).ToHashSet();
            for (var i = 0; i < random.Next(1, 7); i++) Join(i);

            var first = StickyAssignor.Assign(members, partitions, new Dictionary<TopicPartition, string>());
            CheckValid(first);
            var owners = first.SelectMany(m => m.Value.Select(p => (p, m.Key))).ToDictionary(x => x.p, x => x.Key);
            var again = StickyAssignor.Assign(members, partitions, owners);
            foreach (var m in members.Keys) Check.True(first[m].SetEquals(again[m]), "unchanged input moves nothing");

            Join(99);
            var grown = StickyAssignor.Assign(members, partitions, owners);
            CheckValid(grown);
            if (uniform)
            {
                var moved = grown.Sum(m => m.Value.Count(p => owners[p] != m.Key));
                Check.Equal(partitions.Count / members.Count, moved, "only the newcomer's share moves");
            }

            void CheckValid(Dictionary<string, HashSet<TopicPartition>> assignment)
            {
                var assigned = assignment.SelectMany(m => m.Value).ToList();
                Check.Equal(assigned.Count, assigned.Distinct().Count());
                Check.Sequence(partitions.Where(p => members.Values.Any(t => t.Contains(p.Topic))).Order(), assigned.Order());
                foreach (var (m, owned) in assignment)
                    foreach (var p in owned)
                        foreach (var other in members.Keys.Where(o => members[o].Contains(p.Topic)))
                            Check.True(owned.Count - assignment[other].Count < 2 && members[m].Contains(p.Topic));
            }
        }
    }

    [Test]
    public async Task APartitionMovesOnlyAfterItsOwnerLetsGo()
    {
        using var dir = new TempDir();
        await using var broker = await OpenAsync(dir, new ManualTime());
        var a = Beat(broker, null);
        Check.Equal(4, a.Assignment.Count);

        var b = Beat(broker, null);
        Check.Equal(0, b.Assignment.Count);

        // A learns it must give up two, but is still finishing them.
        var a2 = Beat(broker, a.MemberId, Parts(a));
        Check.Equal(2, a2.Assignment.Count);
        Check.Equal(0, Beat(broker, b.MemberId).Assignment.Count);

        // It may still commit while it is finishing.
        var leaving = Parts(a).Except(Parts(a2)).ToArray();
        await broker.Groups.CommitAsync("g", new CommitRequest(a.MemberId, [new OffsetCommit("t", leaving[0].Partition, 0)]));

        Beat(broker, a.MemberId, Parts(a2));
        Check.Sequence(leaving, Parts(Beat(broker, b.MemberId)));

        // Now it is fenced.
        var e = await Check.ThrowsAsync<BrokerException>(() =>
            broker.Groups.CommitAsync("g", new CommitRequest(a.MemberId, [new OffsetCommit("t", leaving[0].Partition, 0)])));
        Check.Equal("not_owner", e.Code);
    }

    [Test]
    public async Task AnExpiredMemberIsFencedAndReplaced()
    {
        using var dir = new TempDir();
        var time = new ManualTime();
        await using var broker = await OpenAsync(dir, time);
        var a = Beat(broker, null);
        var b = Beat(broker, null);
        time.Advance(6_000);
        Beat(broker, b.MemberId);
        time.Advance(6_000);
        Check.Equal(4, Beat(broker, b.MemberId).Assignment.Count);
        Check.Equal("unknown_member", (await Check.ThrowsAsync<BrokerException>(() => { Beat(broker, a.MemberId); })).Code);
        Check.Equal("unknown_member", (await Check.ThrowsAsync<BrokerException>(() =>
            broker.Groups.CommitAsync("g", new CommitRequest(a.MemberId, [new OffsetCommit("t", 0, 0)])))).Code);
    }

    /// <summary>Members join, leave, stall and crash at random; no partition may ever have two live owners.</summary>
    [Test]
    public async Task NoPartitionEverHasTwoOwnersUnderRandomChurn()
    {
        using var dir = new TempDir();
        var time = new ManualTime();
        await using var broker = await OpenAsync(dir, time, partitions: 9);
        for (var seed = 0; seed < 30; seed++)
        {
            var random = new Random(seed);
            var live = new Dictionary<string, HashSet<TopicPartition>>();
            for (var step = 0; step < 300; step++)
            {
                if (live.Count == 0 || (live.Count < 6 && random.Next(15) == 0))
                {
                    var joined = Beat(broker, null);
                    live[joined.MemberId] = [.. Parts(joined)];
                }
                else
                {
                    var (id, working) = live.ElementAt(random.Next(live.Count));
                    if (random.Next(40) == 0)
                    {
                        live.Remove(id);
                        broker.Groups.Leave("g", id);
                    }
                    else
                    {
                        Sync(id, working, finishProbability: 0.5);
                    }
                }

                var all = live.Values.SelectMany(p => p).ToList();
                Check.Equal(all.Count, all.Distinct().Count());
            }

            for (var round = 0; round < 4; round++)
                foreach (var (id, working) in live) Sync(id, working, finishProbability: 1);
            Check.Equal(9, live.Values.Sum(p => p.Count), "everything is assigned once things settle");
            Check.True(live.Values.Max(p => p.Count) - live.Values.Min(p => p.Count) <= 1);
            foreach (var id in live.Keys) broker.Groups.Leave("g", id);

            void Sync(string id, HashSet<TopicPartition> working, double finishProbability)
            {
                var assigned = Parts(Beat(broker, id, working)).ToHashSet();
                working.RemoveWhere(p => !assigned.Contains(p) && random.NextDouble() < finishProbability);
                working.UnionWith(assigned);
            }
        }
    }

    [Test]
    public async Task OffsetsSurviveRestartAndAreForgottenWithTheirTopic()
    {
        using var dir = new TempDir();
        var time = new ManualTime();
        await using (var broker = await OpenAsync(dir, time))
        {
            await broker.ProduceAsync("t", 1, [new RecordData(null, Encoding.UTF8.GetBytes("x")), new RecordData(null, null)]);
            var a = Beat(broker, null);
            await broker.Groups.CommitAsync("g", new CommitRequest(a.MemberId, [new OffsetCommit("t", 1, 1)]));
            Check.Equal(1L, broker.Groups.Describe("g").TotalLag);
            Check.Equal("group_active", (await Check.ThrowsAsync<BrokerException>(() =>
                broker.Groups.ResetAsync("g", [new OffsetCommit("t", 1, 0)]))).Code);
        }

        await using (var broker = await OpenAsync(dir, time))
        {
            Check.Equal(1L, Beat(broker, null).Assignment.Single(p => p.Partition == 1).CommittedOffset);
            await broker.DeleteTopicAsync("t");
            await broker.CreateTopicAsync(new CreateTopicRequest("t", 4));
        }

        await using (var broker = await OpenAsync(dir, time))
            Check.True(Beat(broker, null).Assignment.All(p => p.CommittedOffset is null));
    }

    [Test]
    public async Task ADataDirectoryCannotBeOpenedTwice()
    {
        using var dir = new TempDir();
        await using var broker = await OpenAsync(dir, TimeProvider.System);
        await Check.ThrowsAsync<InvalidOperationException>(() => OpenAsync(dir, TimeProvider.System));
    }
}
