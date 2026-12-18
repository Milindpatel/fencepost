using Fencepost.Contracts;

namespace Fencepost.Core.Groups;

/// <summary>
/// Spreads partitions evenly while moving as few as possible. Members may subscribe to different topics.
/// </summary>
public static class StickyAssignor
{
    public static Dictionary<string, HashSet<TopicPartition>> Assign(
        IReadOnlyDictionary<string, IReadOnlySet<string>> subscriptions,
        IReadOnlyCollection<TopicPartition> partitions,
        IReadOnlyDictionary<TopicPartition, string> currentOwners)
    {
        var members = subscriptions.Keys.Order(StringComparer.Ordinal).ToList();
        var result = members.ToDictionary(m => m, _ => new HashSet<TopicPartition>());
        var eligible = partitions.Select(p => p.Topic).Distinct().ToDictionary(
            topic => topic,
            topic => members.Where(m => subscriptions[m].Contains(topic)).ToList());
        var ordered = partitions.Order().ToList();

        // Keep every partition whose owner is still entitled to it.
        var homeless = new List<TopicPartition>();
        foreach (var p in ordered)
        {
            if (currentOwners.TryGetValue(p, out var owner) && eligible[p.Topic].Contains(owner)) result[owner].Add(p);
            else if (eligible[p.Topic].Count > 0) homeless.Add(p);
        }

        foreach (var p in homeless) result[LeastLoaded(p)].Add(p);

        // Then move one at a time while that strictly improves the balance. Each move lowers the sum of squared
        // loads, so this terminates.
        bool moved;
        do
        {
            moved = false;
            foreach (var p in ordered)
            {
                if (eligible[p.Topic].Count < 2) continue;
                var owner = eligible[p.Topic].First(m => result[m].Contains(p));
                var target = LeastLoaded(p);
                if (result[owner].Count - result[target].Count < 2) continue;
                result[owner].Remove(p);
                result[target].Add(p);
                moved = true;
            }
        }
        while (moved);

        return result;

        string LeastLoaded(TopicPartition p) => eligible[p.Topic].MinBy(m => result[m].Count)!;
    }
}
