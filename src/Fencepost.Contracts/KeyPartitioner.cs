namespace Fencepost.Contracts;

/// <summary>
/// Maps keys to partitions. Shared by the client and the broker: if they disagreed, records with the same
/// key would land in different partitions and lose their relative order.
/// </summary>
public static class KeyPartitioner
{
    public static int ForKey(ReadOnlySpan<byte> key, int partitionCount)
    {
        // FNV-1a followed by a finaliser, because the low bits of plain FNV are poorly mixed.
        var hash = 2166136261u;
        foreach (var b in key) hash = (hash ^ b) * 16777619u;
        hash ^= hash >> 16;
        hash *= 0x85ebca6bu;
        hash ^= hash >> 13;
        hash *= 0xc2b2ae35u;
        hash ^= hash >> 16;
        return (int)(hash % (uint)partitionCount);
    }
}
