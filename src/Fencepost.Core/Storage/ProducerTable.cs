namespace Fencepost.Core.Storage;

public readonly record struct ProducerBatch(
    long ProducerId,
    int BaseSequence,
    int LastSequence,
    long BaseOffset,
    long TimestampMs);

/// <summary>
/// Remembers the most recent batches of every idempotent producer. Rebuilt from the log on open, so
/// a retry is still recognised after the broker restarts.
/// </summary>
public sealed class ProducerTable
{
    public const int BatchesRemembered = 5;
    private readonly Dictionary<long, Queue<ProducerBatch>> _producers = [];

    public int Count => _producers.Count;

    public void Observe(in ProducerBatch batch)
    {
        if (batch.ProducerId == BatchCodec.NoProducer) return;
        if (!_producers.TryGetValue(batch.ProducerId, out var recent))
            _producers[batch.ProducerId] = recent = new Queue<ProducerBatch>(BatchesRemembered);
        if (recent.Count == BatchesRemembered) recent.Dequeue();
        recent.Enqueue(batch);
    }

    /// <summary>Returns the original batch if this is a retry, or null if it should be appended.</summary>
    /// <exception cref="OutOfOrderSequenceException">A batch is missing, or the retry is too old to verify.</exception>
    public ProducerBatch? FindDuplicate(ProducerStamp stamp, int recordCount)
    {
        if (!_producers.TryGetValue(stamp.ProducerId, out var recent)) return null;
        var last = stamp.BaseSequence + recordCount - 1;
        var newest = default(ProducerBatch);
        foreach (var batch in recent)
        {
            if (batch.BaseSequence == stamp.BaseSequence && batch.LastSequence == last) return batch;
            newest = batch;
        }

        if (stamp.BaseSequence == newest.LastSequence + 1) return null;
        throw new OutOfOrderSequenceException(
            $"Producer {stamp.ProducerId} sent sequence {stamp.BaseSequence} but {newest.LastSequence + 1} was expected.");
    }

    public bool Remembers(long producerId, long baseOffset) =>
        _producers.TryGetValue(producerId, out var recent) && recent.Any(b => b.BaseOffset == baseOffset);

    public void ExpireBefore(long timestampMs)
    {
        foreach (var (id, recent) in _producers)
            if (recent.Last().TimestampMs < timestampMs)
                _producers.Remove(id);
    }

    public IEnumerable<ProducerBatch> All => _producers.Values.SelectMany(q => q);
}
