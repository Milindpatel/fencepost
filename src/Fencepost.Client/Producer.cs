using System.Collections.Concurrent;
using System.Text;
using System.Threading.Channels;
using Fencepost.Contracts;

namespace Fencepost.Client;

public sealed record ProducerOptions
{
    /// <summary>How long to wait for more records before sending a batch that is not full.</summary>
    public TimeSpan Linger { get; init; } = TimeSpan.FromMilliseconds(5);

    public int MaxBatchRecords { get; init; } = 500;

    /// <summary>Records queued per partition before <see cref="Producer.SendAsync"/> starts to wait.</summary>
    public int MaxQueuedRecords { get; init; } = 10_000;

    public int MaxAttempts { get; init; } = 8;
    public TimeSpan RetryBackoff { get; init; } = TimeSpan.FromMilliseconds(50);
}

/// <summary>
/// Batching, idempotent producer. Records with the same key are stored in the order in which
/// <see cref="SendAsync"/> was called, even if the calls are not awaited one by one. Each partition has one batch
/// in flight, and a retry reuses the batch's sequence number, so the broker can tell it from a new batch.
/// </summary>
public sealed class Producer(FencepostClient client, ProducerOptions? options = null) : IAsyncDisposable
{
    private readonly ProducerOptions _options = options ?? new ProducerOptions();
    private readonly ConcurrentDictionary<string, Lazy<TopicRouter>> _routers = new(StringComparer.Ordinal);
    private volatile bool _disposed;

    private readonly record struct Pending(ProduceRecord Record, TaskCompletionSource<ProduceResult> Done);

    /// <summary>Queues a record. The returned task completes when the broker has made it durable.</summary>
    public async Task<ProduceResult> SendAsync(
        string topic, string? key, string? value, IReadOnlyDictionary<string, string>? headers = null, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var pending = new Pending(
            new ProduceRecord(value, key, headers),
            new TaskCompletionSource<ProduceResult>(TaskCreationOptions.RunContinuationsAsynchronously));
        var router = _routers.GetOrAdd(topic, t => new Lazy<TopicRouter>(() => new TopicRouter(client, _options, t))).Value;

        // Nothing may be awaited before this point, or concurrent callers could overtake each other.
        await router.EnqueueAsync(pending, ct);
        return await pending.Done.Task;
    }

    /// <summary>Sends everything still queued, then stops.</summary>
    public async ValueTask DisposeAsync()
    {
        _disposed = true;
        await Task.WhenAll(_routers.Values.Select(r => r.Value.CompleteAsync()));
    }

    private static Channel<Pending> NewQueue(ProducerOptions options) =>
        Channel.CreateBounded<Pending>(new BoundedChannelOptions(options.MaxQueuedRecords) { SingleReader = true });

    private static async Task<T> RetryAsync<T>(ProducerOptions options, Func<Task<T>> send)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await send();
            }
            catch (Exception e) when (attempt < options.MaxAttempts && Transient.Is(e))
            {
                await Task.Delay(Transient.Backoff(options.RetryBackoff, attempt));
            }
        }
    }

    /// <summary>
    /// Looks up the partition count once, then hands records to partitions. A single loop does this so that
    /// records sent while the lookup is still running keep their order.
    /// </summary>
    private sealed class TopicRouter
    {
        private readonly FencepostClient _client;
        private readonly ProducerOptions _options;
        private readonly string _topic;
        private readonly Channel<Pending> _channel;
        private readonly Task _loop;
        private int _roundRobin = -1;

        public TopicRouter(FencepostClient client, ProducerOptions options, string topic)
        {
            _client = client;
            _options = options;
            _topic = topic;
            _channel = NewQueue(options);
            _loop = Task.Run(RunAsync);
        }

        public ValueTask EnqueueAsync(Pending pending, CancellationToken ct) => _channel.Writer.WriteAsync(pending, ct);

        public Task CompleteAsync()
        {
            _channel.Writer.TryComplete();
            return _loop;
        }

        private async Task RunAsync()
        {
            PartitionQueue[]? partitions = null;
            await foreach (var pending in _channel.Reader.ReadAllAsync())
            {
                try
                {
                    partitions ??= await ConnectAsync();
                }
                catch (Exception e)
                {
                    // Fail this record only. The next one looks the topic up again, as it may exist by then.
                    pending.Done.SetException(e);
                    continue;
                }

                var partition = pending.Record.Key is { } key
                    ? KeyPartitioner.ForKey(Encoding.UTF8.GetBytes(key), partitions.Length)
                    : (int)((uint)++_roundRobin % (uint)partitions.Length);
                await partitions[partition].EnqueueAsync(pending);
            }

            await Task.WhenAll((partitions ?? []).Select(p => p.CompleteAsync()));
        }

        private async Task<PartitionQueue[]> ConnectAsync()
        {
            var topic = await RetryAsync(_options, () => _client.GetTopicAsync(_topic));
            return [.. Enumerable.Range(0, topic.PartitionCount)
                .Select(p => new PartitionQueue(_client, _options, new TopicPartition(_topic, p)))];
        }
    }

    private sealed class PartitionQueue
    {
        private readonly FencepostClient _client;
        private readonly ProducerOptions _options;
        private readonly TopicPartition _target;
        private readonly Channel<Pending> _channel;
        private readonly Task _loop;
        private long _producerId = NewProducerId();
        private int _sequence;

        public PartitionQueue(FencepostClient client, ProducerOptions options, TopicPartition target)
        {
            _client = client;
            _options = options;
            _target = target;
            _channel = NewQueue(options);
            _loop = Task.Run(RunAsync);
        }

        public ValueTask EnqueueAsync(Pending pending) => _channel.Writer.WriteAsync(pending);

        public Task CompleteAsync()
        {
            _channel.Writer.TryComplete();
            return _loop;
        }

        private async Task RunAsync()
        {
            var batch = new List<Pending>();
            while (await _channel.Reader.WaitToReadAsync())
            {
                batch.Clear();
                Fill(batch);
                if (batch.Count < _options.MaxBatchRecords && _options.Linger > TimeSpan.Zero && !_channel.Reader.Completion.IsCompleted)
                {
                    await Task.Delay(_options.Linger);
                    Fill(batch);
                }

                await SendBatchAsync(batch);
            }
        }

        private void Fill(List<Pending> batch)
        {
            while (batch.Count < _options.MaxBatchRecords && _channel.Reader.TryRead(out var pending)) batch.Add(pending);
        }

        private async Task SendBatchAsync(List<Pending> batch)
        {
            if (_sequence > int.MaxValue - batch.Count) StartNewSession();
            var request = new ProduceRequest([.. batch.Select(p => p.Record)], _producerId, _sequence);
            try
            {
                var result = await RetryAsync(
                    _options, () => _client.ProduceAsync(_target.Topic, _target.Partition, request));
                _sequence += batch.Count;
                for (var i = 0; i < batch.Count; i++)
                    batch[i].Done.SetResult(result with { BaseOffset = result.BaseOffset + i, LastOffset = result.BaseOffset + i });
            }
            catch (Exception e)
            {
                // The batch may or may not have been written, so this sequence number cannot be reused for
                // different records. Start over under a new producer id and let the caller decide.
                StartNewSession();
                foreach (var p in batch) p.Done.SetException(e);
            }
        }

        private void StartNewSession()
        {
            _producerId = NewProducerId();
            _sequence = 0;
        }

        private static long NewProducerId() => Random.Shared.NextInt64(long.MaxValue);
    }
}
