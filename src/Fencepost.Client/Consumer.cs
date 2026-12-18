using Fencepost.Contracts;

namespace Fencepost.Client;

public sealed record ConsumerOptions
{
    public int SessionTimeoutMs { get; init; } = 15_000;
    public TimeSpan FetchWait { get; init; } = TimeSpan.FromSeconds(5);
    public int MaxFetchBytes { get; init; } = 1024 * 1024;
    public TimeSpan RetryBackoff { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Called when a partition starts or stops being processed by this consumer.</summary>
    public Action<TopicPartition, bool>? OnAssignmentChanged { get; init; }
}

/// <summary>
/// At-least-once group consumer. Every assigned partition has its own loop of fetch, handle, commit, so a slow
/// partition does not hold up the others.
/// </summary>
public sealed class Consumer(
    FencepostClient client, string group, IReadOnlyList<string> topics, ConsumerOptions? options = null)
{
    private readonly ConsumerOptions _options = options ?? new ConsumerOptions();
    private readonly Dictionary<TopicPartition, Worker> _workers = [];

    /// <summary>
    /// Runs until cancelled, or until the handler throws. Offsets are committed after the handler returns, so a
    /// batch whose handler fails is delivered again.
    /// </summary>
    public async Task RunAsync(Func<FetchResponse, CancellationToken, Task> handler, CancellationToken ct)
    {
        string? memberId = null;
        long lastContact = Environment.TickCount64;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                HeartbeatResponse response;
                try
                {
                    response = await client.HeartbeatAsync(
                        group, new HeartbeatRequest(topics, memberId, [.. _workers.Keys], _options.SessionTimeoutMs), ct);
                    lastContact = Environment.TickCount64;
                }
                catch (FencepostException e) when (e.Code == "unknown_member")
                {
                    // We were expired, so others may own our partitions. Abandon everything and rejoin.
                    await AbandonAsync();
                    memberId = null;
                    continue;
                }
                catch (Exception e) when (Transient.Is(e) && !ct.IsCancellationRequested)
                {
                    // Once the session must have timed out, carrying on would only duplicate someone else's work.
                    if (Environment.TickCount64 - lastContact > _options.SessionTimeoutMs) await AbandonAsync();
                    await Task.Delay(_options.RetryBackoff, ct);
                    continue;
                }

                memberId = response.MemberId;
                Reconcile(response, handler, ct);
                await WaitForNextHeartbeatAsync(TimeSpan.FromMilliseconds(response.HeartbeatIntervalMs), ct);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Normal shutdown.
        }
        finally
        {
            await StopAsync(memberId);
        }
    }

    private void Reconcile(
        HeartbeatResponse response, Func<FetchResponse, CancellationToken, Task> handler, CancellationToken ct)
    {
        var assigned = response.Assignment.ToDictionary(a => new TopicPartition(a.Topic, a.Partition), a => a.CommittedOffset);

        // Revoked: stop fetching, but let the current batch finish and commit. The partition stays in _workers,
        // and so is reported as owned, until that is done.
        foreach (var (tp, worker) in _workers)
            if (!assigned.ContainsKey(tp))
                worker.StopFetching.Cancel();

        foreach (var (tp, committed) in assigned)
        {
            if (_workers.ContainsKey(tp)) continue;
            var worker = new Worker(ct);
            worker.Task = Task.Run(() => ProcessAsync(tp, committed, response.MemberId, worker, handler), CancellationToken.None);
            _workers.Add(tp, worker);
            _options.OnAssignmentChanged?.Invoke(tp, true);
        }
    }

    private async Task WaitForNextHeartbeatAsync(TimeSpan interval, CancellationToken ct)
    {
        // Wake up early when a worker ends: either it finished handing over, which the broker should hear about
        // at once, or the handler failed.
        var delay = Task.Delay(interval, ct);
        var first = await Task.WhenAny([delay, .. _workers.Values.Select(w => w.Task)]);
        if (first == delay) await delay;
        await ReapAsync();
    }

    private async Task ReapAsync()
    {
        foreach (var (tp, worker) in _workers)
        {
            if (!worker.Task.IsCompleted) continue;
            _workers.Remove(tp);
            _options.OnAssignmentChanged?.Invoke(tp, false);
            try
            {
                await worker.Task;
            }
            finally
            {
                worker.Dispose();
            }
        }
    }

    private async Task ProcessAsync(
        TopicPartition tp,
        long? committed,
        string memberId,
        Worker worker,
        Func<FetchResponse, CancellationToken, Task> handler)
    {
        var offset = committed ?? 0;
        for (var failures = 0; !worker.StopFetching.IsCancellationRequested;)
        {
            try
            {
                var batch = await client.FetchAsync(
                    tp.Topic, tp.Partition, offset, _options.FetchWait, _options.MaxFetchBytes, worker.StopFetching.Token);
                failures = 0;
                if (batch.NextOffset == offset) continue;
                if (batch.Records.Count > 0)
                {
                    try
                    {
                        await handler(batch, worker.Abandoned.Token);
                    }
                    catch (OperationCanceledException) when (worker.Abandoned.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (Exception e)
                    {
                        // Wrapped so that a handler's own HTTP failures are not mistaken for broker trouble.
                        throw new HandlerFailedException(tp, offset, e);
                    }
                }

                offset = batch.NextOffset;
                if (!await CommitAsync(tp, offset, memberId, worker)) return;
            }
            catch (OperationCanceledException) when (worker.StopFetching.IsCancellationRequested)
            {
                return;
            }
            catch (FencepostException e) when (e.Code == "offset_out_of_range")
            {
                // Retention removed records we had not read yet: continue from the oldest that still exists.
                var info = await client.GetTopicAsync(tp.Topic, worker.StopFetching.Token);
                var start = info.Partitions[tp.Partition].LogStartOffset;
                if (start <= offset) throw;
                offset = start;
            }
            catch (Exception e) when (Transient.Is(e))
            {
                await Task.Delay(Transient.Backoff(_options.RetryBackoff, ++failures), CancellationToken.None);
            }
        }
    }

    /// <summary>Returns false if the partition belongs to someone else now.</summary>
    private async Task<bool> CommitAsync(TopicPartition tp, long offset, string memberId, Worker worker)
    {
        for (var attempt = 1; !worker.Abandoned.IsCancellationRequested; attempt++)
        {
            try
            {
                await client.CommitAsync(
                    group, new CommitRequest(memberId, [new OffsetCommit(tp.Topic, tp.Partition, offset)]), worker.Abandoned.Token);
                return true;
            }
            catch (FencepostException e) when (e.Code is "not_owner" or "unknown_member")
            {
                return false;
            }
            catch (OperationCanceledException) when (worker.Abandoned.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception e) when (Transient.Is(e))
            {
                await Task.Delay(Transient.Backoff(_options.RetryBackoff, attempt), CancellationToken.None);
            }
        }

        return false;
    }

    private async Task AbandonAsync()
    {
        foreach (var worker in _workers.Values)
        {
            worker.StopFetching.Cancel();
            worker.Abandoned.Cancel();
        }

        foreach (var (tp, worker) in _workers)
        {
            await worker.Task.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            worker.Dispose();
            _options.OnAssignmentChanged?.Invoke(tp, false);
        }

        _workers.Clear();
    }

    /// <summary>Lets in-flight batches finish and commit for up to one session timeout, then leaves the group.</summary>
    private async Task StopAsync(string? memberId)
    {
        foreach (var worker in _workers.Values) worker.StopFetching.Cancel();
        var all = Task.WhenAll(_workers.Values.Select(w => w.Task));
        await Task.WhenAny(all, Task.Delay(_options.SessionTimeoutMs));
        await AbandonAsync();
        if (memberId is null) return;
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await client.LeaveAsync(group, memberId, timeout.Token);
        }
        catch (Exception e) when (e is FencepostException or HttpRequestException or OperationCanceledException)
        {
            // Best effort: the session will time out instead.
        }
    }

    private sealed class Worker(CancellationToken ct) : IDisposable
    {
        public CancellationTokenSource StopFetching { get; } = CancellationTokenSource.CreateLinkedTokenSource(ct);
        public CancellationTokenSource Abandoned { get; } = new();
        public Task Task { get; set; } = Task.CompletedTask;

        public void Dispose()
        {
            StopFetching.Dispose();
            Abandoned.Dispose();
        }
    }
}

/// <summary>The message handler threw. The batch was not committed and will be delivered again.</summary>
public sealed class HandlerFailedException(TopicPartition partition, long offset, Exception inner)
    : Exception($"The handler failed on {partition.Topic}/{partition.Partition} at offset {offset}: {inner.Message}", inner)
{
    public TopicPartition Partition { get; } = partition;
    public long Offset { get; } = offset;
}
