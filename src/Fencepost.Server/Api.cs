using System.Globalization;
using System.Net.ServerSentEvents;
using System.Runtime.CompilerServices;
using System.Text;
using Fencepost.Contracts;
using Fencepost.Core.Brokering;
using Fencepost.Core.Storage;

namespace Fencepost.Server;

public static class Api
{
    private const int MaxFetchBytes = 8 * 1024 * 1024;
    private static readonly TimeSpan MaxWait = TimeSpan.FromSeconds(30);

    public static void MapFencepostApi(this WebApplication app)
    {
        var dashboard = ReadDashboard();
        app.MapGet("/", (HttpContext context) =>
        {
            context.Response.Headers.ContentSecurityPolicy =
                "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src data:";
            return Results.Content(dashboard, "text/html; charset=utf-8");
        });
        app.MapGet("/healthz", (Broker broker) => broker.IsHealthy
            ? Results.Ok(new { status = "ok" })
            : Results.Json(new { status = "faulted" }, statusCode: StatusCodes.Status503ServiceUnavailable));
        app.MapGet("/metrics", (Broker broker) =>
            Results.Text(broker.Metrics.Render(broker.Topics, broker.Groups.DescribeAll()), "text/plain; version=0.0.4"));

        var v1 = app.MapGroup("/v1");
        MapTopics(v1);
        MapGroups(v1);
    }

    private static void MapTopics(RouteGroupBuilder v1)
    {
        v1.MapGet("/topics", (Broker broker) => broker.Topics);
        v1.MapPost("/topics", async (CreateTopicRequest request, Broker broker) =>
            Results.Created($"/v1/topics/{request.Name}", await broker.CreateTopicAsync(request)));
        v1.MapGet("/topics/{topic}", (string topic, Broker broker) => broker.GetTopic(topic).Describe());
        v1.MapDelete("/topics/{topic}", async (string topic, Broker broker) =>
        {
            await broker.DeleteTopicAsync(topic);
            return Results.NoContent();
        });

        v1.MapPost("/topics/{topic}/records", ProduceByKeyAsync);
        v1.MapPost("/topics/{topic}/partitions/{partition:int}/records", ProduceToPartitionAsync);
        v1.MapGet("/topics/{topic}/partitions/{partition:int}/records", FetchAsync);
        v1.MapGet("/topics/{topic}/partitions/{partition:int}/tail", Tail);
        v1.MapGet("/topics/{topic}/partitions/{partition:int}/offsets",
            (string topic, int partition, long timestamp, Broker broker) =>
                new OffsetResponse(topic, partition, broker.GetTopic(topic).Partition(partition).OffsetForTimestamp(timestamp)));
    }

    private static void MapGroups(RouteGroupBuilder v1)
    {
        v1.MapGet("/groups", (Broker broker) => broker.Groups.DescribeAll());
        v1.MapGet("/groups/{group}", (string group, Broker broker) => broker.Groups.Describe(group));
        v1.MapPost("/groups/{group}/heartbeat", (string group, HeartbeatRequest request, Broker broker) =>
            broker.Groups.Heartbeat(group, request));
        v1.MapPost("/groups/{group}/leave", (string group, LeaveRequest request, Broker broker) =>
        {
            broker.Groups.Leave(group, request.MemberId);
            return Results.NoContent();
        });
        v1.MapPost("/groups/{group}/commit", async (string group, CommitRequest request, Broker broker) =>
        {
            await broker.Groups.CommitAsync(group, request);
            return Results.NoContent();
        });
        v1.MapPut("/groups/{group}/offsets", async (string group, ResetOffsetsRequest request, Broker broker) =>
        {
            await broker.Groups.ResetAsync(group, request.Offsets);
            return Results.NoContent();
        });
    }

    /// <summary>
    /// Convenience endpoint: the broker picks partitions from the keys. Each partition gets its own atomic
    /// batch, so this cannot be idempotent as a whole.
    /// </summary>
    private static async Task<ProduceResponse> ProduceByKeyAsync(
        string topic, ProduceRequest request, Broker broker, string? acks, CancellationToken ct)
    {
        if (request.ProducerId is not null || request.BaseSequence is not null)
            throw BrokerException.Invalid("Idempotent produce must target a partition.");
        var records = Decode(request);
        var target = broker.GetTopic(topic);
        var batches = records.GroupBy(r => target.PartitionFor(r.Key)).OrderBy(g => g.Key).ToList();
        if (batches.Count == 0) throw BrokerException.Invalid("A batch needs at least one record.");
        var wait = WaitForDurable(acks);
        var results = await Task.WhenAll(batches.Select(async batch =>
        {
            var r = await broker.ProduceAsync(topic, batch.Key, [.. batch], null, wait, ct);
            return new ProduceResult(batch.Key, r.BaseOffset, r.LastOffset, r.Duplicate);
        }));
        return new ProduceResponse(results);
    }

    private static async Task<ProduceResponse> ProduceToPartitionAsync(
        string topic, int partition, ProduceRequest request, Broker broker, string? acks, CancellationToken ct)
    {
        ProducerStamp? stamp = (request.ProducerId, request.BaseSequence) switch
        {
            (null, null) => null,
            ({ } id, { } sequence) => new ProducerStamp(id, sequence),
            _ => throw BrokerException.Invalid("Send both producerId and baseSequence, or neither."),
        };
        var r = await broker.ProduceAsync(topic, partition, Decode(request), stamp, WaitForDurable(acks), ct);
        return new ProduceResponse([new ProduceResult(partition, r.BaseOffset, r.LastOffset, r.Duplicate)]);
    }

    private static async Task<FetchResponse> FetchAsync(
        string topic,
        int partition,
        long offset,
        Broker broker,
        IHostApplicationLifetime lifetime,
        CancellationToken ct,
        int maxBytes = 1024 * 1024,
        int waitMs = 0,
        string encoding = "utf8")
    {
        if (maxBytes is < 1 or > MaxFetchBytes) throw BrokerException.Invalid($"maxBytes must be between 1 and {MaxFetchBytes}.");
        if (waitMs < 0 || waitMs > MaxWait.TotalMilliseconds)
            throw BrokerException.Invalid($"waitMs must be between 0 and {MaxWait.TotalMilliseconds}.");
        var base64 = IsBase64(encoding);

        // Do not let idle long polls hold up a graceful shutdown.
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, lifetime.ApplicationStopping);
        try
        {
            var result = await broker.FetchAsync(
                topic, partition, offset, maxBytes, TimeSpan.FromMilliseconds(waitMs), linked.Token);
            return new FetchResponse(
                topic,
                partition,
                result.NextOffset,
                result.LogStartOffset,
                result.HighWatermark,
                [.. result.Records.Select(r => Present(r, base64))]);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new BrokerException(ErrorKind.Unavailable, "shutting_down", "The broker is shutting down.");
        }
    }

    /// <summary>Server-sent events. The event id is the offset, so a reconnecting client resumes where it left off.</summary>
    private static IResult Tail(
        string topic,
        int partition,
        Broker broker,
        HttpContext context,
        IHostApplicationLifetime lifetime,
        long? offset = null,
        string encoding = "utf8")
    {
        var log = broker.GetTopic(topic).Partition(partition);
        var start = long.TryParse(context.Request.Headers["Last-Event-ID"], NumberStyles.None, CultureInfo.InvariantCulture, out var last)
            ? last + 1
            : offset ?? log.HighWatermark;
        var base64 = IsBase64(encoding);
        if (start < log.LogStartOffset || start > log.HighWatermark)
            throw new BrokerException(
                ErrorKind.Conflict,
                "offset_out_of_range",
                $"Offset {start} is outside the readable range [{log.LogStartOffset}, {log.HighWatermark}].");
        return TypedResults.ServerSentEvents(StreamAsync(context.RequestAborted));

        async IAsyncEnumerable<SseItem<FetchedRecord>> StreamAsync([EnumeratorCancellation] CancellationToken ct)
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, lifetime.ApplicationStopping);
            var next = start;
            while (!linked.IsCancellationRequested)
            {
                ReadResult batch;
                try
                {
                    batch = await broker.FetchAsync(topic, partition, next, 256 * 1024, MaxWait, linked.Token);
                }
                catch (Exception e) when (e is OperationCanceledException or BrokerException)
                {
                    // Headers are already sent, so all we can do is end the stream; the client reconnects.
                    yield break;
                }

                foreach (var record in batch.Records)
                    yield return new SseItem<FetchedRecord>(Present(record, base64), "record")
                    {
                        EventId = record.Offset.ToString(CultureInfo.InvariantCulture),
                    };
                next = batch.NextOffset;
            }
        }
    }

    private static List<RecordData> Decode(ProduceRequest request)
    {
        var base64 = IsBase64(request.Encoding);
        var records = new List<RecordData>(request.Records.Count);
        foreach (var r in request.Records)
        {
            if (r is null) throw BrokerException.Invalid("Records must not contain null.");
            records.Add(new RecordData(
                ToBytes(r.Key, base64),
                ToBytes(r.Value, base64),
                r.Headers?.Select(h => new RecordHeader(h.Key, h.Value ?? "")).ToList()));
        }

        return records;
    }

    private static FetchedRecord Present(LogRecord r, bool base64) => new(
        r.Offset,
        r.TimestampMs,
        ToText(r.Key, base64),
        ToText(r.Value, base64),
        r.Headers.Count == 0 ? null : r.Headers.DistinctBy(h => h.Name).ToDictionary(h => h.Name, h => h.Value));

    private static byte[]? ToBytes(string? text, bool base64)
    {
        if (text is null) return null;
        if (!base64) return Encoding.UTF8.GetBytes(text);
        try
        {
            return Convert.FromBase64String(text);
        }
        catch (FormatException)
        {
            throw BrokerException.Invalid("A key or value is not valid base64.");
        }
    }

    private static string? ToText(byte[]? bytes, bool base64) =>
        bytes is null ? null : base64 ? Convert.ToBase64String(bytes) : Encoding.UTF8.GetString(bytes);

    private static bool IsBase64(string encoding) => encoding switch
    {
        "utf8" => false,
        "base64" => true,
        _ => throw BrokerException.Invalid("encoding must be 'utf8' or 'base64'."),
    };

    private static bool WaitForDurable(string? acks) => acks switch
    {
        null or "durable" => true,
        "none" => false,
        _ => throw BrokerException.Invalid("acks must be 'durable' or 'none'."),
    };

    private static string ReadDashboard()
    {
        using var stream = typeof(Api).Assembly.GetManifestResourceStream("dashboard.html")
            ?? throw new InvalidOperationException("The dashboard resource is missing from the build.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
