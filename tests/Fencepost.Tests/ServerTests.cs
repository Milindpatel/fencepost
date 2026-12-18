using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Fencepost.Client;
using Fencepost.Contracts;
using Fencepost.Server;
using Microsoft.AspNetCore.Builder;

namespace Fencepost.Tests;

/// <summary>End to end over real HTTP, including a real broker process that gets killed.</summary>
public sealed class ServerTests
{
    private sealed class TestServer : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private TestServer(WebApplication app)
        {
            _app = app;
            Address = new Uri(app.Urls.First() + "/");
            Client = new FencepostClient(Address);
            Http = new HttpClient { BaseAddress = Address };
        }

        public Uri Address { get; }
        public FencepostClient Client { get; }
        public HttpClient Http { get; }

        public static async Task<TestServer> StartAsync(TempDir dir, params string[] extra)
        {
            var app = await FencepostApp.BuildAsync(
                [$"--Fencepost:DataDir={dir.Path}", "--urls=http://127.0.0.1:0", "--Logging:LogLevel:Default=None", .. extra]);
            await app.StartAsync();
            return new TestServer(app);
        }

        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            Http.Dispose();
            await _app.DisposeAsync();
        }
    }

    /// <summary>Delivers requests but loses some of the responses, like a connection that drops at the worst time.</summary>
    private sealed class LossyHandler(int seed) : DelegatingHandler(new SocketsHttpHandler())
    {
        private readonly Random _random = new(seed);
        public int Lost;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            bool lose;
            lock (_random) lose = request.Method == HttpMethod.Post && _random.Next(3) == 0;
            var response = await base.SendAsync(request, ct);
            if (!lose) return response;
            Interlocked.Increment(ref Lost);
            response.Dispose();
            throw new HttpRequestException("response lost");
        }
    }

    [Test]
    public async Task ErrorsAreProblemDetailsWithStableCodes()
    {
        using var dir = new TempDir();
        await using var server = await TestServer.StartAsync(dir);
        await server.Client.CreateTopicAsync(new CreateTopicRequest("t", 2));
        await server.Client.CreateTopicAsync(new CreateTopicRequest("c", Compact: true));
        const string Records = "/v1/topics/t/partitions/0/records";
        await Expect(404, "unknown_topic", server.Http.GetAsync("/v1/topics/nope"));
        await Expect(404, "unknown_partition", server.Http.GetAsync("/v1/topics/t/partitions/9/records?offset=0"));
        await Expect(409, "offset_out_of_range", server.Http.GetAsync($"{Records}?offset=5"));
        await Expect(400, "invalid_request", server.Http.GetAsync($"{Records}?offset=abc"));
        await Expect(400, "invalid_request", server.Http.GetAsync($"{Records}?offset=0&waitMs=99999999"));
        await Expect(409, "topic_exists", Post("/v1/topics", """{"name":"t"}"""));
        await Expect(400, "invalid_request", Post("/v1/topics", """{"name":"../etc"}"""));
        await Expect(400, "invalid_request", Post("/v1/topics", """{"name":"x","partitions":0}"""));
        await Expect(400, "invalid_json", Post("/v1/topics", "{"));
        await Expect(400, "invalid_json", Post(Records, "{}"));
        await Expect(400, "invalid_json", Post(Records, """{"records":[{"key":"value is missing"}]}"""));
        await Expect(400, "invalid_request", Post(Records, """{"records":[]}"""));
        await Expect(400, "invalid_request", Post(Records, """{"records":[null]}"""));
        await Expect(400, "invalid_request", Post(Records, """{"records":[{"value":"!"}],"encoding":"base64"}"""));
        await Expect(400, "invalid_request", Post(Records, """{"records":[{"value":"x"}],"producerId":1}"""));
        await Expect(400, "invalid_request", Post("/v1/topics/c/partitions/0/records", """{"records":[{"value":"no key"}]}"""));
        await Expect(400, "invalid_request", Post("/v1/groups/g/heartbeat", """{"topics":[]}"""));
        await Expect(409, "unknown_member", Post("/v1/groups/g/commit", """{"memberId":"x","offsets":[{"topic":"t","partition":0,"offset":0}]}"""));

        Task<HttpResponseMessage> Post(string path, string json) =>
            server.Http.PostAsync(path, new StringContent(json, Encoding.UTF8, "application/json"));

        static async Task Expect(int status, string code, Task<HttpResponseMessage> request)
        {
            using var response = await request;
            var body = await response.Content.ReadAsStringAsync();
            Check.Equal((status, code), ((int)response.StatusCode, JsonDocument.Parse(body).RootElement.GetProperty("code").GetString()!), body);
        }
    }

    [Test]
    public async Task ProducesByKeyAndRoundTripsBinary()
    {
        using var dir = new TempDir();
        await using var server = await TestServer.StartAsync(dir);
        await server.Client.CreateTopicAsync(new CreateTopicRequest("t", 3));
        var raw = Convert.ToBase64String([0, 255, 128, 10]);
        using var response = await server.Http.PostAsJsonAsync(
            "/v1/topics/t/records", new ProduceRequest([new ProduceRecord(raw, Convert.ToBase64String("k"u8))], Encoding: "base64"));
        var partition = (await response.Content.ReadFromJsonAsync<ProduceResponse>())!.Results.Single().Partition;
        Check.Equal(KeyPartitioner.ForKey("k"u8, 3), partition);
        var fetched = await server.Http.GetFromJsonAsync<FetchResponse>(
            $"/v1/topics/t/partitions/{partition}/records?offset=0&encoding=base64");
        Check.Equal(raw, fetched!.Records.Single().Value);
    }

    [Test]
    public async Task LongPollReturnsAsSoonAsDataArrives()
    {
        using var dir = new TempDir();
        await using var server = await TestServer.StartAsync(dir);
        await server.Client.CreateTopicAsync(new CreateTopicRequest("t"));
        var empty = await server.Client.FetchAsync("t", 0, 0, TimeSpan.FromMilliseconds(50));
        Check.Equal(0, empty.Records.Count);

        var watch = Stopwatch.StartNew();
        var poll = server.Client.FetchAsync("t", 0, 0, TimeSpan.FromSeconds(25));
        await Task.Delay(100);
        Check.True(!poll.IsCompleted);
        await server.Client.ProduceAsync("t", 0, new ProduceRequest([new ProduceRecord("hi")]));
        Check.Equal("hi", (await poll).Records.Single().Value);
        Check.True(watch.Elapsed < TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task TailStreamsEventsAndResumesFromLastEventId()
    {
        using var dir = new TempDir();
        await using var server = await TestServer.StartAsync(dir);
        await server.Client.CreateTopicAsync(new CreateTopicRequest("t"));
        for (var i = 0; i < 5; i++) await server.Client.ProduceAsync("t", 0, new ProduceRequest([new ProduceRecord($"v{i}")]));
        using var request = new HttpRequestMessage(HttpMethod.Get, "/v1/topics/t/partitions/0/tail");
        request.Headers.Add("Last-Event-ID", "2");
        using var response = await server.Http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
        Check.Equal("text/event-stream", response.Content.Headers.ContentType!.MediaType);
        using var reader = new StreamReader(await response.Content.ReadAsStreamAsync());
        var ids = new List<string>();
        while (ids.Count < 2)
            if (await reader.ReadLineAsync() is { } line && line.StartsWith("id:", StringComparison.Ordinal)) ids.Add(line[3..].Trim());
        Check.Sequence(["3", "4"], ids);
    }

    [Test]
    public async Task ApiKeyProtectsTheApiButNotTheHealthCheck()
    {
        using var dir = new TempDir();
        await using var server = await TestServer.StartAsync(dir, "--Fencepost:ApiKey=s3cret");
        Check.Equal(HttpStatusCode.Unauthorized, (await server.Http.GetAsync("/v1/topics")).StatusCode);
        Check.Equal(HttpStatusCode.Unauthorized, (await server.Http.GetAsync("/metrics")).StatusCode);
        Check.Equal(HttpStatusCode.OK, (await server.Http.GetAsync("/healthz")).StatusCode);
        using var authorised = new FencepostClient(server.Address, "s3cret");
        Check.Equal(0, (await authorised.ListTopicsAsync()).Count);
    }

    [Test]
    public async Task LostResponsesCauseNeitherDuplicatesNorReordering()
    {
        using var dir = new TempDir();
        await using var server = await TestServer.StartAsync(dir);
        await server.Client.CreateTopicAsync(new CreateTopicRequest("t", 3));
        using var lossy = new LossyHandler(seed: 1);
        using var client = new FencepostClient(new HttpClient(lossy) { BaseAddress = server.Address });
        await using (var producer = new Producer(client, new ProducerOptions
        {
            MaxBatchRecords = 7,
            MaxAttempts = 50,
            RetryBackoff = TimeSpan.FromMilliseconds(1),
        }))
            await Task.WhenAll(Enumerable.Range(0, 600).Select(i => producer.SendAsync("t", $"key-{i % 10}", $"{i}")));

        Check.True(lossy.Lost > 10);
        var perKey = new Dictionary<string, List<int>>();
        for (var p = 0; p < 3; p++)
            foreach (var r in (await server.Client.FetchAsync("t", p, 0)).Records)
                (perKey.TryGetValue(r.Key!, out var list) ? list : perKey[r.Key!] = []).Add(int.Parse(r.Value!));
        Check.Equal(10, perKey.Count);
        foreach (var (key, values) in perKey)
            Check.Sequence(Enumerable.Range(0, 60).Select(i => i * 10 + int.Parse(key[4..])), values, key);

        var metrics = await server.Http.GetStringAsync("/metrics");
        Check.True(metrics.Contains("fencepost_records_appended_total 600\n", StringComparison.Ordinal));
        Check.True(!metrics.Contains("fencepost_duplicate_batches_total 0\n", StringComparison.Ordinal));
    }

    [Test]
    public async Task SendingToAMissingTopicFailsUntilItExists()
    {
        using var dir = new TempDir();
        await using var server = await TestServer.StartAsync(dir);
        await using var producer = new Producer(server.Client);
        var e = await Check.ThrowsAsync<FencepostException>(() => producer.SendAsync("late", "k", "v"));
        Check.Equal("unknown_topic", e.Code);
        await server.Client.CreateTopicAsync(new CreateTopicRequest("late"));
        Check.Equal(0L, (await producer.SendAsync("late", "k", "v")).BaseOffset);
    }

    [Test]
    public async Task ConsumersShareWorkAndHandOverWithoutLossOrDuplicates()
    {
        using var dir = new TempDir();
        await using var server = await TestServer.StartAsync(dir);
        await server.Client.CreateTopicAsync(new CreateTopicRequest("t", 6));
        var seen = new ConcurrentDictionary<string, int>();
        var active = new ConcurrentDictionary<TopicPartition, int>();
        var overlaps = 0;
        var options = new ConsumerOptions { SessionTimeoutMs = 2_000, FetchWait = TimeSpan.FromMilliseconds(200), MaxFetchBytes = 500 };

        (Task Task, CancellationTokenSource Stop) Start()
        {
            var stop = new CancellationTokenSource();
            return (new Consumer(server.Client, "g", ["t"], options).RunAsync(async (batch, _) =>
            {
                var tp = new TopicPartition(batch.Topic, batch.Partition);
                if (active.AddOrUpdate(tp, 1, (_, n) => n + 1) > 1) Interlocked.Increment(ref overlaps);
                await Task.Delay(5, CancellationToken.None);
                foreach (var r in batch.Records) seen.AddOrUpdate(r.Value!, 1, (_, n) => n + 1);
                active.AddOrUpdate(tp, 0, (_, n) => n - 1);
            }, stop.Token), stop);
        }

        var first = Start();
        await using var producer = new Producer(server.Client);
        var producing = Task.Run(async () =>
        {
            for (var i = 0; i < 60; i++)
            {
                await Task.WhenAll(Enumerable.Range(i * 50, 50).Select(n => producer.SendAsync("t", $"k{n}", $"{n}")));
                await Task.Delay(20);
            }
        });
        await Task.Delay(300);
        var second = Start();
        await Check.EventuallyAsync(async () =>
            (await server.Client.GetGroupAsync("g")).Members is { Count: 2 } m && m.All(x => x.Owned.Count == 3));
        first.Stop.Cancel();
        await first.Task;
        await producing;
        await Check.EventuallyAsync(async () => (await server.Client.GetGroupAsync("g")).TotalLag == 0);
        second.Stop.Cancel();
        await second.Task;

        Check.Equal(3000, seen.Count);
        Check.Equal(0, seen.Values.Count(n => n > 1), "records delivered twice");
        Check.Equal(0, overlaps);
        Check.Equal(0, (await server.Client.GetGroupAsync("g")).Members.Count);
    }

    [Test]
    public async Task AFailedHandlerStopsTheConsumerAndTheBatchIsRedelivered()
    {
        using var dir = new TempDir();
        await using var server = await TestServer.StartAsync(dir);
        await server.Client.CreateTopicAsync(new CreateTopicRequest("t"));
        await server.Client.ProduceAsync("t", 0, new ProduceRequest([new ProduceRecord("poison")]));
        var failure = await Check.ThrowsAsync<HandlerFailedException>(() =>
            new Consumer(server.Client, "g", ["t"]).RunAsync((_, _) => throw new InvalidOperationException("boom"), default));
        Check.Equal(0L, failure.Offset);

        using var stop = new CancellationTokenSource();
        string? redelivered = null;
        await new Consumer(server.Client, "g", ["t"]).RunAsync((batch, _) =>
        {
            redelivered = batch.Records.Single().Value;
            stop.Cancel();
            return Task.CompletedTask;
        }, stop.Token);
        Check.Equal("poison", redelivered);
        Check.Equal(0L, (await server.Client.GetGroupAsync("g")).TotalLag);
    }

    /// <summary>The guarantee that matters: whatever was acknowledged is still there after SIGKILL.</summary>
    [Test]
    public async Task AcknowledgedRecordsSurviveKillDuringWrites()
    {
        using var dir = new TempDir();
        var acknowledged = new ConcurrentDictionary<(int Partition, long Offset), string>();
        for (var round = 0; round < 4; round++)
        {
            var (process, address) = await StartProcessAsync(dir.Path);
            using (process)
            {
                using var client = new FencepostClient(address);
                if (round == 0) await client.CreateTopicAsync(new CreateTopicRequest("t", 2, SegmentBytes: 20_000));
                var writers = Enumerable.Range(0, 8).Select(w => Task.Run(async () =>
                {
                    for (var i = 0; ; i++)
                    {
                        try
                        {
                            var value = $"{round}-{w}-{i}-{new string('x', 100)}";
                            var result = await client.ProduceAsync("t", w % 2, new ProduceRequest([new ProduceRecord(value)]));
                            acknowledged[(result.Partition, result.BaseOffset)] = value;
                        }
                        catch (Exception e) when (e is HttpRequestException or IOException or FencepostException)
                        {
                            return;
                        }
                    }
                })).ToList();
                await Task.Delay(700);
                process.Kill();
                await process.WaitForExitAsync();
                await Task.WhenAll(writers);
            }
        }

        Check.True(acknowledged.Count > 200, $"only {acknowledged.Count} records were acknowledged");
        await using var server = await TestServer.StartAsync(dir);
        var stored = new Dictionary<(int, long), string?>();
        for (var p = 0; p < 2; p++)
        {
            var end = (await server.Client.GetTopicAsync("t")).Partitions[p].HighWatermark;
            for (long next = 0; next < end;)
            {
                var batch = await server.Client.FetchAsync("t", p, next);
                foreach (var r in batch.Records) stored[(p, r.Offset)] = r.Value;
                next = batch.NextOffset;
            }
        }

        foreach (var (position, value) in acknowledged) Check.Equal(value, stored.GetValueOrDefault(position));
    }

    private static async Task<(Process Process, Uri Address)> StartProcessAsync(string dataDir)
    {
        var port = FreePort();
        var info = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (var a in new[]
        {
            "exec",
            "--runtimeconfig", Path.Combine(AppContext.BaseDirectory, "Fencepost.Server.runtimeconfig.json"),
            typeof(FencepostApp).Assembly.Location,
            $"--Fencepost:DataDir={dataDir}",
            $"--urls=http://127.0.0.1:{port}",
            "--Logging:LogLevel:Default=None",
        })
            info.ArgumentList.Add(a);
        var process = Process.Start(info)!;
        process.OutputDataReceived += (_, _) => { };
        process.ErrorDataReceived += (_, e) => { if (e.Data is not null) Console.Error.WriteLine(e.Data); };
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        var address = new Uri($"http://127.0.0.1:{port}/");
        using var http = new HttpClient { BaseAddress = address };
        await Check.EventuallyAsync(async () =>
        {
            if (process.HasExited) throw new AssertionException($"broker exited with code {process.ExitCode}");
            try
            {
                return (await http.GetAsync("healthz")).IsSuccessStatusCode;
            }
            catch (HttpRequestException)
            {
                return false;
            }
        });
        return (process, address);
    }

    private static int FreePort()
    {
        using var listener = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
