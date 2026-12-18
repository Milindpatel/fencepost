using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Fencepost.Contracts;

namespace Fencepost.Client;

/// <summary>An error response from the broker, with its stable error code.</summary>
public sealed class FencepostException(HttpStatusCode status, string code, string message) : Exception(message)
{
    public HttpStatusCode Status { get; } = status;
    public string Code { get; } = code;

    /// <summary>True when sending the same request again might work.</summary>
    public bool IsTransient => (int)Status >= 500;
}

/// <summary>Thin typed wrapper over the HTTP API. No retries: those belong to the producer and consumer.</summary>
public sealed class FencepostClient : IDisposable
{
    private readonly HttpClient _http;

    public FencepostClient(Uri baseAddress, string? apiKey = null)
    {
        _http = new HttpClient { BaseAddress = baseAddress, Timeout = TimeSpan.FromSeconds(60) };
        if (!string.IsNullOrEmpty(apiKey)) _http.DefaultRequestHeaders.Add("X-Api-Key", apiKey);
    }

    /// <summary>For custom handlers, e.g. fault injection in tests.</summary>
    public FencepostClient(HttpClient http) => _http = http;

    public Task<TopicInfo> CreateTopicAsync(CreateTopicRequest request, CancellationToken ct = default) =>
        SendAsync<TopicInfo>(HttpMethod.Post, "v1/topics", request, ct);

    public Task<List<TopicInfo>> ListTopicsAsync(CancellationToken ct = default) =>
        SendAsync<List<TopicInfo>>(HttpMethod.Get, "v1/topics", null, ct);

    public Task<TopicInfo> GetTopicAsync(string topic, CancellationToken ct = default) =>
        SendAsync<TopicInfo>(HttpMethod.Get, $"v1/topics/{Escape(topic)}", null, ct);

    public Task DeleteTopicAsync(string topic, CancellationToken ct = default) =>
        SendAsync<object?>(HttpMethod.Delete, $"v1/topics/{Escape(topic)}", null, ct);

    public async Task<ProduceResult> ProduceAsync(
        string topic, int partition, ProduceRequest request, CancellationToken ct = default) =>
        (await SendAsync<ProduceResponse>(
            HttpMethod.Post, $"v1/topics/{Escape(topic)}/partitions/{partition}/records", request, ct)).Results[0];

    public Task<FetchResponse> FetchAsync(
        string topic, int partition, long offset, TimeSpan wait = default, int maxBytes = 1024 * 1024, CancellationToken ct = default) =>
        SendAsync<FetchResponse>(
            HttpMethod.Get,
            $"v1/topics/{Escape(topic)}/partitions/{partition}/records?offset={offset}&waitMs={(int)wait.TotalMilliseconds}&maxBytes={maxBytes}",
            null,
            ct);

    public Task<OffsetResponse> OffsetForTimestampAsync(
        string topic, int partition, long timestampMs, CancellationToken ct = default) =>
        SendAsync<OffsetResponse>(
            HttpMethod.Get, $"v1/topics/{Escape(topic)}/partitions/{partition}/offsets?timestamp={timestampMs}", null, ct);

    public Task<HeartbeatResponse> HeartbeatAsync(string group, HeartbeatRequest request, CancellationToken ct = default) =>
        SendAsync<HeartbeatResponse>(HttpMethod.Post, $"v1/groups/{Escape(group)}/heartbeat", request, ct);

    public Task CommitAsync(string group, CommitRequest request, CancellationToken ct = default) =>
        SendAsync<object?>(HttpMethod.Post, $"v1/groups/{Escape(group)}/commit", request, ct);

    public Task LeaveAsync(string group, string memberId, CancellationToken ct = default) =>
        SendAsync<object?>(HttpMethod.Post, $"v1/groups/{Escape(group)}/leave", new LeaveRequest(memberId), ct);

    public Task ResetOffsetsAsync(string group, IReadOnlyList<OffsetCommit> offsets, CancellationToken ct = default) =>
        SendAsync<object?>(HttpMethod.Put, $"v1/groups/{Escape(group)}/offsets", new ResetOffsetsRequest(offsets), ct);

    public Task<List<GroupInfo>> ListGroupsAsync(CancellationToken ct = default) =>
        SendAsync<List<GroupInfo>>(HttpMethod.Get, "v1/groups", null, ct);

    public Task<GroupInfo> GetGroupAsync(string group, CancellationToken ct = default) =>
        SendAsync<GroupInfo>(HttpMethod.Get, $"v1/groups/{Escape(group)}", null, ct);

    public void Dispose() => _http.Dispose();

    private static string Escape(string segment) => Uri.EscapeDataString(segment);

    private async Task<T> SendAsync<T>(HttpMethod method, string path, object? body, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(method, path);
        if (body is not null) request.Content = JsonContent.Create(body, body.GetType());
        using var response = await _http.SendAsync(request, ct);
        if (!response.IsSuccessStatusCode) throw await ToExceptionAsync(response, ct);
        if (response.StatusCode == HttpStatusCode.NoContent) return default!;
        return await response.Content.ReadFromJsonAsync<T>(ct)
            ?? throw new FencepostException(HttpStatusCode.BadGateway, "bad_response", "The broker sent an empty response.");
    }

    private static async Task<FencepostException> ToExceptionAsync(HttpResponseMessage response, CancellationToken ct)
    {
        try
        {
            var problem = await response.Content.ReadFromJsonAsync<JsonElement>(ct);
            return new FencepostException(
                response.StatusCode,
                problem.GetProperty("code").GetString() ?? "unknown",
                problem.GetProperty("detail").GetString() ?? "Request failed.");
        }
        catch (Exception e) when (e is JsonException or KeyNotFoundException or InvalidOperationException or NotSupportedException)
        {
            // Something other than the broker answered, e.g. a proxy.
            return new FencepostException(response.StatusCode, "http_error", $"HTTP {(int)response.StatusCode}.");
        }
    }
}
