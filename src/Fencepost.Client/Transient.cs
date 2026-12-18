namespace Fencepost.Client;

internal static class Transient
{
    /// <summary>Connection failures, timeouts and 5xx responses.</summary>
    public static bool Is(Exception e) => e switch
    {
        FencepostException f => f.IsTransient,
        HttpRequestException => true,
        TaskCanceledException { InnerException: TimeoutException } => true,
        IOException => true,
        _ => false,
    };

    /// <summary>Exponential with full jitter, capped at two seconds.</summary>
    public static TimeSpan Backoff(TimeSpan unit, int attempt)
    {
        var ceiling = Math.Min(2000, unit.TotalMilliseconds * Math.Pow(2, attempt - 1));
        return TimeSpan.FromMilliseconds(ceiling * (0.5 + Random.Shared.NextDouble() / 2));
    }
}
