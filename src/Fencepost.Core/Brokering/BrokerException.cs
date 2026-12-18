namespace Fencepost.Core.Brokering;

public enum ErrorKind
{
    Invalid,
    NotFound,
    Conflict,
    Unavailable,
}

/// <summary>An error the caller can act on. The code is stable and part of the API.</summary>
public sealed class BrokerException(ErrorKind kind, string code, string message) : Exception(message)
{
    public ErrorKind Kind { get; } = kind;
    public string Code { get; } = code;

    public static BrokerException UnknownTopic(string topic) =>
        new(ErrorKind.NotFound, "unknown_topic", $"Topic '{topic}' does not exist.");

    public static BrokerException Invalid(string message) => new(ErrorKind.Invalid, "invalid_request", message);
}
