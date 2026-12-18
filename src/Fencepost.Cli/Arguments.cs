namespace Fencepost.Cli;

public sealed class UsageException(string message) : Exception(message);

/// <summary>Minimal parser: positionals, "--name value" options and "--flag" switches.</summary>
public sealed class Arguments
{
    private static readonly HashSet<string> Switches = ["compact", "from-beginning", "help"];
    private readonly Dictionary<string, string> _options = [];
    private readonly HashSet<string> _used = [];
    private readonly Queue<string> _positionals = new();

    public Arguments(IEnumerable<string> args)
    {
        using var e = args.GetEnumerator();
        while (e.MoveNext())
        {
            if (!e.Current.StartsWith("--", StringComparison.Ordinal))
            {
                _positionals.Enqueue(e.Current);
                continue;
            }

            var name = e.Current[2..];
            if (Switches.Contains(name)) _options[name] = "true";
            else if (e.MoveNext()) _options[name] = e.Current;
            else throw new UsageException($"--{name} needs a value.");
        }
    }

    public string Next(string what) =>
        _positionals.TryDequeue(out var value) ? value : throw new UsageException($"Missing {what}.");

    public string? NextOrNull() => _positionals.TryDequeue(out var value) ? value : null;

    public string? Get(string name)
    {
        _used.Add(name);
        return _options.GetValueOrDefault(name);
    }

    public bool Has(string name) => Get(name) is not null;

    public long? GetLong(string name) => Get(name) is not { } text ? null
        : long.TryParse(text, out var value) ? value
        : throw new UsageException($"--{name} must be a number.");

    public int GetInt(string name, int fallback) =>
        GetLong(name) is not { } value ? fallback
        : value is >= 0 and <= int.MaxValue ? (int)value
        : throw new UsageException($"--{name} is out of range.");

    /// <summary>Call once options are read, so that a typo is an error and not silently ignored.</summary>
    public void EnsureAllUsed()
    {
        if (_options.Keys.FirstOrDefault(k => !_used.Contains(k)) is { } unknown)
            throw new UsageException($"Unknown option --{unknown}.");
        if (_positionals.TryPeek(out var extra)) throw new UsageException($"Unexpected argument '{extra}'.");
    }
}
