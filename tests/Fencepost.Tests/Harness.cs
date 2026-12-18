using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace Fencepost.Tests;

[AttributeUsage(AttributeTargets.Method)]
public sealed class TestAttribute : Attribute;

public sealed class AssertionException(string message) : Exception(message);

public static class Check
{
    public static void Equal<T>(T expected, T actual, [CallerArgumentExpression(nameof(actual))] string? what = null)
    {
        if (!EqualityComparer<T>.Default.Equals(expected, actual))
            throw new AssertionException($"{what}: expected {expected}, got {actual}");
    }

    public static void Sequence<T>(
        IEnumerable<T> expected, IEnumerable<T> actual, [CallerArgumentExpression(nameof(actual))] string? what = null)
    {
        T[] e = [.. expected], a = [.. actual];
        if (!e.SequenceEqual(a))
            throw new AssertionException($"{what}: expected [{string.Join(", ", e)}], got [{string.Join(", ", a)}]");
    }

    public static void True(bool condition, [CallerArgumentExpression(nameof(condition))] string? what = null)
    {
        if (!condition) throw new AssertionException($"expected to be true: {what}");
    }

    public static async Task<TException> ThrowsAsync<TException>(Func<Task> action) where TException : Exception
    {
        try
        {
            await action();
        }
        catch (TException e)
        {
            return e;
        }

        throw new AssertionException($"expected {typeof(TException).Name}, but nothing was thrown");
    }

    public static Task<TException> ThrowsAsync<TException>(Action action) where TException : Exception =>
        ThrowsAsync<TException>(() =>
        {
            action();
            return Task.CompletedTask;
        });

    /// <summary>Polls until the condition holds. For waiting on other threads without fixed sleeps.</summary>
    public static async Task EventuallyAsync(
        Func<Task<bool>> condition, int timeoutMs = 20_000, [CallerArgumentExpression(nameof(condition))] string? what = null)
    {
        var watch = Stopwatch.StartNew();
        while (!await condition())
        {
            if (watch.ElapsedMilliseconds > timeoutMs) throw new AssertionException($"timed out waiting for: {what}");
            await Task.Delay(20);
        }
    }
}

public sealed class ManualTime : TimeProvider
{
    private long _ms = 1_700_000_000_000;
    public override long TimestampFrequency => 1000;
    public override DateTimeOffset GetUtcNow() => DateTimeOffset.FromUnixTimeMilliseconds(Interlocked.Read(ref _ms));
    public override long GetTimestamp() => Interlocked.Read(ref _ms);
    public void Advance(long ms) => Interlocked.Add(ref _ms, ms);
}

public sealed class TempDir : IDisposable
{
    public string Path { get; } = Directory.CreateTempSubdirectory("fencepost-test-").FullName;
    public string Sub(string name) => System.IO.Path.Combine(Path, name);
    public void Dispose() => Directory.Delete(Path, recursive: true);

    public string Copy()
    {
        var target = Directory.CreateTempSubdirectory("fencepost-copy-").FullName;
        foreach (var file in Directory.GetFiles(Path))
            File.Copy(file, System.IO.Path.Combine(target, System.IO.Path.GetFileName(file)));
        return target;
    }
}

/// <summary>Runs every [Test] method in the assembly. Usage: dotnet run --project tests/Fencepost.Tests [filter]</summary>
public static class Runner
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(90);

    public static async Task<int> Main(string[] args)
    {
        var tests = Assembly.GetExecutingAssembly().GetTypes()
            .SelectMany(t => t.GetMethods().Where(m => m.GetCustomAttribute<TestAttribute>() is not null))
            .Select(m => (Name: $"{m.DeclaringType!.Name}.{m.Name}", Method: m))
            .Where(t => args.Length == 0 || t.Name.Contains(args[0], StringComparison.OrdinalIgnoreCase))
            .OrderBy(t => t.Name, StringComparer.Ordinal)
            .ToList();
        if (tests.Count == 0)
        {
            Console.Error.WriteLine("No tests matched.");
            return 2;
        }

        var failures = 0;
        foreach (var (name, method) in tests)
        {
            var watch = Stopwatch.StartNew();
            try
            {
                // Task.Run so that a test which blocks synchronously still hits the timeout.
                await Task.Run(async () =>
                {
                    var instance = Activator.CreateInstance(method.DeclaringType!);
                    if (method.Invoke(instance, BindingFlags.DoNotWrapExceptions, null, null, null) is Task task) await task;
                }).WaitAsync(Timeout);
                Console.WriteLine($"  pass  {name} ({watch.ElapsedMilliseconds} ms)");
            }
            catch (Exception e)
            {
                failures++;
                Console.WriteLine($"  FAIL  {name} ({watch.ElapsedMilliseconds} ms)");
                Console.WriteLine($"        {e.ToString().ReplaceLineEndings("\n        ")}");
            }
        }

        Console.WriteLine($"\n{tests.Count - failures} passed, {failures} failed");
        return failures == 0 ? 0 : 1;
    }
}
