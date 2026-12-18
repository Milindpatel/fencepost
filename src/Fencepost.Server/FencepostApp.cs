using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Fencepost.Core.Brokering;
using Fencepost.Core.Storage;
using Microsoft.AspNetCore.Diagnostics;

namespace Fencepost.Server;

public sealed class FencepostSettings
{
    public string DataDir { get; set; } = "data";
    public string? ApiKey { get; set; }
    public long SegmentBytes { get; set; } = 64 * 1024 * 1024;
    public double MaintenanceIntervalSeconds { get; set; } = 30;
}

public static class FencepostApp
{
    private const long MaxRequestBytes = 24 * 1024 * 1024;

    public static async Task<WebApplication> BuildAsync(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        var settings = builder.Configuration.GetSection("Fencepost").Get<FencepostSettings>() ?? new FencepostSettings();
        if (settings.MaintenanceIntervalSeconds <= 0)
            throw new InvalidOperationException("Fencepost:MaintenanceIntervalSeconds must be positive.");

        builder.WebHost.ConfigureKestrel(k => k.Limits.MaxRequestBodySize = MaxRequestBytes);
        builder.Services.ConfigureHttpJsonOptions(o =>
        {
            o.SerializerOptions.RespectNullableAnnotations = true;
            o.SerializerOptions.RespectRequiredConstructorParameters = true;
        });
        builder.Services.Configure<RouteHandlerOptions>(o => o.ThrowOnBadRequest = true);
        builder.Services.AddProblemDetails();

        var broker = await Broker.OpenAsync(new BrokerOptions
        {
            DataDir = Path.GetFullPath(settings.DataDir),
            Log = new LogOptions { SegmentBytes = settings.SegmentBytes },
        });

        // Registered through a factory so that the container disposes it, which flushes and releases the lock.
        builder.Services.AddSingleton(_ => broker);
        builder.Services.AddSingleton(settings);
        builder.Services.AddHostedService<MaintenanceService>();

        var app = builder.Build();
        app.Services.GetRequiredService<Broker>();
        if (broker.TornBytesRemoved > 0)
            app.Logger.LogWarning(
                "Recovered from an unclean shutdown: {Bytes} bytes of incomplete writes were set aside in .torn files",
                broker.TornBytesRemoved);

        app.UseExceptionHandler(new ExceptionHandlerOptions
        {
            ExceptionHandler = WriteProblemAsync,

            // Caller mistakes are part of normal operation and should not fill the error log.
            SuppressDiagnosticsCallback = c => c.Exception is BrokerException or BadHttpRequestException,
        });
        if (!string.IsNullOrEmpty(settings.ApiKey)) app.Use(RequireApiKey(settings.ApiKey));
        app.MapFencepostApi();
        return app;
    }

    private static async Task WriteProblemAsync(HttpContext context)
    {
        var error = context.Features.Get<IExceptionHandlerFeature>()?.Error;
        var (status, code, detail) = error switch
        {
            BrokerException e => (StatusFor(e.Kind), e.Code, e.Message),
            BadHttpRequestException { InnerException: JsonException json } =>
                (StatusCodes.Status400BadRequest, "invalid_json", json.Message),
            BadHttpRequestException e => (e.StatusCode, "invalid_request", e.Message),
            CorruptLogException e => (StatusCodes.Status500InternalServerError, "corrupt_log", e.Message),
            _ => (StatusCodes.Status500InternalServerError, "internal_error", "An unexpected error occurred."),
        };
        context.Response.StatusCode = status;
        await Results.Problem(detail, statusCode: status, extensions: new Dictionary<string, object?> { ["code"] = code })
            .ExecuteAsync(context);
    }

    private static int StatusFor(ErrorKind kind) => kind switch
    {
        ErrorKind.Invalid => StatusCodes.Status400BadRequest,
        ErrorKind.NotFound => StatusCodes.Status404NotFound,
        ErrorKind.Conflict => StatusCodes.Status409Conflict,
        _ => StatusCodes.Status503ServiceUnavailable,
    };

    private static Func<HttpContext, RequestDelegate, Task> RequireApiKey(string apiKey)
    {
        var expected = SHA256.HashData(Encoding.UTF8.GetBytes(apiKey));
        return async (context, next) =>
        {
            // The dashboard page itself holds no data, and health checks come from orchestrators.
            if (context.Request.Path == "/" || context.Request.Path == "/healthz")
            {
                await next(context);
                return;
            }

            var supplied = SHA256.HashData(Encoding.UTF8.GetBytes(context.Request.Headers["X-Api-Key"].ToString()));
            if (CryptographicOperations.FixedTimeEquals(supplied, expected))
            {
                await next(context);
                return;
            }

            await Results.Problem(
                "Send a valid X-Api-Key header.",
                statusCode: StatusCodes.Status401Unauthorized,
                extensions: new Dictionary<string, object?> { ["code"] = "unauthorized" }).ExecuteAsync(context);
        };
    }
}
