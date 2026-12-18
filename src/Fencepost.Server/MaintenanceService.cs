using Fencepost.Core.Brokering;

namespace Fencepost.Server;

/// <summary>Periodically applies retention, compaction and group expiry.</summary>
public sealed class MaintenanceService(Broker broker, FencepostSettings settings, ILogger<MaintenanceService> logger)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(settings.MaintenanceIntervalSeconds));
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                try
                {
                    await broker.RunMaintenanceAsync(
                        (partition, e) => logger.LogError(e, "Maintenance failed for partition {Partition}", partition),
                        stoppingToken);
                }
                catch (Exception e) when (e is not OperationCanceledException)
                {
                    logger.LogError(e, "Maintenance pass failed");
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Shutting down.
        }
    }
}
