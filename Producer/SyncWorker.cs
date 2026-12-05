using Microsoft.EntityFrameworkCore;

namespace Producer;

public class SyncWorker(IServiceScopeFactory scopes, KafkaPublisher publisher, ILogger<SyncWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken token)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(3));
        while (await timer.WaitForNextTickAsync(token))
        {
            try
            {
                await SyncAsync(token);
            }
            catch (Exception ex) when (!token.IsCancellationRequested)
            {
                logger.LogError("Sync failed, will retry: {Error}", ex.Message);
            }
        }
    }

    private async Task SyncAsync(CancellationToken token)
    {
        using var scope = scopes.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        var state = await db.SyncStates.SingleAsync(token);
        var limit = DateTime.UtcNow.AddSeconds(-1);

        var items = await db.Inventory.AsNoTracking()
            .Where(x => x.UpdatedAt > state.LastProcessedTime && x.UpdatedAt <= limit)
            .OrderBy(x => x.UpdatedAt)
            .ToListAsync(token);
        if (items.Count == 0)
        {
            return;
        }

        foreach (var item in items)
        {
            await publisher.PublishAsync(item, token);
        }

        state.LastProcessedTime = items[^1].UpdatedAt;
        await db.SaveChangesAsync(token);
    }
}
