using System.Collections.Concurrent;
using System.Globalization;
using Mesh.Relay.Storage;

namespace Mesh.Relay.Messages;

/// <summary>
/// Counts inbox work per account and month in memory, so the hot path never writes a counter to
/// Cosmos. <see cref="RelayUsageFlusher"/> adds the deltas to <see cref="IRelayAdminStore"/> periodically.
/// </summary>
public sealed class RelayUsageMeter(IRelayAdminStore store, TimeProvider clock, ILogger<RelayUsageMeter> logger)
{
    private readonly ConcurrentDictionary<(string Month, string Handle), RelayUsage> pending = new();

    public static string MonthOf(DateTimeOffset at) => at.UtcDateTime.ToString("yyyy-MM", CultureInfo.InvariantCulture);

    public string CurrentMonth => MonthOf(clock.GetUtcNow());

    public void Record(string handle, RelayUsage delta)
    {
        if (delta.IsZero || string.IsNullOrWhiteSpace(handle)) return;
        pending.AddOrUpdate((CurrentMonth, handle), delta, (_, existing) => existing.Add(delta));
    }

    /// <summary>Usage not yet flushed on this instance.</summary>
    public RelayUsage Pending(string month, string handle)
        => pending.TryGetValue((month, handle), out var usage) ? usage : RelayUsage.Zero;

    /// <summary>Every account's usage not yet flushed on this instance.</summary>
    public IReadOnlyList<(string Month, string Handle, RelayUsage Usage)> PendingAll()
        => pending.Select(entry => (entry.Key.Month, entry.Key.Handle, entry.Value)).ToArray();

    public async Task FlushAsync(CancellationToken ct = default)
    {
        foreach (var key in pending.Keys.ToArray())
        {
            if (!pending.TryRemove(key, out var delta)) continue;
            try
            {
                await store.AddUsageAsync(key.Month, key.Handle, delta, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                pending.AddOrUpdate(key, delta, (_, existing) => existing.Add(delta));
                logger.LogWarning(ex, "usage flush failed; kept for the next flush");
                return;
            }
        }
    }
}

/// <summary>Flushes <see cref="RelayUsageMeter"/> and <see cref="RelayLastOnline"/> on an interval and once more at shutdown.</summary>
public sealed class RelayUsageFlusher(RelayUsageMeter meter, RelayLastOnline lastOnline, RelayMessagingOptions options) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                await Task.Delay(options.UsageFlushInterval, stoppingToken).ConfigureAwait(false);
                await meter.FlushAsync(stoppingToken).ConfigureAwait(false);
                await lastOnline.FlushAsync(ct: stoppingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken).ConfigureAwait(false);
        await meter.FlushAsync(cancellationToken).ConfigureAwait(false);
        await lastOnline.FlushAsync(all: true, cancellationToken).ConfigureAwait(false);
    }
}
