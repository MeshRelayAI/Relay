using System.Collections.Concurrent;
using Mesh.Relay.Storage;

namespace Mesh.Relay.Messages;

/// <summary>
/// Remembers when each account was last online, and in which UTC months it was online, for Mesh Admin.
/// Connects, disconnects and open sockets are noted in memory; <see cref="FlushAsync"/> saves an account's
/// time at most once per <see cref="RelayMessagingOptions.LastOnlineWriteInterval"/>, and marks each month
/// once per account on this instance, so reconnects cost no Cosmos writes.
/// </summary>
public sealed class RelayLastOnline(
    IRelayAdminStore store,
    RelayMessagingOptions options,
    TimeProvider clock,
    ILogger<RelayLastOnline> logger)
{
    private readonly ConcurrentDictionary<string, DateTimeOffset> pending = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTimeOffset> savedAt = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string Month, string Handle), byte> monthsPending = new();
    private readonly ConcurrentDictionary<(string Month, string Handle), byte> monthsMarked = new();

    public void Seen(string handle)
    {
        if (string.IsNullOrWhiteSpace(handle)) return;
        var now = clock.GetUtcNow();
        pending.AddOrUpdate(handle, now, (_, existing) => existing > now ? existing : now);
        var month = (RelayUsageMeter.MonthOf(now), handle);
        if (!monthsMarked.ContainsKey(month)) monthsPending.TryAdd(month, 0);
    }

    /// <summary>The newest time not yet saved on this instance.</summary>
    public DateTimeOffset? Pending(string handle) => pending.TryGetValue(handle, out var at) ? at : null;

    /// <summary>Months in which accounts were seen online that this instance has not saved yet.</summary>
    public IReadOnlyList<(string Month, string Handle)> PendingOnlineMonths() => monthsPending.Keys.ToArray();

    /// <summary>Drops an account's unsaved time and months (account deletion).</summary>
    public void Forget(string handle)
    {
        pending.TryRemove(handle, out _);
        savedAt.TryRemove(handle, out _);
        foreach (var key in monthsPending.Keys.Where(key => key.Handle == handle).ToArray()) monthsPending.TryRemove(key, out _);
        foreach (var key in monthsMarked.Keys.Where(key => key.Handle == handle).ToArray()) monthsMarked.TryRemove(key, out _);
    }

    /// <summary>Saves pending times and months. <paramref name="all"/> ignores the write interval (shutdown).</summary>
    public async Task FlushAsync(bool all = false, CancellationToken ct = default)
    {
        var now = clock.GetUtcNow();
        foreach (var (handle, at) in pending.ToArray())
        {
            if (!all && savedAt.TryGetValue(handle, out var saved) && now - saved < options.LastOnlineWriteInterval) continue;
            if (!pending.TryRemove(new KeyValuePair<string, DateTimeOffset>(handle, at))) continue;
            try
            {
                await store.SetLastOnlineAsync(handle, at, ct).ConfigureAwait(false);
                savedAt[handle] = now;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                pending.AddOrUpdate(handle, at, (_, existing) => existing > at ? existing : at);
                logger.LogWarning(ex, "last-online flush failed; kept for the next flush");
                return;
            }
        }

        foreach (var key in monthsPending.Keys.ToArray())
        {
            if (!monthsPending.TryRemove(key, out _) || monthsMarked.ContainsKey(key)) continue;
            try
            {
                await store.MarkOnlineAsync(key.Month, key.Handle, ct).ConfigureAwait(false);
                monthsMarked.TryAdd(key, 0);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                monthsPending.TryAdd(key, 0);
                logger.LogWarning(ex, "online-month flush failed; kept for the next flush");
                return;
            }
        }

        foreach (var (handle, saved) in savedAt.ToArray())
            if (now - saved >= options.LastOnlineWriteInterval)
                savedAt.TryRemove(new KeyValuePair<string, DateTimeOffset>(handle, saved));
        var current = RelayUsageMeter.MonthOf(now);
        foreach (var key in monthsMarked.Keys.Where(key => key.Month != current).ToArray())
            monthsMarked.TryRemove(key, out _);
    }
}
