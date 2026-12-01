using System.Collections.Concurrent;
using StackExchange.Redis;

namespace Mesh.Relay.Admin;

/// <summary>Remembers admin requests that were accepted, so each signed request works only once.</summary>
public interface IRelayAdminReplayGuard
{
    /// <summary>True the first time <paramref name="key"/> is used within <paramref name="lifetime"/>.</summary>
    Task<bool> TryUseAsync(string key, TimeSpan lifetime, CancellationToken ct = default);
}

/// <summary>Single-instance replay guard.</summary>
public sealed class InMemoryRelayAdminReplayGuard(TimeProvider clock) : IRelayAdminReplayGuard
{
    private readonly ConcurrentDictionary<string, DateTimeOffset> used = new(StringComparer.Ordinal);
    private long nextPurgeTicks;

    public Task<bool> TryUseAsync(string key, TimeSpan lifetime, CancellationToken ct = default)
    {
        var now = clock.GetUtcNow();
        if (now.UtcTicks >= Interlocked.Read(ref nextPurgeTicks))
        {
            Interlocked.Exchange(ref nextPurgeTicks, (now + TimeSpan.FromMinutes(1)).UtcTicks);
            foreach (var (entry, expires) in used.ToArray())
                if (expires <= now) used.TryRemove(new KeyValuePair<string, DateTimeOffset>(entry, expires));
        }
        if (used.TryGetValue(key, out var existing) && existing > now) return Task.FromResult(false);
        if (used.TryAdd(key, now + lifetime)) return Task.FromResult(true);
        // An expired entry is replaced; a live one added at the same moment wins.
        return Task.FromResult(used.TryGetValue(key, out existing) && existing <= now
                               && used.TryUpdate(key, now + lifetime, existing));
    }
}

/// <summary>Replay guard shared by every Relay instance through Redis.</summary>
public sealed class RedisRelayAdminReplayGuard : IRelayAdminReplayGuard
{
    private readonly string connectionString;
    private readonly SemaphoreSlim connectLock = new(1, 1);
    private volatile ConnectionMultiplexer? mux;

    public RedisRelayAdminReplayGuard(string connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new ArgumentException("A Redis connection string is required.", nameof(connectionString));
        this.connectionString = connectionString;
    }

    public async Task<bool> TryUseAsync(string key, TimeSpan lifetime, CancellationToken ct = default)
    {
        var db = await DbAsync(ct).ConfigureAwait(false);
        return await db.StringSetAsync($"mesh:admin-request:{key}", 1, lifetime, When.NotExists).ConfigureAwait(false);
    }

    private async Task<IDatabase> DbAsync(CancellationToken ct)
    {
        if (mux is { IsConnected: true }) return mux.GetDatabase();
        await connectLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (mux is null || !mux.IsConnected)
            {
                var replacement = await ConnectionMultiplexer.ConnectAsync(connectionString).ConfigureAwait(false);
                var previous = mux;
                mux = replacement;
                previous?.Dispose();
            }
        }
        finally
        {
            connectLock.Release();
        }
        return mux.GetDatabase();
    }
}
