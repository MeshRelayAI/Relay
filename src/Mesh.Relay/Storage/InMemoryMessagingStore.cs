using System.Collections.Concurrent;

namespace Mesh.Relay.Storage;

/// <summary>
/// In-memory Messages v2 inbox, usage counters and audit log for a single relay instance without
/// Cosmos. State is lost on restart. Request units are estimates of what Cosmos would charge.
/// </summary>
public sealed class InMemoryMessagingStore(TimeProvider? clock = null) : IInboxStore, IRelayAdminStore
{
    public const double EstimatedWriteRequestUnits = 10;
    public const double EstimatedQueryRequestUnits = 3;
    public const double EstimatedDeleteRequestUnits = 6;
    private const int MaxAuditEntries = 2000;

    private readonly TimeProvider time = clock ?? TimeProvider.System;
    private readonly ConcurrentDictionary<string, List<StoredInboxItem>> inboxes = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, RelayUsage> usage = new(StringComparer.Ordinal);
    private readonly List<StoredAuditEntry> audit = new();

    public Task<InboxPutResult> PutAsync(StoredInboxItem item, InboxLimits limits, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(item);
        ArgumentNullException.ThrowIfNull(limits);
        var list = inboxes.GetOrAdd(item.Handle, static _ => new List<StoredInboxItem>());
        lock (list)
        {
            Purge(list, time.GetUtcNow());
            if (list.Any(existing => string.Equals(existing.Id, item.Id, StringComparison.Ordinal)
                                     && string.Equals(existing.FromHandle, item.FromHandle, StringComparison.Ordinal)))
                return Task.FromResult(new InboxPutResult(InboxPutOutcome.Duplicate, EstimatedQueryRequestUnits));
            if (list.Count >= limits.MaxItems || list.Sum(existing => (long)existing.Bytes) + item.Bytes > limits.MaxBytes)
                return Task.FromResult(new InboxPutResult(InboxPutOutcome.Full, EstimatedQueryRequestUnits));
            if (list.Count(existing => string.Equals(existing.FromHandle, item.FromHandle, StringComparison.Ordinal))
                >= limits.MaxItemsPerSender)
                return Task.FromResult(new InboxPutResult(InboxPutOutcome.SenderFull, EstimatedQueryRequestUnits));
            list.Add(item);
            return Task.FromResult(new InboxPutResult(
                InboxPutOutcome.Stored, EstimatedQueryRequestUnits + EstimatedWriteRequestUnits));
        }
    }

    public Task<InboxReadResult> ReadAsync(
        string handle, string deviceId, int max, DateTimeOffset now, CancellationToken ct = default)
    {
        if (!inboxes.TryGetValue(handle, out var list))
            return Task.FromResult(new InboxReadResult(Array.Empty<StoredInboxItem>(), false, EstimatedQueryRequestUnits));
        lock (list)
        {
            Purge(list, now);
            var addressed = list
                .Where(item => item.ToDevices.Contains(deviceId, StringComparer.Ordinal))
                .OrderBy(item => item.AcceptedAt)
                .ThenBy(item => item.Id, StringComparer.Ordinal)
                .ToList();
            var page = addressed.Take(Math.Max(1, max)).ToArray();
            return Task.FromResult(new InboxReadResult(page, addressed.Count > page.Length, EstimatedQueryRequestUnits));
        }
    }

    public Task<(StoredInboxItem? Item, double RequestUnits)> PeekAsync(
        string handle, string deviceId, string inboxRef, DateTimeOffset now, CancellationToken ct = default)
    {
        if (!inboxes.TryGetValue(handle, out var list))
            return Task.FromResult<(StoredInboxItem?, double)>((null, EstimatedQueryRequestUnits));
        lock (list)
        {
            Purge(list, now);
            var item = list.FirstOrDefault(candidate =>
                string.Equals(Mesh.Shared.MessagePushProtocol.InboxRef(candidate.FromHandle, candidate.Id), inboxRef, StringComparison.Ordinal)
                && candidate.ToDevices.Contains(deviceId, StringComparer.Ordinal));
            return Task.FromResult<(StoredInboxItem?, double)>((item, 1));
        }
    }

    public Task<InboxDeleteResult> DeleteAsync(
        string handle, string deviceId, IReadOnlyCollection<string> ids, CancellationToken ct = default)
    {
        if (!inboxes.TryGetValue(handle, out var list)) return Task.FromResult(new InboxDeleteResult(0, 0));
        var wanted = ids.ToHashSet(StringComparer.Ordinal);
        lock (list)
        {
            var removed = list.RemoveAll(item =>
                wanted.Contains(item.Id) && item.ToDevices.Contains(deviceId, StringComparer.Ordinal));
            return Task.FromResult(new InboxDeleteResult(removed, removed * EstimatedDeleteRequestUnits));
        }
    }

    public Task<InboxStats> GetStatsAsync(string handle, DateTimeOffset now, CancellationToken ct = default)
    {
        if (!inboxes.TryGetValue(handle, out var list)) return Task.FromResult(new InboxStats(0, 0));
        lock (list)
        {
            Purge(list, now);
            return Task.FromResult(new InboxStats(list.Count, list.Sum(item => (long)item.Bytes)));
        }
    }

    public Task<int> DeleteAllAsync(string handle, CancellationToken ct = default)
    {
        if (!inboxes.TryRemove(handle, out var list)) return Task.FromResult(0);
        lock (list) return Task.FromResult(list.Count);
    }

    public Task AddUsageAsync(string month, string handle, RelayUsage delta, CancellationToken ct = default)
    {
        usage.AddOrUpdate(UsageKey(month, handle), delta, (_, existing) => existing.Add(delta));
        return Task.CompletedTask;
    }

    public Task<IReadOnlyDictionary<string, RelayUsage>> GetUsageAsync(
        string month, IReadOnlyCollection<string> handles, CancellationToken ct = default)
    {
        var result = new Dictionary<string, RelayUsage>(StringComparer.Ordinal);
        foreach (var handle in handles)
            if (usage.TryGetValue(UsageKey(month, handle), out var value)) result[handle] = value;
        return Task.FromResult<IReadOnlyDictionary<string, RelayUsage>>(result);
    }

    public Task AppendAuditAsync(StoredAuditEntry entry, CancellationToken ct = default)
    {
        lock (audit)
        {
            audit.Add(entry);
            if (audit.Count > MaxAuditEntries) audit.RemoveRange(0, audit.Count - MaxAuditEntries);
        }
        return Task.CompletedTask;
    }

    public Task<IReadOnlyList<StoredAuditEntry>> ListAuditAsync(int max, CancellationToken ct = default)
    {
        lock (audit)
            return Task.FromResult<IReadOnlyList<StoredAuditEntry>>(
                audit.OrderByDescending(entry => entry.At).Take(Math.Max(1, max)).ToArray());
    }

    private static void Purge(List<StoredInboxItem> list, DateTimeOffset now)
        => list.RemoveAll(item => item.ExpiresAt <= now);

    private static string UsageKey(string month, string handle) => month + "|" + handle;
}
