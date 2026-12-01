using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Serialization;
using Microsoft.Azure.Cosmos;

namespace Mesh.Relay.Storage;

/// <summary>Messages v2 inbox, admin usage counters and the audit log on Cosmos DB.</summary>
public sealed partial class CosmosRelayStore : IInboxStore, IRelayAdminStore
{
    public const string InboxContainerName = "inbox";
    public const string AdminContainerName = "relay-admin";
    private const string AuditPartition = "audit";

    public async Task<bool> SetInboxEnabledAsync(string handle, bool enabled, CancellationToken ct = default)
    {
        var key = NormalizeHandle(handle);
        if (await GetHandleAsync(key, ct).ConfigureAwait(false) is null) return false;
        await MutateHandleAsync(key, doc => doc.InboxDisabled = !enabled, ct).ConfigureAwait(false);
        return true;
    }

    public async Task<HandlePage> ListHandlesAsync(string? query, string? cursor, int max, CancellationToken ct = default)
    {
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var needle = query?.Trim().TrimStart('@').ToLowerInvariant() ?? "";
        var take = Math.Clamp(max, 1, 100);
        var sql = "SELECT * FROM c WHERE (NOT IS_DEFINED(c.deleting) OR c.deleting = false) AND c.handle > @after"
                  + (needle.Length > 0 ? " AND (CONTAINS(c.handle, @q, true) OR CONTAINS(c.displayName, @q, true))" : "")
                  + " ORDER BY c.handle OFFSET 0 LIMIT @take";
        var definition = new QueryDefinition(sql)
            .WithParameter("@after", cursor ?? "")
            .WithParameter("@take", take + 1);
        if (needle.Length > 0) definition = definition.WithParameter("@q", needle);
        var docs = new List<HandleDoc>();
        using var iterator = handlesContainer.GetItemQueryIterator<HandleDoc>(definition);
        while (iterator.HasMoreResults && docs.Count <= take)
            docs.AddRange(await iterator.ReadNextAsync(ct).ConfigureAwait(false));
        var items = docs.Take(take).Select(ToStored).ToList();
        return new HandlePage(items, docs.Count > take ? items[^1].Handle : null);
    }

    public async Task<InboxPutResult> PutAsync(StoredInboxItem item, InboxLimits limits, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(item);
        ArgumentNullException.ThrowIfNull(limits);
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var partition = new PartitionKey(item.Handle);
        var counts = new QueryDefinition(
                "SELECT COUNT(1) AS n, SUM(c.bytes) AS b, SUM(c.fromHandle = @from ? 1 : 0) AS s FROM c WHERE c.expiresAtMs > @now")
            .WithParameter("@from", item.FromHandle)
            .WithParameter("@now", item.AcceptedAt.ToUnixTimeMilliseconds());
        double charge = 0;
        InboxCounts? totals = null;
        using (var iterator = inboxContainer.GetItemQueryIterator<InboxCounts>(
                   counts, requestOptions: new QueryRequestOptions { PartitionKey = partition }))
        {
            while (iterator.HasMoreResults)
            {
                var page = await iterator.ReadNextAsync(ct).ConfigureAwait(false);
                charge += page.RequestCharge;
                totals ??= page.FirstOrDefault();
            }
        }

        var count = totals?.N ?? 0;
        var bytes = totals?.B ?? 0;
        var fromSender = totals?.S ?? 0;
        if (count >= limits.MaxItems || bytes + item.Bytes > limits.MaxBytes)
            return new InboxPutResult(InboxPutOutcome.Full, charge);
        if (fromSender >= limits.MaxItemsPerSender)
            return new InboxPutResult(InboxPutOutcome.SenderFull, charge);

        var ttl = Math.Max(1, (int)Math.Ceiling((item.ExpiresAt - item.AcceptedAt).TotalSeconds));
        var doc = new InboxDoc
        {
            Id = ItemKey(item.FromHandle, item.Id),
            Handle = item.Handle,
            EnvelopeId = item.Id,
            FromHandle = item.FromHandle,
            FromDevice = item.FromDevice,
            ToDevices = item.ToDevices.ToList(),
            Class = item.Class,
            Ciphertext = item.Ciphertext,
            AcceptedAtMs = item.AcceptedAt.ToUnixTimeMilliseconds(),
            ExpiresAtMs = item.ExpiresAt.ToUnixTimeMilliseconds(),
            Bytes = item.Bytes,
            Ttl = ttl
        };
        try
        {
            var created = await inboxContainer.CreateItemAsync(doc, partition, cancellationToken: ct).ConfigureAwait(false);
            return new InboxPutResult(InboxPutOutcome.Stored, charge + created.RequestCharge);
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.Conflict)
        {
            return new InboxPutResult(InboxPutOutcome.Duplicate, charge + ex.RequestCharge);
        }
    }

    public async Task<InboxReadResult> ReadAsync(
        string handle, string deviceId, int max, DateTimeOffset now, CancellationToken ct = default)
    {
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var take = Math.Max(1, max);
        var definition = new QueryDefinition(
                "SELECT * FROM c WHERE ARRAY_CONTAINS(c.toDevices, @device) AND c.expiresAtMs > @now " +
                "ORDER BY c.acceptedAtMs OFFSET 0 LIMIT @take")
            .WithParameter("@device", deviceId)
            .WithParameter("@now", now.ToUnixTimeMilliseconds())
            .WithParameter("@take", take + 1);
        var docs = new List<InboxDoc>();
        double charge = 0;
        using var iterator = inboxContainer.GetItemQueryIterator<InboxDoc>(
            definition, requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey(handle) });
        while (iterator.HasMoreResults && docs.Count <= take)
        {
            var page = await iterator.ReadNextAsync(ct).ConfigureAwait(false);
            charge += page.RequestCharge;
            docs.AddRange(page);
        }
        var items = docs.Take(take).Select(doc => new StoredInboxItem(
            doc.EnvelopeId, doc.Handle, doc.FromHandle, doc.FromDevice, doc.ToDevices, doc.Class, doc.Ciphertext,
            DateTimeOffset.FromUnixTimeMilliseconds(doc.AcceptedAtMs),
            DateTimeOffset.FromUnixTimeMilliseconds(doc.ExpiresAtMs), doc.Bytes)).ToArray();
        return new InboxReadResult(items, docs.Count > take, charge);
    }

    public async Task<(StoredInboxItem? Item, double RequestUnits)> PeekAsync(
        string handle, string deviceId, string inboxRef, DateTimeOffset now, CancellationToken ct = default)
    {
        await EnsureInitAsync(ct).ConfigureAwait(false);
        try
        {
            var read = await inboxContainer.ReadItemAsync<InboxDoc>(inboxRef, new PartitionKey(handle), cancellationToken: ct)
                .ConfigureAwait(false);
            var doc = read.Resource;
            var item = doc.ExpiresAtMs > now.ToUnixTimeMilliseconds() && doc.ToDevices.Contains(deviceId, StringComparer.Ordinal)
                ? new StoredInboxItem(doc.EnvelopeId, doc.Handle, doc.FromHandle, doc.FromDevice, doc.ToDevices, doc.Class,
                    doc.Ciphertext, DateTimeOffset.FromUnixTimeMilliseconds(doc.AcceptedAtMs),
                    DateTimeOffset.FromUnixTimeMilliseconds(doc.ExpiresAtMs), doc.Bytes)
                : null;
            return (item, read.RequestCharge);
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            return (null, ex.RequestCharge);
        }
    }

    public async Task<InboxDeleteResult> DeleteAsync(
        string handle, string deviceId, IReadOnlyCollection<string> ids, CancellationToken ct = default)
    {
        if (ids.Count == 0) return new InboxDeleteResult(0, 0);
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var partition = new PartitionKey(handle);
        var definition = new QueryDefinition(
                "SELECT c.id FROM c WHERE ARRAY_CONTAINS(@ids, c.envelopeId) AND ARRAY_CONTAINS(c.toDevices, @device)")
            .WithParameter("@ids", ids.ToArray())
            .WithParameter("@device", deviceId);
        double charge = 0;
        var keys = new List<string>();
        using (var iterator = inboxContainer.GetItemQueryIterator<IdOnly>(
                   definition, requestOptions: new QueryRequestOptions { PartitionKey = partition }))
        {
            while (iterator.HasMoreResults)
            {
                var page = await iterator.ReadNextAsync(ct).ConfigureAwait(false);
                charge += page.RequestCharge;
                keys.AddRange(page.Select(item => item.Id));
            }
        }

        var deleted = 0;
        foreach (var key in keys)
        {
            try
            {
                var response = await inboxContainer.DeleteItemAsync<InboxDoc>(key, partition, cancellationToken: ct)
                    .ConfigureAwait(false);
                charge += response.RequestCharge;
                deleted++;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                charge += ex.RequestCharge;
            }
        }
        return new InboxDeleteResult(deleted, charge);
    }

    public async Task<InboxStats> GetStatsAsync(string handle, DateTimeOffset now, CancellationToken ct = default)
    {
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var definition = new QueryDefinition("SELECT COUNT(1) AS n, SUM(c.bytes) AS b FROM c WHERE c.expiresAtMs > @now")
            .WithParameter("@now", now.ToUnixTimeMilliseconds());
        using var iterator = inboxContainer.GetItemQueryIterator<InboxCounts>(
            definition, requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey(handle) });
        InboxCounts? totals = null;
        while (iterator.HasMoreResults)
            totals ??= (await iterator.ReadNextAsync(ct).ConfigureAwait(false)).FirstOrDefault();
        return new InboxStats(totals?.N ?? 0, totals?.B ?? 0);
    }

    public async Task<int> DeleteAllAsync(string handle, CancellationToken ct = default)
    {
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var before = await GetStatsAsync(handle, DateTimeOffset.MinValue, ct).ConfigureAwait(false);
        await DeletePartitionItemsAsync(inboxContainer, new PartitionKey(handle), "SELECT c.id FROM c", ct)
            .ConfigureAwait(false);
        return before.Count;
    }

    public async Task AddUsageAsync(string month, string handle, RelayUsage delta, CancellationToken ct = default)
    {
        if (delta.IsZero) return;
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var pk = "usage." + month;
        var id = pk + "." + handle;
        var operations = new[]
        {
            PatchOperation.Increment("/inboxWrites", delta.InboxWrites),
            PatchOperation.Increment("/inboxReads", delta.InboxReads),
            PatchOperation.Increment("/inboxDeletes", delta.InboxDeletes),
            PatchOperation.Increment("/bytesWritten", delta.BytesWritten),
            PatchOperation.Increment("/requestUnits", delta.RequestUnits)
        };
        for (var attempt = 0; attempt < 3; attempt++)
        {
            try
            {
                await adminContainer.PatchItemAsync<UsageDoc>(id, new PartitionKey(pk), operations, cancellationToken: ct)
                    .ConfigureAwait(false);
                return;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                try
                {
                    await adminContainer.CreateItemAsync(new UsageDoc
                    {
                        Id = id, Pk = pk, Handle = handle, Month = month,
                        InboxWrites = delta.InboxWrites, InboxReads = delta.InboxReads,
                        InboxDeletes = delta.InboxDeletes, BytesWritten = delta.BytesWritten,
                        RequestUnits = delta.RequestUnits
                    }, new PartitionKey(pk), cancellationToken: ct).ConfigureAwait(false);
                    return;
                }
                catch (CosmosException conflict) when (conflict.StatusCode == HttpStatusCode.Conflict)
                {
                    // Another instance created it first; patch again.
                }
            }
        }
    }

    public async Task<IReadOnlyDictionary<string, RelayUsage>> GetUsageAsync(
        string month, IReadOnlyCollection<string> handles, CancellationToken ct = default)
    {
        var result = new Dictionary<string, RelayUsage>(StringComparer.Ordinal);
        if (handles.Count == 0) return result;
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var definition = new QueryDefinition("SELECT * FROM c WHERE ARRAY_CONTAINS(@handles, c.handle)")
            .WithParameter("@handles", handles.ToArray());
        using var iterator = adminContainer.GetItemQueryIterator<UsageDoc>(
            definition, requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey("usage." + month) });
        while (iterator.HasMoreResults)
            foreach (var doc in await iterator.ReadNextAsync(ct).ConfigureAwait(false))
                result[doc.Handle] = new RelayUsage(
                    doc.InboxWrites, doc.InboxReads, doc.InboxDeletes, doc.BytesWritten, doc.RequestUnits);
        return result;
    }

    public async Task AppendAuditAsync(StoredAuditEntry entry, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        await EnsureInitAsync(ct).ConfigureAwait(false);
        await adminContainer.CreateItemAsync(new AuditDoc
        {
            Id = entry.Id, Pk = AuditPartition, AtMs = entry.At.ToUnixTimeMilliseconds(), Admin = entry.Admin,
            AdminDevice = entry.AdminDevice, Action = entry.Action, Target = entry.Target,
            Before = entry.Before, After = entry.After
        }, new PartitionKey(AuditPartition), cancellationToken: ct).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<StoredAuditEntry>> ListAuditAsync(int max, CancellationToken ct = default)
    {
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var definition = new QueryDefinition("SELECT * FROM c ORDER BY c.atMs DESC OFFSET 0 LIMIT @take")
            .WithParameter("@take", Math.Max(1, max));
        var entries = new List<StoredAuditEntry>();
        using var iterator = adminContainer.GetItemQueryIterator<AuditDoc>(
            definition, requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey(AuditPartition) });
        while (iterator.HasMoreResults)
            foreach (var doc in await iterator.ReadNextAsync(ct).ConfigureAwait(false))
                entries.Add(new StoredAuditEntry(doc.Id, DateTimeOffset.FromUnixTimeMilliseconds(doc.AtMs), doc.Admin,
                    doc.AdminDevice, doc.Action, doc.Target, doc.Before, doc.After));
        return entries;
    }

    /// <summary>Per-sender item key, so one sender cannot pre-empt another sender's envelope id.</summary>
    private static string ItemKey(string fromHandle, string envelopeId) => Mesh.Shared.MessagePushProtocol.InboxRef(fromHandle, envelopeId);

    private sealed class InboxCounts
    {
        [JsonPropertyName("n")] public int N { get; set; }
        [JsonPropertyName("b")] public long B { get; set; }
        [JsonPropertyName("s")] public int S { get; set; }
    }

    private sealed class InboxDoc
    {
        [JsonPropertyName("id")] public string Id { get; set; } = "";
        [JsonPropertyName("handle")] public string Handle { get; set; } = "";
        [JsonPropertyName("envelopeId")] public string EnvelopeId { get; set; } = "";
        [JsonPropertyName("fromHandle")] public string FromHandle { get; set; } = "";
        [JsonPropertyName("fromDevice")] public string FromDevice { get; set; } = "";
        [JsonPropertyName("toDevices")] public List<string> ToDevices { get; set; } = new();
        [JsonPropertyName("class")] public string Class { get; set; } = "";
        [JsonPropertyName("ciphertext")] public string Ciphertext { get; set; } = "";
        [JsonPropertyName("acceptedAtMs")] public long AcceptedAtMs { get; set; }
        [JsonPropertyName("expiresAtMs")] public long ExpiresAtMs { get; set; }
        [JsonPropertyName("bytes")] public int Bytes { get; set; }
        [JsonPropertyName("ttl")] public int Ttl { get; set; }
    }

    private sealed class UsageDoc
    {
        [JsonPropertyName("id")] public string Id { get; set; } = "";
        [JsonPropertyName("pk")] public string Pk { get; set; } = "";
        [JsonPropertyName("handle")] public string Handle { get; set; } = "";
        [JsonPropertyName("month")] public string Month { get; set; } = "";
        [JsonPropertyName("inboxWrites")] public long InboxWrites { get; set; }
        [JsonPropertyName("inboxReads")] public long InboxReads { get; set; }
        [JsonPropertyName("inboxDeletes")] public long InboxDeletes { get; set; }
        [JsonPropertyName("bytesWritten")] public long BytesWritten { get; set; }
        [JsonPropertyName("requestUnits")] public double RequestUnits { get; set; }
    }

    private sealed class AuditDoc
    {
        [JsonPropertyName("id")] public string Id { get; set; } = "";
        [JsonPropertyName("pk")] public string Pk { get; set; } = "";
        [JsonPropertyName("atMs")] public long AtMs { get; set; }
        [JsonPropertyName("admin")] public string Admin { get; set; } = "";
        [JsonPropertyName("adminDevice")] public string AdminDevice { get; set; } = "";
        [JsonPropertyName("action")] public string Action { get; set; } = "";
        [JsonPropertyName("target")] public string Target { get; set; } = "";
        [JsonPropertyName("before")] public string Before { get; set; } = "";
        [JsonPropertyName("after")] public string After { get; set; } = "";
    }
}
