using System.Globalization;
using System.Net;
using System.Text.Json.Serialization;
using Mesh.Shared;
using Microsoft.Azure.Cosmos;

namespace Mesh.Relay.Storage;

/// <summary>
/// Account trust chains in the "trust-chains" container (partition "/handle"): one document per entry, at its slot
/// (<see cref="TrustChainSlots"/>). A handle record that still holds a chain from before the container keeps it,
/// and the Relay reads and writes it there, until <see cref="TrustChainMigration"/> moves it.
/// </summary>
public sealed partial class CosmosRelayStore
{
    public const string TrustChainsContainerName = "trust-chains";

    /// <summary>A transactional batch takes at most 100 operations.</summary>
    private const int MaxBatchOperations = 100;

    private Container trustChainsContainer = null!;

    /// <summary>Reads take a whole partition and filter on nothing, so nothing is indexed, which keeps writes cheap.</summary>
    private static ContainerProperties TrustChainsContainerProperties()
    {
        var properties = new ContainerProperties(TrustChainsContainerName, "/handle");
        properties.IndexingPolicy.ExcludedPaths.Add(new ExcludedPath { Path = "/*" });
        return properties;
    }

    /// <inheritdoc />
    public async Task<(StoredHandle Account, IReadOnlyList<CustodyEntry> Chain)?> GetTrustChainAsync(
        string handle, CancellationToken ct = default)
    {
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var key = NormalizeHandle(handle);
        HandleDoc doc;
        try
        {
            doc = (await handlesContainer.ReadItemAsync<HandleDoc>(key, new PartitionKey(key), cancellationToken: ct)
                .ConfigureAwait(false)).Resource;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
        if (doc.Deleting) return null;
        IReadOnlyList<CustodyEntry> chain = doc.LegacyTrustChain is { Count: > 0 } legacy
            ? legacy.ToArray()
            : TrustChainSlots.Current(await ReadSlotsAsync(trustChainsContainer, key, ct).ConfigureAwait(false));
        return (ToStored(doc), chain);
    }

    /// <inheritdoc />
    public async Task<(IReadOnlyList<CustodyEntry>? Chain, string? Error)?> UpdateTrustChainAsync(
        string handle,
        Func<StoredHandle, IReadOnlyList<CustodyEntry>, (IReadOnlyList<CustodyEntry>? Chain, string? Error)> update,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(update);
        await EnsureInitAsync(ct).ConfigureAwait(false);
        var key = NormalizeHandle(handle);

        const int maxAttempts = 5;
        for (var attempt = 0; ; attempt++)
        {
            ItemResponse<HandleDoc> read;
            try
            {
                read = await handlesContainer.ReadItemAsync<HandleDoc>(key, new PartitionKey(key), cancellationToken: ct)
                    .ConfigureAwait(false);
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                return null;
            }
            var doc = read.Resource;
            if (doc.Deleting) return null;

            if (doc.LegacyTrustChain is { Count: > 0 } legacy)
            {
                // Not moved yet: the chain stays in the record, which the record's ETag guards.
                var decided = update(ToStored(doc), legacy.ToArray());
                if (decided.Chain is null || decided.Chain.SequenceEqual(legacy)) return decided;
                doc.LegacyTrustChain = decided.Chain.ToList();
                try
                {
                    await handlesContainer.ReplaceItemAsync(
                        doc, key, new PartitionKey(key), new ItemRequestOptions { IfMatchEtag = read.ETag }, ct)
                        .ConfigureAwait(false);
                    return decided;
                }
                catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.PreconditionFailed && attempt < maxAttempts)
                {
                    continue;
                }
                catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
                {
                    return null;
                }
            }

            var slots = await ReadSlotsAsync(trustChainsContainer, key, ct).ConfigureAwait(false);
            var result = update(ToStored(doc), TrustChainSlots.Current(slots));
            if (result.Chain is null) return result;
            var write = TrustChainSlots.Plan(slots, result.Chain);
            if (write.Add.Count > 0 && !await AddSlotsAsync(trustChainsContainer, key, write.Add, ct).ConfigureAwait(false))
            {
                // Another writer took the slot: decide again on the chain it left.
                if (attempt < maxAttempts) continue;
                throw new InvalidOperationException("Trust chain update did not converge.");
            }
            await RemoveSlotsAsync(trustChainsContainer, key, write.Remove, ct).ConfigureAwait(false);
            return result;
        }
    }

    /// <summary>
    /// Opens this store for <see cref="TrustChainMigration"/>. With <paramref name="provision"/> it first creates what
    /// is missing, as the Relay does; without it nothing is created, so a dry run works with a read-only key.
    /// </summary>
    public async Task<ITrustChainMigrationStore> OpenTrustChainMigrationAsync(bool provision, CancellationToken ct = default)
    {
        if (provision)
        {
            await EnsureInitAsync(ct).ConfigureAwait(false);
            return new TrustChainMigrationStore(handlesContainer, trustChainsContainer);
        }
        var database = client.GetDatabase(databaseName);
        return new TrustChainMigrationStore(database.GetContainer("handles"), database.GetContainer(TrustChainsContainerName));
    }

    private static async Task<List<TrustChainSlot>> ReadSlotsAsync(Container container, string handle, CancellationToken ct)
    {
        var slots = new List<TrustChainSlot>();
        try
        {
            using var iterator = container.GetItemQueryIterator<TrustChainDoc>(
                new QueryDefinition("SELECT c.slot, c.entry FROM c"),
                requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey(handle) });
            while (iterator.HasMoreResults)
                foreach (var doc in await iterator.ReadNextAsync(ct).ConfigureAwait(false))
                    if (doc.Entry is not null)
                        slots.Add(new TrustChainSlot(doc.Slot, doc.Entry));
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            // No trust-chains container yet: a dry run before the first --apply.
        }
        return slots;
    }

    /// <summary>Creates the slots, up to 100 per transactional batch; false when one of them is already taken.</summary>
    private static async Task<bool> AddSlotsAsync(
        Container container, string handle, IReadOnlyList<TrustChainSlot> slots, CancellationToken ct)
    {
        foreach (var chunk in slots.Chunk(MaxBatchOperations))
        {
            var batch = container.CreateTransactionalBatch(new PartitionKey(handle));
            foreach (var slot in chunk)
                batch.CreateItem(new TrustChainDoc { Id = SlotId(slot.Slot), Handle = handle, Slot = slot.Slot, Entry = slot.Entry });
            using var response = await batch.ExecuteAsync(ct).ConfigureAwait(false);
            if (response.IsSuccessStatusCode) continue;
            if (response.StatusCode == HttpStatusCode.Conflict
                || Enumerable.Range(0, response.Count).Any(i => response[i].StatusCode == HttpStatusCode.Conflict))
                return false;
            throw new InvalidOperationException(
                $"Writing trust chain entries failed: {(int)response.StatusCode} {response.StatusCode}.");
        }
        return true;
    }

    /// <summary>Deletes slots outside the current chain. Best effort: a slot left behind is ignored and deleted by a later write.</summary>
    private static async Task RemoveSlotsAsync(
        Container container, string handle, IReadOnlyList<long> slots, CancellationToken ct)
    {
        foreach (var slot in slots)
        {
            try
            {
                await container.DeleteItemAsync<object>(SlotId(slot), new PartitionKey(handle), cancellationToken: ct)
                    .ConfigureAwait(false);
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
            }
            catch (CosmosException)
            {
                return;
            }
        }
    }

    private static string SlotId(long slot) => slot.ToString(CultureInfo.InvariantCulture);

    /// <summary>What the migration reads and writes: handle records and the trust-chains container.</summary>
    private sealed class TrustChainMigrationStore(Container handles, Container chains) : ITrustChainMigrationStore
    {
        public Task<IReadOnlyList<string>> ListLegacyTrustChainHandlesAsync(CancellationToken ct)
            => ListHandlesAsync(handles, "SELECT VALUE c.handle FROM c WHERE IS_DEFINED(c.trustChain)", ct);

        public async Task<IReadOnlyList<string>> ListStoredTrustChainHandlesAsync(CancellationToken ct)
        {
            try
            {
                return await ListHandlesAsync(chains, "SELECT DISTINCT VALUE c.handle FROM c", ct).ConfigureAwait(false);
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                return [];
            }
        }

        public async Task<LegacyTrustChain?> ReadLegacyTrustChainAsync(string handle, CancellationToken ct)
        {
            try
            {
                var read = await handles.ReadItemAsync<HandleDoc>(handle, new PartitionKey(handle), cancellationToken: ct)
                    .ConfigureAwait(false);
                return read.Resource.Deleting ? null : new LegacyTrustChain(read.Resource.LegacyTrustChain?.ToArray(), read.ETag);
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                return null;
            }
        }

        public async Task<IReadOnlyList<TrustChainSlot>> ReadTrustChainSlotsAsync(string handle, CancellationToken ct)
            => await ReadSlotsAsync(chains, handle, ct).ConfigureAwait(false);

        public Task<bool> AddTrustChainSlotsAsync(string handle, IReadOnlyList<TrustChainSlot> slots, CancellationToken ct)
            => AddSlotsAsync(chains, handle, slots, ct);

        // A patch changes only the chain, so the rest of the record stays exactly as it is.
        public async Task<bool> SetLegacyTrustChainAsync(
            string handle, IReadOnlyList<CustodyEntry>? entries, string etag, CancellationToken ct)
        {
            var operation = entries is null ? PatchOperation.Remove("/trustChain") : PatchOperation.Set("/trustChain", entries);
            using var response = await handles.PatchItemStreamAsync(
                handle, new PartitionKey(handle), [operation],
                new PatchItemRequestOptions { IfMatchEtag = etag, EnableContentResponseOnWrite = false }, ct)
                .ConfigureAwait(false);
            if (response.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.NotFound) return false;
            response.EnsureSuccessStatusCode();
            return true;
        }

        public Task RemoveTrustChainSlotsAsync(string handle, IReadOnlyList<long> slots, CancellationToken ct)
            => RemoveSlotsAsync(chains, handle, slots, ct);

        private static async Task<IReadOnlyList<string>> ListHandlesAsync(Container container, string query, CancellationToken ct)
        {
            var found = new List<string>();
            using var iterator = container.GetItemQueryIterator<string>(new QueryDefinition(query));
            while (iterator.HasMoreResults)
                found.AddRange(await iterator.ReadNextAsync(ct).ConfigureAwait(false));
            return found;
        }
    }

    /// <summary>A trust-chains document: one chain entry at its slot, in its handle's partition.</summary>
    internal sealed class TrustChainDoc
    {
        [JsonPropertyName("id")]
        public string Id { get; set; } = "";

        [JsonPropertyName("handle")]
        public string Handle { get; set; } = "";

        [JsonPropertyName("slot")]
        public long Slot { get; set; }

        [JsonPropertyName("entry")]
        public CustodyEntry? Entry { get; set; }
    }
}
