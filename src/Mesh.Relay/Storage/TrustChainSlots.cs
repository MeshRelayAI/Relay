using Mesh.Shared;

namespace Mesh.Relay.Storage;

/// <summary>One stored trust chain entry: one generation of an account's chain, at a numbered slot.</summary>
public sealed record TrustChainSlot(long Slot, CustodyEntry Entry);

/// <summary>The slots a write adds and the slots it deletes.</summary>
public sealed record TrustChainWrite(IReadOnlyList<TrustChainSlot> Add, IReadOnlyList<long> Remove);

/// <summary>
/// How an account's trust chain (<see cref="AccountTrust"/>) is kept apart from its handle record: one entry per
/// document, each at a numbered slot (Cosmos "trust-chains", partition "/handle"). Slots only grow and each is
/// written once, so two writers can't both take the next one. A new chain starts with its genesis (generation 0)
/// after the last slot. The current chain runs from the last genesis, following each entry's link to the one
/// before; other slots are left over from a replaced chain or an interrupted write, and are deleted.
/// </summary>
public static class TrustChainSlots
{
    /// <summary>The current chain in <paramref name="slots"/>; empty when there is none.</summary>
    public static IReadOnlyList<CustodyEntry> Current(IEnumerable<TrustChainSlot> slots)
        => CurrentSlots(Ordered(slots)).Select(slot => slot.Entry).ToArray();

    /// <summary>
    /// What to write so <paramref name="chain"/> becomes the current chain: only its new entries when it extends
    /// the current one, otherwise all of it after the last slot. Either way, slots outside it are deleted.
    /// </summary>
    public static TrustChainWrite Plan(IEnumerable<TrustChainSlot> slots, IReadOnlyList<CustodyEntry> chain)
    {
        ArgumentNullException.ThrowIfNull(chain);
        if (chain.Count == 0 || chain[0].Generation != 0 || chain.Skip(1).Any(entry => entry.Generation == 0))
            throw new ArgumentException("A stored chain starts with its genesis, its only generation 0 entry.", nameof(chain));
        var ordered = Ordered(slots);
        var current = CurrentSlots(ordered);
        var extends = current.Count > 0 && current.Count <= chain.Count
            && current.Select((slot, i) => slot.Entry == chain[i]).All(same => same);
        var kept = extends ? current.Select(slot => slot.Slot).ToHashSet() : [];
        var next = ordered.Count == 0 ? 0 : ordered[^1].Slot + 1;
        var add = chain.Skip(extends ? current.Count : 0).Select((entry, i) => new TrustChainSlot(next + i, entry)).ToArray();
        return new TrustChainWrite(add, ordered.Select(slot => slot.Slot).Where(slot => !kept.Contains(slot)).ToArray());
    }

    private static List<TrustChainSlot> Ordered(IEnumerable<TrustChainSlot> slots)
    {
        ArgumentNullException.ThrowIfNull(slots);
        return slots.OrderBy(slot => slot.Slot).ToList();
    }

    private static List<TrustChainSlot> CurrentSlots(List<TrustChainSlot> ordered)
    {
        var start = ordered.FindLastIndex(slot => slot.Entry.Generation == 0);
        if (start < 0) return [];
        var chain = new List<TrustChainSlot> { ordered[start] };
        foreach (var slot in ordered.Skip(start + 1))
            if (slot.Entry.Generation == chain[^1].Entry.Generation + 1
                && string.Equals(slot.Entry.PrevHash, chain[^1].Entry.EntryHash, StringComparison.Ordinal))
                chain.Add(slot);
        return chain;
    }
}
