using System.Globalization;
using System.Text.Json;
using Mesh.Shared;
using Microsoft.Azure.Cosmos;

namespace Mesh.Relay.Storage;

/// <summary>
/// The trust chain a handle record holds itself, as Relays before the "trust-chains" container kept it (null
/// when it holds none), with the record's ETag.
/// </summary>
public sealed record LegacyTrustChain(IReadOnlyList<CustodyEntry>? Entries, string ETag);

/// <summary>What <see cref="TrustChainMigration"/> needs from storage.</summary>
public interface ITrustChainMigrationStore
{
    /// <summary>Handles whose record still holds a trust chain.</summary>
    Task<IReadOnlyList<string>> ListLegacyTrustChainHandlesAsync(CancellationToken ct);

    /// <summary>Handles with entries in the trust-chains container.</summary>
    Task<IReadOnlyList<string>> ListStoredTrustChainHandlesAsync(CancellationToken ct);

    /// <summary>The record's own chain, or null when the handle has no record or is being deleted.</summary>
    Task<LegacyTrustChain?> ReadLegacyTrustChainAsync(string handle, CancellationToken ct);

    Task<IReadOnlyList<TrustChainSlot>> ReadTrustChainSlotsAsync(string handle, CancellationToken ct);

    /// <summary>Writes new slots; false when one of them is already taken.</summary>
    Task<bool> AddTrustChainSlotsAsync(string handle, IReadOnlyList<TrustChainSlot> slots, CancellationToken ct);

    /// <summary>
    /// Sets the record's own chain, or removes it when <paramref name="entries"/> is null, only while the record
    /// still has <paramref name="etag"/>; false when it changed or is gone.
    /// </summary>
    Task<bool> SetLegacyTrustChainAsync(string handle, IReadOnlyList<CustodyEntry>? entries, string etag, CancellationToken ct);

    Task RemoveTrustChainSlotsAsync(string handle, IReadOnlyList<long> slots, CancellationToken ct);
}

public enum TrustChainMigrationMode
{
    /// <summary>Moves each handle record's chain into the trust-chains container.</summary>
    Move,

    /// <summary>Copies each stored chain back into its handle record, for a Relay version that reads it there.</summary>
    Restore,
}

/// <summary>Accounts looked at, changed (or that a dry run would change), skipped and failed.</summary>
public sealed record TrustChainMigrationReport(int Accounts, int Changed, int Skipped, int Failed);

/// <summary>
/// Moves the trust chains earlier Relays kept inside handle records into the trust-chains container, one entry per
/// document. For each account it copies the chain, reads the copy back and compares it with the record's, and only
/// then removes the record's copy, guarded by the record's ETag: if the record changed in between, the account is
/// tried again. Without apply it only reports. Run it once every Relay instance reads the container.
/// </summary>
public static class TrustChainMigration
{
    private const int MaxAttempts = 5;
    private static readonly JsonSerializerOptions SizeOptions = new(JsonSerializerDefaults.Web);

    private enum Outcome { Changed, Skipped, Failed }

    /// <summary>Moves (or restores) every account's chain, or only <paramref name="handle"/>'s, and reports each account to <paramref name="log"/>.</summary>
    public static async Task<TrustChainMigrationReport> RunAsync(
        ITrustChainMigrationStore store, TrustChainMigrationMode mode, bool apply, string? handle, TextWriter log,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(log);
        var move = mode == TrustChainMigrationMode.Move;
        IReadOnlyList<string> handles = handle is not null ? [MessagesV2Protocol.NormalizeHandle(handle)]
            : move ? await store.ListLegacyTrustChainHandlesAsync(ct).ConfigureAwait(false)
            : await store.ListStoredTrustChainHandlesAsync(ct).ConfigureAwait(false);
        var accounts = handles.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
        int changed = 0, skipped = 0, failed = 0;
        foreach (var account in accounts)
        {
            var outcome = move
                ? await MoveAsync(store, account, apply, log, ct).ConfigureAwait(false)
                : await RestoreAsync(store, account, apply, log, ct).ConfigureAwait(false);
            if (outcome == Outcome.Changed) changed++;
            else if (outcome == Outcome.Skipped) skipped++;
            else failed++;
        }

        var done = move ? "moved" : "restored";
        log.WriteLine(apply
            ? $"Accounts: {accounts.Length}. {Capitalized(done)}: {changed}. Skipped: {skipped}. Failed: {failed}."
            : $"Dry run, nothing was written. Accounts: {accounts.Length}. To be {done}: {changed}. Skipped: {skipped}. Failed: {failed}. Add --apply to write.");
        return new TrustChainMigrationReport(accounts.Length, changed, skipped, failed);
    }

    private static async Task<Outcome> MoveAsync(
        ITrustChainMigrationStore store, string handle, bool apply, TextWriter log, CancellationToken ct)
    {
        for (var attempt = 0; attempt < MaxAttempts; attempt++)
        {
            var record = await store.ReadLegacyTrustChainAsync(handle, ct).ConfigureAwait(false);
            if (record is null) return Report(log, Outcome.Skipped, $"{handle}: skipped, no handle record.");
            if (record.Entries is not { } legacy)
                return Report(log, Outcome.Skipped, $"{handle}: skipped, its handle record holds no trust chain.");
            if (legacy.Count > 0 && (legacy[0].Generation != 0 || legacy.Skip(1).Any(entry => entry.Generation == 0)))
                return Report(log, Outcome.Failed, $"{handle}: failed, the chain in its handle record does not start with its genesis. Left as it is.");

            var slots = await store.ReadTrustChainSlotsAsync(handle, ct).ConfigureAwait(false);
            var write = legacy.Count == 0 ? new TrustChainWrite([], []) : TrustChainSlots.Plan(slots, legacy);
            if (!apply)
                return Report(log, Outcome.Changed,
                    $"{handle}: {legacy.Count} entries ({Size(legacy)}) in its handle record, {TrustChainSlots.Current(slots).Count} in trust-chains. " +
                    $"Would copy {write.Add.Count}, check the copy and remove the record's.");

            if (write.Add.Count > 0 && !await store.AddTrustChainSlotsAsync(handle, write.Add, ct).ConfigureAwait(false))
                continue;
            if (legacy.Count > 0
                && !TrustChainSlots.Current(await store.ReadTrustChainSlotsAsync(handle, ct).ConfigureAwait(false)).SequenceEqual(legacy))
                return Report(log, Outcome.Failed, $"{handle}: failed, the copy in trust-chains differs from the chain in its handle record, which keeps it.");
            // The record's ETag from the first read: a chain the Relay changed meanwhile is copied on the next attempt.
            if (!await store.SetLegacyTrustChainAsync(handle, null, record.ETag, ct).ConfigureAwait(false))
                continue;
            if (write.Remove.Count > 0) await store.RemoveTrustChainSlotsAsync(handle, write.Remove, ct).ConfigureAwait(false);
            return Report(log, Outcome.Changed,
                $"{handle}: moved {legacy.Count} entries ({Size(legacy)}). Copied {write.Add.Count}, checked the copy, removed the record's.");
        }
        return Report(log, Outcome.Failed, $"{handle}: failed, its handle record kept changing. Run the migration again.");
    }

    private static async Task<Outcome> RestoreAsync(
        ITrustChainMigrationStore store, string handle, bool apply, TextWriter log, CancellationToken ct)
    {
        for (var attempt = 0; attempt < MaxAttempts; attempt++)
        {
            var record = await store.ReadLegacyTrustChainAsync(handle, ct).ConfigureAwait(false);
            if (record is null) return Report(log, Outcome.Skipped, $"{handle}: skipped, no handle record.");
            if (record.Entries is { Count: > 0 })
                return Report(log, Outcome.Skipped, $"{handle}: skipped, its handle record already holds a chain.");
            var chain = TrustChainSlots.Current(await store.ReadTrustChainSlotsAsync(handle, ct).ConfigureAwait(false));
            if (chain.Count == 0) return Report(log, Outcome.Skipped, $"{handle}: skipped, no chain in trust-chains.");
            if (!apply)
                return Report(log, Outcome.Changed, $"{handle}: would copy {chain.Count} entries ({Size(chain)}) back into its handle record.");
            if (await store.SetLegacyTrustChainAsync(handle, chain, record.ETag, ct).ConfigureAwait(false))
                return Report(log, Outcome.Changed, $"{handle}: copied {chain.Count} entries ({Size(chain)}) back into its handle record.");
        }
        return Report(log, Outcome.Failed, $"{handle}: failed, its handle record kept changing. Run the migration again.");
    }

    private static Outcome Report(TextWriter log, Outcome outcome, string line)
    {
        log.WriteLine(line);
        return outcome;
    }

    private static string Size(IReadOnlyList<CustodyEntry> chain)
        => (JsonSerializer.SerializeToUtf8Bytes(chain, SizeOptions).Length / 1024.0).ToString("0.#", CultureInfo.InvariantCulture) + " KB";

    private static string Capitalized(string word) => char.ToUpperInvariant(word[0]) + word[1..];
}

/// <summary>
/// The Relay's "migrate-trust-chains" command (<see cref="TrustChainMigration"/>). It reads COSMOS_CONNECTION and
/// COSMOS_DB like the Relay, and without --apply only reports, so a read-only key is enough for a dry run.
/// </summary>
public static class TrustChainMigrationCommand
{
    public const string Name = "migrate-trust-chains";
    public const string Usage = "Usage: dotnet Mesh.Relay.dll migrate-trust-chains [--apply] [--restore] [--handle <handle>]";

    /// <summary>Runs the command: 0 when every account went well, 1 when any failed, 2 for wrong options or no Cosmos.</summary>
    public static async Task<int> RunAsync(
        IReadOnlyList<string> args, string? cosmosConnection, string databaseName, TextWriter output, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(args);
        ArgumentNullException.ThrowIfNull(output);
        var apply = false;
        var restore = false;
        string? handle = null;
        for (var i = 0; i < args.Count; i++)
        {
            if (args[i] == "--apply") apply = true;
            else if (args[i] == "--restore") restore = true;
            else if (args[i] == "--handle" && i + 1 < args.Count && !string.IsNullOrWhiteSpace(args[i + 1])
                     && !args[i + 1].StartsWith("--", StringComparison.Ordinal))
                handle = args[++i];
            else
            {
                output.WriteLine(Usage);
                return 2;
            }
        }
        if (string.IsNullOrWhiteSpace(cosmosConnection))
        {
            output.WriteLine("COSMOS_CONNECTION is not set, so there are no stored trust chains to migrate.");
            return 2;
        }

        try
        {
            var store = await new CosmosRelayStore(cosmosConnection, databaseName)
                .OpenTrustChainMigrationAsync(provision: apply, ct).ConfigureAwait(false);
            var mode = restore ? TrustChainMigrationMode.Restore : TrustChainMigrationMode.Move;
            var report = await TrustChainMigration.RunAsync(store, mode, apply, handle, output, ct).ConfigureAwait(false);
            return report.Failed > 0 ? 1 : 0;
        }
        catch (CosmosException ex)
        {
            output.WriteLine($"Cosmos answered {(int)ex.StatusCode} ({ex.StatusCode}). Stopped.");
            return 1;
        }
    }
}
