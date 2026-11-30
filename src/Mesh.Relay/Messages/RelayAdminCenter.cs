using Mesh.Relay.Storage;
using Mesh.Shared;

namespace Mesh.Relay.Messages;

/// <summary>
/// The relay admin center. Admins are the accounts listed in MESH_RELAY_ADMINS (optionally pinned to
/// their recovery key). They can list accounts with their inbox usage and switch an account's inbox
/// on or off; every change is written to the audit log.
/// </summary>
public sealed class RelayAdminCenter(
    IRelayStore store,
    IInboxStore inbox,
    IRelayAdminStore adminStore,
    RelayUsageMeter usage,
    RelayMessagingOptions options,
    TimeProvider clock,
    ILogger<RelayAdminCenter> logger)
{
    public bool IsAdmin(StoredHandle? account)
        => account is not null && options.Admins.Any(entry => entry.Matches(account));

    public RelayAdminStatus Status(StoredHandle caller)
    {
        ArgumentNullException.ThrowIfNull(caller);
        return new RelayAdminStatus(
            IsAdmin(caller),
            string.IsNullOrWhiteSpace(caller.RecoveryPublicKey) ? null : RelayAdminProtocol.RecoveryFingerprint(caller.RecoveryPublicKey),
            caller.InboxEnabled,
            options.CostPerMillionRequestUnits,
            (int)Math.Round(options.InboxTtl.TotalHours));
    }

    public async Task<RelayAdminAccountPage> ListAsync(string? query, string? cursor, int max, CancellationToken ct)
    {
        var page = await store.ListHandlesAsync(query, cursor, Math.Clamp(max, 1, RelayAdminProtocol.MaxPageSize), ct)
            .ConfigureAwait(false);
        var month = usage.CurrentMonth;
        var persisted = await adminStore.GetUsageAsync(month, page.Handles.Select(handle => handle.Handle).ToArray(), ct)
            .ConfigureAwait(false);
        var accounts = new List<RelayAdminAccount>(page.Handles.Count);
        foreach (var handle in page.Handles)
            accounts.Add(await ToAccountAsync(handle, month, persisted.GetValueOrDefault(handle.Handle, RelayUsage.Zero), ct)
                .ConfigureAwait(false));
        return new RelayAdminAccountPage(accounts, page.NextCursor);
    }

    public async Task<RelayAdminSetInboxResult> SetInboxAsync(
        StoredHandle admin, string adminDevice, string? handle, bool enabled, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(admin);
        var key = MessagesV2Protocol.NormalizeHandle(handle);
        var account = key.Length == 0 ? null : await store.GetHandleAsync(key, ct).ConfigureAwait(false);
        if (account is null) return new RelayAdminSetInboxResult(false, "Account not found.", null);
        if (account.InboxEnabled != enabled)
        {
            if (!await store.SetInboxEnabledAsync(key, enabled, ct).ConfigureAwait(false))
                return new RelayAdminSetInboxResult(false, "Account not found.", null);
            await adminStore.AppendAuditAsync(new StoredAuditEntry(
                Guid.NewGuid().ToString("n"), clock.GetUtcNow(), admin.Handle, adminDevice,
                enabled ? "inbox.enable" : "inbox.disable", key,
                account.InboxEnabled ? "on" : "off", enabled ? "on" : "off"), ct).ConfigureAwait(false);
            logger.LogInformation("admin {Admin} switched the inbox of {Handle} {State}", admin.Handle, key, enabled ? "on" : "off");
        }

        var updated = await store.GetHandleAsync(key, ct).ConfigureAwait(false) ?? account;
        var month = usage.CurrentMonth;
        var persisted = await adminStore.GetUsageAsync(month, [key], ct).ConfigureAwait(false);
        return new RelayAdminSetInboxResult(true, null,
            await ToAccountAsync(updated, month, persisted.GetValueOrDefault(key, RelayUsage.Zero), ct).ConfigureAwait(false));
    }

    public async Task<IReadOnlyList<RelayAdminAuditEntry>> AuditAsync(int max, CancellationToken ct)
        => (await adminStore.ListAuditAsync(Math.Clamp(max, 1, RelayAdminProtocol.MaxAuditEntries), ct).ConfigureAwait(false))
            .Select(entry => new RelayAdminAuditEntry(
                entry.Id, entry.At, entry.Admin, entry.AdminDevice, entry.Action, entry.Target, entry.Before, entry.After))
            .ToArray();

    private async Task<RelayAdminAccount> ToAccountAsync(
        StoredHandle handle, string month, RelayUsage persisted, CancellationToken ct)
    {
        var stats = await inbox.GetStatsAsync(handle.Handle, clock.GetUtcNow(), ct).ConfigureAwait(false);
        var total = persisted.Add(usage.Pending(month, handle.Handle));
        return new RelayAdminAccount(
            handle.Handle,
            handle.DisplayName,
            handle.RegisteredAt,
            handle.DevicePublicKeys.Count,
            handle.InboxEnabled,
            stats.Count,
            stats.Bytes,
            month,
            total.InboxWrites,
            total.InboxReads,
            total.InboxDeletes,
            total.BytesWritten,
            Math.Round(total.RequestUnits, 2),
            RelayAdminProtocol.EstimatedCostUsd(total.RequestUnits, options.CostPerMillionRequestUnits));
    }
}
