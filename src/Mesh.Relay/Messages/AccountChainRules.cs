using Mesh.Relay.Storage;
using Mesh.Shared;

namespace Mesh.Relay.Messages;

/// <summary>
/// What the relay accepts into an account's trust chain (<see cref="AccountTrust"/>). Each entry's signature
/// proves who added it; the relay adds that an added device must be one it lists, and that a new genesis may
/// replace the chain only while no device has adopted it, when none of its signed devices is listed any more,
/// or with a recovery-key proof.
/// </summary>
public static class AccountChainRules
{
    public static (IReadOnlyList<CustodyEntry>? Chain, string? Error) Apply(StoredHandle account, AccountChainAppendRequest? request)
    {
        ArgumentNullException.ThrowIfNull(account);
        if (request?.Entry is not { } entry) return (null, "invalid_entry");
        var handle = MessagesV2Protocol.NormalizeHandle(account.Handle);
        if (!string.Equals(MessagesV2Protocol.NormalizeHandle(entry.Handle), handle, StringComparison.Ordinal))
            return (null, "wrong_account");
        var current = account.CurrentTrustChain();
        if (current.Any(existing => string.Equals(existing.EntryHash, entry.EntryHash, StringComparison.Ordinal)))
            return (current, null);
        var listed = account.DevicePublicKeys.ToHashSet(StringComparer.Ordinal);

        if (entry.Action == CustodyAction.Genesis)
        {
            if (!AccountTrust.Evaluate(handle, [entry]).Valid) return (null, "invalid_genesis");
            if (!listed.Contains(entry.SubjectDeviceKey)) return (null, "device_not_listed");
            // Until a device adopts the chain, any listed device may start it: contacts already trust that device.
            var trust = AccountTrust.Evaluate(handle, current);
            if (account.TrustChain.Count > 0 && trust.Valid && trust.Devices.Any(listed.Contains)
                && !HasRecoveryProof(account, entry, request.RecoverySignature))
                return (null, "signed_devices_listed");
            return ([entry], null);
        }

        if (current.Count == 0) return (null, "no_chain");
        if (entry.Action == CustodyAction.AddDevice && !listed.Contains(entry.SubjectDeviceKey))
            return (null, "device_not_listed");
        var next = current.Append(entry).ToArray();
        var evaluated = AccountTrust.Evaluate(handle, next);
        return evaluated.Valid ? (next, null) : (null, evaluated.Error ?? "invalid_entry");
    }

    private static bool HasRecoveryProof(StoredHandle account, CustodyEntry genesis, string? signature)
        => !string.IsNullOrWhiteSpace(account.RecoveryPublicKey) && !string.IsNullOrWhiteSpace(signature)
           && MeshCrypto.Verify(account.RecoveryPublicKey, AccountTrust.RootProofMessage(account.Handle, genesis.EntryHash), signature);
}