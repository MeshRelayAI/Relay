using System.Globalization;
using Mesh.Relay.Storage;
using Mesh.Shared;

namespace Mesh.Relay.Messages;

/// <summary>Checks a REST request that only the account's own devices may make (see <see cref="OwnerRequestProtocol"/>).</summary>
public static class OwnerRequestVerifier
{
    public static bool IsValid(
        string? devicePublicKey,
        string? unixMs,
        string? signature,
        StoredHandle account,
        string purpose,
        DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(account);
        if (string.IsNullOrWhiteSpace(devicePublicKey)
            || string.IsNullOrWhiteSpace(signature)
            || !account.DevicePublicKeys.Contains(devicePublicKey, StringComparer.Ordinal))
            return false;
        if (!long.TryParse(unixMs, NumberStyles.Integer, CultureInfo.InvariantCulture, out var ms)
            || ms <= 0
            || ms > DateTimeOffset.MaxValue.ToUnixTimeMilliseconds())
            return false;
        if ((now - DateTimeOffset.FromUnixTimeMilliseconds(ms)).Duration() > OwnerRequestProtocol.MaxSkew)
            return false;
        return MeshCrypto.Verify(devicePublicKey, OwnerRequestProtocol.Message(purpose, account.Handle, ms), signature);
    }
}
