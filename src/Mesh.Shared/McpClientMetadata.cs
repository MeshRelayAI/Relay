using System.Text.Json;

namespace Mesh.Shared;

/// <summary>
/// Mesh's OAuth client for remote MCP servers, published as an OAuth Client ID Metadata Document (MCP
/// authorization 2026-07-28). The Relay serves <see cref="Document"/> at <see cref="ClientId"/>; a sign-in server
/// that supports these documents fetches it instead of asking Mesh to register.
/// </summary>
public static class McpClientMetadata
{
    public const string ClientId = "https://meshrelay.net/oauth/mcp-client.json";
    public const string Route = "/oauth/mcp-client.json";
    public const string ClientName = "Mesh";

    /// <summary>
    /// The phone app's return address (reverse-domain private-use scheme, RFC 8252), used as is by registered clients
    /// and the owner's Client IDs. Sign-in servers refuse a client document that lists it, so the document lists
    /// <see cref="ReturnPageUri"/> instead.
    /// </summary>
    public const string PhoneRedirectUri = "net.meshrelay.mesh://oauth/mcp";

    /// <summary>
    /// Where phones return from a sign-in with this document: a Relay page that hands the reply straight to
    /// <see cref="PhoneRedirectUri"/>.
    /// </summary>
    public const string ReturnPageUri = "https://meshrelay.net/oauth/mcp/callback";
    public const string ReturnPageRoute = "/oauth/mcp/callback";

    /// <summary>
    /// Desktop return ports, tried in order. They sit above widened Windows ephemeral ranges (1024 to 15000) and
    /// below the default one (49152 and up), in separate blocks so one reserved range can't cover all three.
    /// </summary>
    public static IReadOnlyList<int> LoopbackPorts { get; } = [33418, 38291, 42813];

    /// <summary>Only https and loopback addresses: sign-in servers such as ElevenLabs refuse a document with any other.</summary>
    public static IReadOnlyList<string> RedirectUris { get; } = [.. LoopbackPorts.Select(LoopbackRedirectUri), ReturnPageUri];

    public static string LoopbackRedirectUri(int port) => $"http://127.0.0.1:{port}/callback";

    public static string Document() => JsonSerializer.Serialize(new
    {
        client_id = ClientId,
        client_name = ClientName,
        redirect_uris = RedirectUris,
        grant_types = new[] { "authorization_code", "refresh_token" },
        response_types = new[] { "code" },
        token_endpoint_auth_method = "none",
        application_type = "native"
    });
}