using System.Text;
using Mesh.Shared;

namespace Mesh.Relay.OAuth;

/// <summary>
/// Serves Mesh's MCP OAuth client document. Sign-in servers fetch it when Mesh signs in with its URL as the
/// client ID; it holds no secrets and is the same for everyone.
/// </summary>
public static class McpClientMetadataEndpoint
{
    private static readonly byte[] Body = Encoding.UTF8.GetBytes(McpClientMetadata.Document());

    public static IEndpointConventionBuilder MapMcpClientMetadata(this IEndpointRouteBuilder app)
        => app.MapGet(McpClientMetadata.Route, (HttpContext context) =>
        {
            context.Response.Headers.CacheControl = "public, max-age=3600";
            context.Response.Headers.XContentTypeOptions = "nosniff";
            return Results.Bytes(Body, "application/json");
        });
}