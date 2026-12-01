using Mesh.Relay.Storage;

namespace Mesh.Relay.Messages;

public static class RelayMessagingServiceCollectionExtensions
{
    /// <summary>Registers Messages v2 delivery, the inbox, usage counting, last-online times and the admin center.</summary>
    public static IServiceCollection AddRelayMessaging(
        this IServiceCollection services,
        RelayMessagingOptions options,
        IInboxStore inbox,
        IRelayAdminStore adminStore)
    {
        services.AddSingleton(options);
        services.AddSingleton(inbox);
        services.AddSingleton(adminStore);
        services.AddSingleton<RelayUsageMeter>();
        services.AddSingleton<RelayLastOnline>();
        services.AddHostedService<RelayUsageFlusher>();
        services.AddSingleton<RelayMessaging>();
        services.AddSingleton<RelayAdminCenter>();
        return services;
    }

    /// <summary>Same, backed by a fresh in-memory store (single instance, tests).</summary>
    public static IServiceCollection AddRelayMessaging(this IServiceCollection services, RelayMessagingOptions? options = null)
    {
        var store = new InMemoryMessagingStore();
        return services.AddRelayMessaging(options ?? RelayMessagingOptions.Default, store, store);
    }
}
