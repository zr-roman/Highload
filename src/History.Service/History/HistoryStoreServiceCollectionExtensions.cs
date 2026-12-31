namespace History.Service.History;

public static class HistoryStoreServiceCollectionExtensions
{
    /// <summary><see cref="HistoryStore"/>, configured from the History section. It takes IMongoClient from the services.</summary>
    public static IServiceCollection AddHistoryStore(this IServiceCollection services, IConfigurationSection history)
    {
        services.AddOptions<HistoryOptions>()
            .Bind(history)
            .Validate(o => o.IsValid, HistoryOptions.Rules)
            .ValidateOnStart();

        services.AddSingleton<HistoryStore>();
        return services;
    }
}
