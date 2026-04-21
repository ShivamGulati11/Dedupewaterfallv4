using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Data.Connection;
using DedupeWaterfall.Data.Repositories;
using DedupeWaterfall.Data.Services;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;

namespace DedupeWaterfall.Data.DependencyInjection;

public static class DataServiceExtensions
{
    public static IServiceCollection AddDedupeData(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        // SQL connection factory
        services.AddSingleton<IDbConnectionFactory, SqlConnectionFactory>();

        // Redis
        var redisConnection = configuration.GetConnectionString("Redis")
            ?? throw new InvalidOperationException("ConnectionStrings:Redis is not configured.");
        services.AddSingleton<IConnectionMultiplexer>(
            _ => ConnectionMultiplexer.Connect(redisConnection));

        // Repositories (scoped)
        services.AddScoped<IBaseUploadRepository, BaseUploadRepository>();
        services.AddScoped<ILeadRepository, LeadRepository>();
        services.AddScoped<IWaterfallRunRepository, WaterfallRunRepository>();
        services.AddScoped<IWaterfallConfigRepository, WaterfallConfigRepository>();
        services.AddScoped<IDedupeHitRepository, DedupeHitRepository>();
        services.AddScoped<IDedupeResultCacheRepository, DedupeResultCacheRepository>();
        services.AddScoped<IEventLogRepository, EventLogRepository>();
        services.AddScoped<ISystemConfigRepository, SystemConfigRepository>();

        // Lender config service (singleton with in-memory cache)
        services.AddSingleton<ILenderConfigService, LenderConfigService>();

        // Hit buffer background service
        services.AddSingleton<HitBufferService>();
        services.AddHostedService(sp => sp.GetRequiredService<HitBufferService>());

        return services;
    }
}
