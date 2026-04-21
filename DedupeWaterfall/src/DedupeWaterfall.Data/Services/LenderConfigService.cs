using System.Collections.Concurrent;
using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Models;
using DedupeWaterfall.Data.Connection;
using Microsoft.Extensions.Logging;

namespace DedupeWaterfall.Data.Services;

public class LenderConfigService : ILenderConfigService
{
    private readonly IDbConnectionFactory _connectionFactory;
    private readonly ILogger<LenderConfigService> _logger;
    private ConcurrentDictionary<int, LenderMasterConfig> _cache = new();
    private DateTime _lastRefreshed = DateTime.MinValue;
    private readonly SemaphoreSlim _refreshLock = new(1, 1);
    private static readonly TimeSpan CacheDuration = TimeSpan.FromMinutes(5);

    public LenderConfigService(IDbConnectionFactory connectionFactory,
        ILogger<LenderConfigService> logger)
    {
        _connectionFactory = connectionFactory;
        _logger = logger;
    }

    public async Task<LenderMasterConfig> GetByIdAsync(int lenderId, CancellationToken ct)
    {
        if (DateTime.UtcNow - _lastRefreshed > CacheDuration)
        {
            await RefreshCacheAsync(ct);
        }

        if (_cache.TryGetValue(lenderId, out var config))
            return config;

        throw new KeyNotFoundException($"Lender with ID {lenderId} not found in configuration.");
    }

    private async Task RefreshCacheAsync(CancellationToken ct)
    {
        await _refreshLock.WaitAsync(ct);
        try
        {
            // Double-check after acquiring lock
            if (DateTime.UtcNow - _lastRefreshed <= CacheDuration) return;

            _logger.LogInformation("Refreshing lender config cache...");
            using var conn = _connectionFactory.CreateConnection();
            var lenders = await conn.QueryAsync<LenderMasterConfig>(
                new CommandDefinition(
                    "SELECT * FROM lender_master_config WHERE is_active = 1",
                    cancellationToken: ct));

            var newCache = new ConcurrentDictionary<int, LenderMasterConfig>();
            foreach (var lender in lenders)
                newCache[lender.LenderId] = lender;

            _cache = newCache;
            _lastRefreshed = DateTime.UtcNow;
            _logger.LogInformation("Lender config cache refreshed with {Count} lenders.", _cache.Count);
        }
        finally
        {
            _refreshLock.Release();
        }
    }
}
