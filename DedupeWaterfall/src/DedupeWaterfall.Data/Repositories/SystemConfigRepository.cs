using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Data.Connection;

namespace DedupeWaterfall.Data.Repositories;

public class SystemConfigRepository : ISystemConfigRepository
{
    private readonly IDbConnectionFactory _connectionFactory;

    public SystemConfigRepository(IDbConnectionFactory connectionFactory)
    {
        _connectionFactory = connectionFactory;
    }

    public async Task<string?> GetValueAsync(string key, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        return await conn.ExecuteScalarAsync<string?>(
            new CommandDefinition(
                "SELECT config_value FROM system_config WHERE config_key = @key",
                new { key },
                cancellationToken: ct));
    }

    public async Task<int> GetIntAsync(string key, int defaultValue, CancellationToken ct)
    {
        var value = await GetValueAsync(key, ct);
        if (value == null) return defaultValue;
        return int.TryParse(value, out var result) ? result : defaultValue;
    }
}
