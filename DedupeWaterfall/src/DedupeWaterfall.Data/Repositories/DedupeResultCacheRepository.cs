using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Data.Connection;

namespace DedupeWaterfall.Data.Repositories;

public class DedupeResultCacheRepository : IDedupeResultCacheRepository
{
    private readonly IDbConnectionFactory _connectionFactory;

    public DedupeResultCacheRepository(IDbConnectionFactory connectionFactory)
    {
        _connectionFactory = connectionFactory;
    }

    public async Task UpsertAsync(int lenderId, string guserId, string resultStatus,
        int windowDays, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        await conn.ExecuteAsync(
            new CommandDefinition(
                "EXEC usp_InsertDedupeCache @LenderId, @GuserId, @ResultStatus, @WindowDays",
                new { lenderId, guserId, resultStatus, windowDays },
                cancellationToken: ct));
    }
}
