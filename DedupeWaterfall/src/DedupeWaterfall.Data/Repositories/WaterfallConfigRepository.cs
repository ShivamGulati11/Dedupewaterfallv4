using System.Data;
using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Models;
using DedupeWaterfall.Data.Connection;
using Microsoft.Data.SqlClient;

namespace DedupeWaterfall.Data.Repositories;

public class WaterfallConfigRepository : IWaterfallConfigRepository
{
    private readonly IDbConnectionFactory _connectionFactory;

    public WaterfallConfigRepository(IDbConnectionFactory connectionFactory)
    {
        _connectionFactory = connectionFactory;
    }

    public async Task<List<LenderMasterConfig>> GetActiveLendersAsync(CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        var result = await conn.QueryAsync<LenderMasterConfig>(
            new CommandDefinition(
                "SELECT * FROM lender_master_config WHERE is_active = 1 ORDER BY sequence_order",
                cancellationToken: ct));
        return result.ToList();
    }

    public async Task<long> CreateSnapshotAsync(long baseId, int targetLenderId,
        List<LenderMasterConfig> activeLenders, CancellationToken ct)
    {
        // Compute round-robin: targetLender gets sequence_order = 1,
        // remaining lenders fill 2,3... in their master sequence_order
        var ordered = new List<(int LenderId, string LenderCode, int SeqOrder)>();
        var target = activeLenders.FirstOrDefault(l => l.LenderId == targetLenderId);
        if (target != null)
            ordered.Add((target.LenderId, target.LenderCode, 1));

        int seq = 2;
        foreach (var lender in activeLenders.OrderBy(l => l.SequenceOrder))
        {
            if (lender.LenderId == targetLenderId) continue;
            ordered.Add((lender.LenderId, lender.LenderCode, seq++));
        }

        using var conn = (SqlConnection)_connectionFactory.CreateConnection();
        await conn.OpenAsync(ct);

        var table = new DataTable();
        table.Columns.Add("base_id", typeof(long));
        table.Columns.Add("lender_id", typeof(int));
        table.Columns.Add("lender_code", typeof(string));
        table.Columns.Add("sequence_order", typeof(int));
        table.Columns.Add("created_at", typeof(DateTime));

        var now = DateTime.UtcNow;
        foreach (var (lenderId, lenderCode, seqOrder) in ordered)
        {
            table.Rows.Add(baseId, lenderId, lenderCode, seqOrder, now);
        }

        var snapshotId = await conn.ExecuteScalarAsync<long>(
            new CommandDefinition(
                "EXEC usp_BulkInsertWaterfallConfigSnapshot @Rows",
                new { Rows = table.AsTableValuedParameter("WaterfallConfigSnapshotType") },
                cancellationToken: ct));

        return snapshotId;
    }

    public async Task<List<WaterfallConfigSnapshot>> GetSnapshotAsync(long snapshotId, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        const string sql = """
            SELECT *
            FROM waterfall_config_snapshot
            WHERE base_id = (
                SELECT base_id FROM waterfall_config_snapshot WHERE snapshot_id = @snapshotId
            )
            ORDER BY sequence_order
            """;
        var result = await conn.QueryAsync<WaterfallConfigSnapshot>(
            new CommandDefinition(sql, new { snapshotId }, cancellationToken: ct));
        return result.ToList();
    }
}
