using System.Data;
using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Data.Connection;
using Microsoft.Data.SqlClient;

namespace DedupeWaterfall.Data.Repositories;

public class DedupeHitRepository : IDedupeHitRepository
{
    private readonly IDbConnectionFactory _connectionFactory;

    public DedupeHitRepository(IDbConnectionFactory connectionFactory)
    {
        _connectionFactory = connectionFactory;
    }

    public async Task<long> InsertPendingAsync(long runId, long leadId, int lenderId,
        int sequenceOrder, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        const string sql = """
            INSERT INTO lead_lender_dedupe_hits
                (run_id, lead_id, lender_id, sequence_order, hit_status, retry_count, created_at)
            VALUES
                (@runId, @leadId, @lenderId, @sequenceOrder, 'Pending', 0, GETUTCDATE());
            SELECT CAST(SCOPE_IDENTITY() AS BIGINT);
            """;
        return await conn.ExecuteScalarAsync<long>(
            new CommandDefinition(sql,
                new { runId, leadId, lenderId, sequenceOrder },
                cancellationToken: ct));
    }

    public async Task BulkUpdateStatusAsync(IEnumerable<DedupeHitUpdate> updates, CancellationToken ct)
    {
        var table = new DataTable();
        table.Columns.Add("hit_id", typeof(long));
        table.Columns.Add("hit_status", typeof(string));
        table.Columns.Add("error_detail", typeof(string));
        table.Columns.Add("retry_count", typeof(int));
        table.Columns.Add("api_hit_at", typeof(DateTime));
        table.Columns.Add("responded_at", typeof(DateTime));

        foreach (var u in updates)
        {
            table.Rows.Add(
                u.HitId,
                u.HitStatus,
                (object?)u.ErrorDetail ?? DBNull.Value,
                u.RetryCount,
                (object?)u.ApiHitAt ?? DBNull.Value,
                (object?)u.RespondedAt ?? DBNull.Value);
        }

        using var conn = (SqlConnection)_connectionFactory.CreateConnection();
        await conn.OpenAsync(ct);
        await conn.ExecuteAsync(
            new CommandDefinition(
                "EXEC usp_BulkUpdateDedupeHits @Hits",
                new { Hits = table.AsTableValuedParameter("DedupeHitUpdateType") },
                cancellationToken: ct));
    }
}
