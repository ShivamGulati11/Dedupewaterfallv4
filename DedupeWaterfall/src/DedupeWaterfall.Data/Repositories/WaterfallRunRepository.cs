using System.Data;
using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Models;
using DedupeWaterfall.Data.Connection;
using Microsoft.Data.SqlClient;

namespace DedupeWaterfall.Data.Repositories;

public class WaterfallRunRepository : IWaterfallRunRepository
{
    private const int BatchSize = 1000;
    private readonly IDbConnectionFactory _connectionFactory;

    public WaterfallRunRepository(IDbConnectionFactory connectionFactory)
    {
        _connectionFactory = connectionFactory;
    }

    public async Task BulkInsertAsync(IEnumerable<LeadWaterfallRun> runs, CancellationToken ct)
    {
        var runList = runs.ToList();
        using var conn = (SqlConnection)_connectionFactory.CreateConnection();
        await conn.OpenAsync(ct);

        for (int i = 0; i < runList.Count; i += BatchSize)
        {
            var batch = runList.Skip(i).Take(BatchSize);
            var table = BuildRunsTable(batch);
            await conn.ExecuteAsync(
                new CommandDefinition(
                    "EXEC usp_BulkInsertWaterfallRuns @Runs",
                    new { Runs = table.AsTableValuedParameter("WaterfallRunInsertType") },
                    cancellationToken: ct));
        }
    }

    private static DataTable BuildRunsTable(IEnumerable<LeadWaterfallRun> runs)
    {
        var table = new DataTable();
        table.Columns.Add("lead_id", typeof(long));
        table.Columns.Add("base_id", typeof(long));
        table.Columns.Add("current_sequence", typeof(int));
        table.Columns.Add("status", typeof(string));
        table.Columns.Add("started_at", typeof(DateTime));

        foreach (var run in runs)
        {
            table.Rows.Add(run.LeadId, run.BaseId, run.CurrentSequence, run.Status, run.StartedAt);
        }
        return table;
    }

    public async Task UpdateStatusAsync(long runId, string status, int currentSequence,
        int? winningLenderId, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        const string sql = """
            UPDATE lead_waterfall_runs
            SET status = @status,
                current_sequence = @currentSequence,
                winning_lender_id = @winningLenderId,
                completed_at = CASE WHEN @status IN ('Approved','RejectedAll') THEN GETUTCDATE() ELSE completed_at END
            WHERE run_id = @runId
            """;
        await conn.ExecuteAsync(
            new CommandDefinition(sql,
                new { runId, status, currentSequence, winningLenderId },
                cancellationToken: ct));
    }

    public async Task<List<LeadWaterfallRun>> GetInProgressAsync(long? baseId, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        var result = await conn.QueryAsync<LeadWaterfallRun>(
            new CommandDefinition(
                "EXEC usp_GetInProgressRuns @BaseId",
                new { BaseId = baseId },
                cancellationToken: ct));
        return result.ToList();
    }
}
