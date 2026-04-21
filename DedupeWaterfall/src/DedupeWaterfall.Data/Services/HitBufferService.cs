using System.Data;
using System.Text.Json;
using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Data.Connection;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace DedupeWaterfall.Data.Services;

public class HitBufferService : BackgroundService
{
    private const string HitsKey = "buffer:hits";
    private const string RunsKey = "buffer:runs";
    private const int FlushThreshold = 100;
    private static readonly TimeSpan FlushInterval = TimeSpan.FromSeconds(2);

    private readonly IConnectionMultiplexer _redis;
    private readonly IDbConnectionFactory _connectionFactory;
    private readonly ILogger<HitBufferService> _logger;

    public HitBufferService(
        IConnectionMultiplexer redis,
        IDbConnectionFactory connectionFactory,
        ILogger<HitBufferService> logger)
    {
        _redis = redis;
        _connectionFactory = connectionFactory;
        _logger = logger;
    }

    public async Task PushHitAsync(DedupeHitUpdate update)
    {
        var db = _redis.GetDatabase();
        var json = JsonSerializer.Serialize(update);
        var length = await db.ListRightPushAsync(HitsKey, json);
        if (length >= FlushThreshold)
            await FlushHitsAsync(CancellationToken.None);
    }

    public async Task PushRunStatusAsync(long runId, string status, int currentSequence, int? winningLenderId)
    {
        var db = _redis.GetDatabase();
        var json = JsonSerializer.Serialize(new { runId, status, currentSequence, winningLenderId });
        var length = await db.ListRightPushAsync(RunsKey, json);
        if (length >= FlushThreshold)
            await FlushRunsAsync(CancellationToken.None);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(FlushInterval, stoppingToken);
                await FlushHitsAsync(stoppingToken);
                await FlushRunsAsync(stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in HitBufferService flush loop.");
            }
        }
    }

    private async Task FlushHitsAsync(CancellationToken ct)
    {
        var db = _redis.GetDatabase();
        var items = await PopBatchAsync(db, HitsKey, 100);
        if (items.Count == 0) return;

        var table = new DataTable();
        table.Columns.Add("hit_id", typeof(long));
        table.Columns.Add("hit_status", typeof(string));
        table.Columns.Add("error_detail", typeof(string));
        table.Columns.Add("retry_count", typeof(int));
        table.Columns.Add("api_hit_at", typeof(DateTime));
        table.Columns.Add("responded_at", typeof(DateTime));

        foreach (var item in items)
        {
            var u = JsonSerializer.Deserialize<DedupeHitUpdate>(item)!;
            table.Rows.Add(u.HitId, u.HitStatus,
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

    private async Task FlushRunsAsync(CancellationToken ct)
    {
        var db = _redis.GetDatabase();
        var items = await PopBatchAsync(db, RunsKey, 100);
        if (items.Count == 0) return;

        var table = new DataTable();
        table.Columns.Add("run_id", typeof(long));
        table.Columns.Add("status", typeof(string));
        table.Columns.Add("current_sequence", typeof(int));
        table.Columns.Add("winning_lender_id", typeof(int));

        foreach (var item in items)
        {
            var entry = JsonSerializer.Deserialize<JsonElement>(item);
            table.Rows.Add(
                entry.GetProperty("runId").GetInt64(),
                entry.GetProperty("status").GetString()!,
                entry.GetProperty("currentSequence").GetInt32(),
                entry.TryGetProperty("winningLenderId", out var wl) && wl.ValueKind != JsonValueKind.Null
                    ? (object)wl.GetInt32() : DBNull.Value);
        }

        using var conn = (SqlConnection)_connectionFactory.CreateConnection();
        await conn.OpenAsync(ct);
        await conn.ExecuteAsync(
            new CommandDefinition(
                "EXEC usp_BulkUpdateWaterfallRuns @Runs",
                new { Runs = table.AsTableValuedParameter("WaterfallRunUpdateType") },
                cancellationToken: ct));
    }

    private static async Task<List<string>> PopBatchAsync(IDatabase db, string key, int count)
    {
        var items = new List<string>();
        for (int i = 0; i < count; i++)
        {
            var val = await db.ListLeftPopAsync(key);
            if (!val.HasValue) break;
            items.Add(val.ToString()!);
        }
        return items;
    }
}
