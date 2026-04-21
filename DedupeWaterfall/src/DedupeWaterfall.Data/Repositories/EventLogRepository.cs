using System.Data;
using System.Text.Json;
using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Data.Connection;
using Microsoft.Data.SqlClient;
using StackExchange.Redis;

namespace DedupeWaterfall.Data.Repositories;

public class EventLogRepository : IEventLogRepository
{
    private const string RedisKey = "buffer:events";
    private const int BatchSize = 200;
    private const int AutoFlushThreshold = 200;

    private readonly IConnectionMultiplexer _redis;
    private readonly IDbConnectionFactory _connectionFactory;

    public EventLogRepository(IConnectionMultiplexer redis, IDbConnectionFactory connectionFactory)
    {
        _redis = redis;
        _connectionFactory = connectionFactory;
    }

    public async Task BufferAsync(long runId, long leadId, int? lenderId,
        string eventType, object? payload, CancellationToken ct)
    {
        var entry = new
        {
            RunId = runId,
            LeadId = leadId,
            LenderId = lenderId,
            EventType = eventType,
            Payload = payload != null ? JsonSerializer.Serialize(payload) : null,
            OccurredAt = DateTime.UtcNow
        };

        var json = JsonSerializer.Serialize(entry);
        var db = _redis.GetDatabase();
        var length = await db.ListRightPushAsync(RedisKey, json);

        if (length >= AutoFlushThreshold)
        {
            await FlushAsync(ct);
        }
    }

    public async Task FlushAsync(CancellationToken ct)
    {
        var db = _redis.GetDatabase();
        var items = new List<string>();

        for (int i = 0; i < BatchSize; i++)
        {
            var value = await db.ListLeftPopAsync(RedisKey);
            if (!value.HasValue) break;
            items.Add(value!);
        }

        if (items.Count == 0) return;

        var table = new DataTable();
        table.Columns.Add("run_id", typeof(long));
        table.Columns.Add("lead_id", typeof(long));
        table.Columns.Add("lender_id", typeof(int));
        table.Columns.Add("event_type", typeof(string));
        table.Columns.Add("payload", typeof(string));
        table.Columns.Add("occurred_at", typeof(DateTime));

        foreach (var item in items)
        {
            var entry = JsonSerializer.Deserialize<JsonElement>(item);
            table.Rows.Add(
                entry.GetProperty("RunId").GetInt64(),
                entry.GetProperty("LeadId").GetInt64(),
                entry.TryGetProperty("LenderId", out var lid) && lid.ValueKind != JsonValueKind.Null
                    ? (object)lid.GetInt32() : DBNull.Value,
                entry.GetProperty("EventType").GetString()!,
                entry.TryGetProperty("Payload", out var pl) && pl.ValueKind != JsonValueKind.Null
                    ? (object)pl.GetString()! : DBNull.Value,
                entry.GetProperty("OccurredAt").GetDateTime());
        }

        using var conn = (SqlConnection)_connectionFactory.CreateConnection();
        await conn.OpenAsync(ct);
        await conn.ExecuteAsync(
            new CommandDefinition(
                "EXEC usp_BulkInsertEventLog @Events",
                new { Events = table.AsTableValuedParameter("EventLogInsertType") },
                cancellationToken: ct));
    }
}
