using System.Data;
using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Models;
using DedupeWaterfall.Data.Connection;
using Microsoft.Data.SqlClient;

namespace DedupeWaterfall.Data.Repositories;

public class LeadRepository : ILeadRepository
{
    private readonly IDbConnectionFactory _connectionFactory;

    public LeadRepository(IDbConnectionFactory connectionFactory)
    {
        _connectionFactory = connectionFactory;
    }

    public async Task<long> UpsertAsync(Lead lead, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        return await conn.ExecuteScalarAsync<long>(
            new CommandDefinition(
                "EXEC usp_UpsertLead @GuserId, @Mobile, @Pan, @FullName",
                lead,
                cancellationToken: ct));
    }

    public async Task BulkUpsertAsync(IEnumerable<Lead> leads, CancellationToken ct)
    {
        var table = new DataTable();
        table.Columns.Add("guser_id", typeof(string));
        table.Columns.Add("mobile", typeof(string));
        table.Columns.Add("pan", typeof(string));
        table.Columns.Add("full_name", typeof(string));

        foreach (var lead in leads)
        {
            table.Rows.Add(
                lead.GuserId,
                lead.Mobile,
                (object?)lead.Pan ?? DBNull.Value,
                (object?)lead.FullName ?? DBNull.Value);
        }

        using var conn = (SqlConnection)_connectionFactory.CreateConnection();
        await conn.OpenAsync(ct);
        await conn.ExecuteAsync(
            new CommandDefinition(
                "EXEC usp_BulkUpsertLeads @Leads",
                new { Leads = table.AsTableValuedParameter("LeadUpsertType") },
                cancellationToken: ct));
    }
}
