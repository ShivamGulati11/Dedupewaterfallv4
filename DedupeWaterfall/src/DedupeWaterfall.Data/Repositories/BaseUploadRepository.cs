using Dapper;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Models;
using DedupeWaterfall.Data.Connection;

namespace DedupeWaterfall.Data.Repositories;

public class BaseUploadRepository : IBaseUploadRepository
{
    private readonly IDbConnectionFactory _connectionFactory;

    public BaseUploadRepository(IDbConnectionFactory connectionFactory)
    {
        _connectionFactory = connectionFactory;
    }

    public async Task<bool> ExistsByBlobPathAsync(string blobPath, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        var result = await conn.ExecuteScalarAsync<int?>(
            new CommandDefinition(
                "SELECT 1 FROM base_uploads WHERE blob_path = @blobPath AND status NOT IN ('Failed')",
                new { blobPath },
                cancellationToken: ct));
        return result.HasValue;
    }

    public async Task<long> InsertAsync(BaseUpload upload, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        const string sql = """
            INSERT INTO base_uploads
                (upload_name, target_lender_id, total_leads, valid_leads, failed_leads,
                 uploaded_by, status, blob_path, uploaded_at, completed_at)
            VALUES
                (@UploadName, @TargetLenderId, @TotalLeads, @ValidLeads, @FailedLeads,
                 @UploadedBy, @Status, @BlobPath, @UploadedAt, @CompletedAt);
            SELECT CAST(SCOPE_IDENTITY() AS BIGINT);
            """;
        return await conn.ExecuteScalarAsync<long>(
            new CommandDefinition(sql, upload, cancellationToken: ct));
    }

    public async Task UpdateStatusAsync(long baseId, string status, CancellationToken ct)
    {
        using var conn = _connectionFactory.CreateConnection();
        const string sql = """
            UPDATE base_uploads
            SET status = @status,
                completed_at = CASE WHEN @status IN ('Completed','Failed') THEN GETUTCDATE() ELSE completed_at END
            WHERE base_id = @baseId
            """;
        await conn.ExecuteAsync(
            new CommandDefinition(sql, new { baseId, status }, cancellationToken: ct));
    }
}
