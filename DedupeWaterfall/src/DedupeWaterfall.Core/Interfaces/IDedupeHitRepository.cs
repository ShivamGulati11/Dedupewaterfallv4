namespace DedupeWaterfall.Core.Interfaces;

public record DedupeHitUpdate(
    long HitId,
    string HitStatus,
    string? ErrorDetail,
    int RetryCount,
    DateTime? ApiHitAt,
    DateTime? RespondedAt);

public interface IDedupeHitRepository
{
    Task<long> InsertPendingAsync(long runId, long leadId, int lenderId,
        int sequenceOrder, CancellationToken ct);
    Task BulkUpdateStatusAsync(IEnumerable<DedupeHitUpdate> updates, CancellationToken ct);
}
