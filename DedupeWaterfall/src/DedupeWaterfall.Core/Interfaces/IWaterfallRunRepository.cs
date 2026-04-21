using DedupeWaterfall.Core.Models;

namespace DedupeWaterfall.Core.Interfaces;

public interface IWaterfallRunRepository
{
    Task BulkInsertAsync(IEnumerable<LeadWaterfallRun> runs, CancellationToken ct);
    Task UpdateStatusAsync(long runId, string status, int currentSequence,
        int? winningLenderId, CancellationToken ct);
    Task<List<LeadWaterfallRun>> GetInProgressAsync(long? baseId, CancellationToken ct);
}
