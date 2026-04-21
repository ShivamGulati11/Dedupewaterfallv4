using DedupeWaterfall.Core.Models;

namespace DedupeWaterfall.Core.Interfaces;

public interface IWaterfallConfigRepository
{
    Task<long> CreateSnapshotAsync(long baseId, int targetLenderId,
        List<LenderMasterConfig> activeLenders, CancellationToken ct);
    Task<List<WaterfallConfigSnapshot>> GetSnapshotAsync(long snapshotId, CancellationToken ct);
    Task<List<LenderMasterConfig>> GetActiveLendersAsync(CancellationToken ct);
}
