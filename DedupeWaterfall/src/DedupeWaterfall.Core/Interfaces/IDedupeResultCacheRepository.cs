namespace DedupeWaterfall.Core.Interfaces;

public interface IDedupeResultCacheRepository
{
    Task UpsertAsync(int lenderId, string guserId, string resultStatus,
        int windowDays, CancellationToken ct);
}
