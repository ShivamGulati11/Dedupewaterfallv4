using DedupeWaterfall.Core.Models;

namespace DedupeWaterfall.Core.Interfaces;

public interface ILeadRepository
{
    Task<long> UpsertAsync(Lead lead, CancellationToken ct);
    Task BulkUpsertAsync(IEnumerable<Lead> leads, CancellationToken ct);
}
