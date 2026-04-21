using DedupeWaterfall.Core.Models;

namespace DedupeWaterfall.Core.Interfaces;

public interface ILenderConfigService
{
    Task<LenderMasterConfig> GetByIdAsync(int lenderId, CancellationToken ct);
}
