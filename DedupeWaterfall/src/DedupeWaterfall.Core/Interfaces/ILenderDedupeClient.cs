using DedupeWaterfall.Core.Kafka.Messages;
using DedupeWaterfall.Core.Models;

namespace DedupeWaterfall.Core.Interfaces;

public interface ILenderDedupeClient
{
    int LenderId { get; }
    string LenderCode { get; }
    Task<LenderDedupeResult> CheckDedupeAsync(LeadRequestMessage request, CancellationToken ct);
}
