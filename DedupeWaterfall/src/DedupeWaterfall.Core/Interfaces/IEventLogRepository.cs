namespace DedupeWaterfall.Core.Interfaces;

public interface IEventLogRepository
{
    Task BufferAsync(long runId, long leadId, int? lenderId,
        string eventType, object? payload, CancellationToken ct);
    Task FlushAsync(CancellationToken ct);
}
