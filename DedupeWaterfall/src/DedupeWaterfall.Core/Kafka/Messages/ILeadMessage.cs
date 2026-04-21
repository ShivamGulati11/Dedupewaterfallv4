namespace DedupeWaterfall.Core.Kafka.Messages;

public interface ILeadMessage
{
    Guid MessageId { get; }
    long BaseId { get; }
    long RunId { get; }
    long LeadId { get; }
    string GuserId { get; }
    string Mobile { get; }
    string? Pan { get; }
    string? FullName { get; }
    long SnapshotId { get; }
    List<int> SkipLenderIds { get; }
    Dictionary<int, string> CachedStatuses { get; }
    DateTime Timestamp { get; }
    Guid CorrelationId { get; }
}
