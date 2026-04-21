namespace DedupeWaterfall.Core.Kafka.Messages;

public class LenderResultMessage : ILeadMessage
{
    public Guid MessageId { get; set; } = Guid.NewGuid();
    public long BaseId { get; set; }
    public long RunId { get; set; }
    public long LeadId { get; set; }
    public string GuserId { get; set; } = string.Empty;
    public string Mobile { get; set; } = string.Empty;
    public string? Pan { get; set; }
    public string? FullName { get; set; }
    public long SnapshotId { get; set; }
    public List<int> SkipLenderIds { get; set; } = new();
    public Dictionary<int, string> CachedStatuses { get; set; } = new();
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;
    public Guid CorrelationId { get; set; } = Guid.NewGuid();
    public int LenderId { get; set; }
    public string LenderCode { get; set; } = string.Empty;
    public int SequenceOrder { get; set; }
    public string Status { get; set; } = string.Empty;
}
