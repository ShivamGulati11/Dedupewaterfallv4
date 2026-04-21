namespace DedupeWaterfall.Core.Kafka.Messages;

public class MisInboundMessage
{
    public Guid MessageId { get; set; } = Guid.NewGuid();
    public long LeadId { get; set; }
    public int LenderId { get; set; }
    public string LoanStatus { get; set; } = string.Empty;
    public string? LenderLoanId { get; set; }
    public string RawPayload { get; set; } = string.Empty;
    public DateTime ReceivedAt { get; set; } = DateTime.UtcNow;
}
