namespace DedupeWaterfall.Core.Models;

public class MisUpdate
{
    public long MisId { get; set; }
    public long LeadId { get; set; }
    public int LenderId { get; set; }
    public string LoanStatus { get; set; } = string.Empty;
    public string? LenderLoanId { get; set; }
    public string RawPayload { get; set; } = string.Empty;
    public DateTime ReceivedAt { get; set; }
}
