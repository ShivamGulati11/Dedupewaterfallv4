namespace DedupeWaterfall.Core.Models;

public class LeadLenderDedupeHit
{
    public long HitId { get; set; }
    public long RunId { get; set; }
    public long LeadId { get; set; }
    public int LenderId { get; set; }
    public int SequenceOrder { get; set; }
    public string HitStatus { get; set; } = string.Empty;
    public string? ErrorDetail { get; set; }
    public int RetryCount { get; set; }
    public DateTime? ApiHitAt { get; set; }
    public DateTime? RespondedAt { get; set; }
    public DateTime CreatedAt { get; set; }
}
