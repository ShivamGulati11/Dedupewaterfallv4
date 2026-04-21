namespace DedupeWaterfall.Core.Models;

public class LenderMasterConfig
{
    public int LenderId { get; set; }
    public string LenderCode { get; set; } = string.Empty;
    public string LenderName { get; set; } = string.Empty;
    public int SequenceOrder { get; set; }
    public int MaxLeadsPerMinute { get; set; }
    public TimeSpan? ProcessingWindowStart { get; set; }
    public TimeSpan? ProcessingWindowEnd { get; set; }
    public bool IsActive { get; set; }
}
