namespace DedupeWaterfall.Core.Models;

public class LenderDedupeResult
{
    public bool IsApproved { get; set; }
    public string RawResponse { get; set; } = string.Empty;
    public string? ErrorDetail { get; set; }
}
